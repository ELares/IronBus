// SPDX-License-Identifier: MIT OR Apache-2.0
//! Requests that publish a message, and what their answers say. Both clients use this.

use crate::{not_leader_error, ClientError, ProduceAck, ServerError};
use ironbus_proto::frame::{encode_frame, FrameType};
use ironbus_proto::message::{
    decode_pub_ack, encode_pub, encode_pub_subject, encode_pub_to, pub_ack_level, AckLevel,
    BodyError, PubBody, PubSubjectBody, PubToBody, PUB_FLAG_ACK_LEVEL_MASK,
};

/// Where a message goes ([`Client::publish_window`](crate::Client::publish_window)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Destination<'a> {
    /// The stream with this name, as with [`Client::publish_to`](crate::Client::publish_to). The empty name is the default
    /// stream.
    Stream(&'a str),
    /// A stream and one of its priority levels, as with
    /// [`Client::publish_to_with_priority`](crate::Client::publish_to_with_priority).
    Priority(&'a str, u8),
    /// The stream that this subject leads to, as with [`Client::publish_subject`](crate::Client::publish_subject).
    Subject(&'a str),
}

/// Writes the request that publishes `message` into `body`, and returns its type. The broker answers it, also if the message says
/// that it needs no answer: every caller waits for one.
///
/// # Errors
/// [`ClientError::Body`] if a part of the message is too large.
pub fn request(
    to: Destination<'_>,
    message: &PubBody<'_>,
    body: &mut Vec<u8>,
) -> Result<FrameType, ClientError> {
    let mut message = PubBody {
        fire_and_forget: false,
        ..*message
    };
    if pub_ack_level(message.flags) == AckLevel::NoAck {
        message.flags &= !PUB_FLAG_ACK_LEVEL_MASK;
    }
    body.clear();
    let verb = begin(to, body).map_err(ClientError::Body)?;
    encode_pub(&message, body).map_err(ClientError::Body)?;
    Ok(verb)
}

/// Writes where a message goes. The message itself comes right after that.
fn begin(to: Destination<'_>, body: &mut Vec<u8>) -> Result<FrameType, BodyError> {
    let (stream, priority) = match to {
        Destination::Stream("") => return Ok(FrameType::Pub),
        Destination::Stream(stream) => (stream, 0),
        Destination::Priority(stream, priority) => (stream, priority),
        Destination::Subject(subject) => {
            let to = PubSubjectBody {
                subject: subject.as_bytes(),
                pub_body: &[],
            };
            encode_pub_subject(&to, body)?;
            return Ok(FrameType::PubSubject);
        }
    };
    let to = PubToBody {
        stream_id: stream.as_bytes(),
        priority,
        pub_body: &[],
    };
    encode_pub_to(&to, body)?;
    Ok(FrameType::PubTo)
}

/// The requests that publish `messages`, one after the other, and how many there are.
///
/// # Errors
/// [`ClientError::Body`] or [`ClientError::Frame`] if a message is too large.
pub fn requests<'to, 'message>(
    messages: impl IntoIterator<Item = (Destination<'to>, PubBody<'message>)>,
) -> Result<(Vec<u8>, usize), ClientError> {
    let (mut wire, mut count) = (Vec::new(), 0);
    let mut body = Vec::new();
    for (to, message) in messages {
        let verb = request(to, &message, &mut body)?;
        encode_frame(verb, &body, &mut wire).map_err(ClientError::Frame)?;
        count += 1;
    }
    Ok((wire, count))
}

/// What the answer to such a request says: where the message is, or why the broker has not stored it. The next answer is about
/// the next request then.
///
/// # Errors
/// If this is no answer to such a request. The connection cannot be used any more then.
pub fn outcome(ty: FrameType, body: &[u8]) -> Result<Result<ProduceAck, ClientError>, ClientError> {
    match ty {
        FrameType::PubAck | FrameType::PubAckDuplicate => {
            let malformed = "the answer to a publish was not an offset";
            let ack = decode_pub_ack(body).map_err(|_| ClientError::BadResponse(malformed))?;
            Ok(Ok(ProduceAck {
                offset: ack.offset,
                duplicate: ty == FrameType::PubAckDuplicate,
            }))
        }
        FrameType::Err => Ok(Err(ClientError::Server(ServerError::from_wire(body)))),
        FrameType::NotLeader => Ok(Err(not_leader_error(body))),
        other => Err(ClientError::Unexpected(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_proto::message::{
        decode_pub, decode_pub_subject, decode_pub_to, PUB_FLAG_ACK_LEVEL_SHIFT,
        PUB_FLAG_FIRE_AND_FORGET,
    };

    /// A caller waits for the answer, so every request asks for one. If it wants the confirmation of a consumer, too, the broker
    /// says whether that is possible there.
    #[test]
    fn every_request_asks_for_an_answer() {
        let level = |level: u8| level << PUB_FLAG_ACK_LEVEL_SHIFT;
        let mut body = Vec::new();
        for (flags, fire_and_forget, expected) in [
            (0, false, AckLevel::ServerAck),
            (0, true, AckLevel::ServerAck),
            (PUB_FLAG_FIRE_AND_FORGET, false, AckLevel::ServerAck),
            (level(1), false, AckLevel::ServerAck),
            (level(2), false, AckLevel::ServerAndClientAck),
        ] {
            let message = PubBody {
                flags,
                timestamp_ms: 7,
                key: b"key",
                headers: b"headers",
                dedup: None,
                fire_and_forget,
                payload: b"payload",
            };
            for to in [
                Destination::Stream(""),
                Destination::Stream("orders"),
                Destination::Priority("orders", 3),
                Destination::Subject("orders.new"),
            ] {
                let verb = request(to, &message, &mut body).unwrap();
                let (place, sent) = match verb {
                    FrameType::Pub => (Destination::Stream(""), &body[..]),
                    FrameType::PubTo => {
                        let request = decode_pub_to(&body).unwrap();
                        let stream = std::str::from_utf8(request.stream_id).unwrap();
                        let place = match request.priority {
                            0 => Destination::Stream(stream),
                            priority => Destination::Priority(stream, priority),
                        };
                        (place, request.pub_body)
                    }
                    FrameType::PubSubject => {
                        let request = decode_pub_subject(&body).unwrap();
                        let subject = std::str::from_utf8(request.subject).unwrap();
                        (Destination::Subject(subject), request.pub_body)
                    }
                    other => panic!("{other:?}"),
                };
                assert_eq!(place, to);
                let sent = decode_pub(sent).unwrap();
                assert_eq!(pub_ack_level(sent.flags), expected);
                assert_eq!((sent.key, sent.headers), (message.key, message.headers));
                assert_eq!((sent.payload, sent.timestamp_ms), (message.payload, 7));
            }
        }
    }
}
