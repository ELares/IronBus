// SPDX-License-Identifier: MIT OR Apache-2.0
//! Requests that publish a message, and what their answers say. Both clients use this.

use crate::{ClientError, ProduceAck, ServerError, MORE_REPLIES};
use ironbus_proto::frame::{encode_frame, FrameType};
use ironbus_proto::message::{
    decode_pub_ack, encode_pub, encode_pub_subject, encode_pub_to, pub_ack_level, AckLevel,
    BodyError, PubBody, PubSubjectBody, PubToBody, PUB_FLAG_ACK_LEVEL_MASK,
    PUB_FLAG_ACK_LEVEL_SHIFT,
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
    /// A stream, for a message with a number ([`PubDedup::seq`](ironbus_proto::message::PubDedup::seq)) that leaves some out: the
    /// producer's message before it has the number that is given here. With [`Destination::Stream`], it has to be the one directly
    /// before.
    ///
    /// So a program can copy a stream to another broker, with the offsets of the messages as their numbers. The offsets of those
    /// that the first stream has deleted are left out. Then no message is there twice, and none is missing, also if the program
    /// starts again or an answer gets lost.
    ///
    /// If the stream does not have the message before this one, the broker refuses it
    /// ([`ServerErrorCode::OutOfOrderSequence`](crate::ServerErrorCode::OutOfOrderSequence)) and says which number comes next
    /// ([`ServerError::expected_number`](crate::ServerError::expected_number)). That is 0 if it knows nothing of the producer, for
    /// example because the stream is new. So the first message of a producer goes to [`Destination::Stream`].
    ///
    /// A broker of an older version does not know this. It refuses the first message after numbers that are left out.
    After(&'a str, u64),
    /// A stream, with everything that can be said about a message in it. So a program can pass messages on together with their
    /// subjects.
    Exact {
        /// The name of the stream. The empty name is the default stream.
        stream: &'a str,
        /// The priority level, as with [`Destination::Priority`].
        priority: u8,
        /// The subject with which the message is stored, or an empty one. The broker does not look where it leads to: the message
        /// goes to `stream`, also if the subject is not bound to it.
        ///
        /// A broker of an older version does not know this
        /// ([`Client::takes_stream_and_subject`](crate::Client::takes_stream_and_subject)), so the client does not send the message
        /// then.
        subject: &'a str,
        /// The number of the producer's message before this one, as with [`Destination::After`].
        after: Option<u64>,
    },
}

/// Returns an error if the broker does not understand where one of these messages goes. It would store that one without its subject.
///
/// # Errors
/// [`ClientError::CapabilityNotNegotiated`].
#[doc(hidden)]
pub fn check(
    messages: &[(Destination<'_>, PubBody<'_>)],
    takes_stream_and_subject: bool,
) -> Result<(), ClientError> {
    let has_both = |to: &Destination<'_>| matches!(to, Destination::Exact { subject, .. } if !subject.is_empty());
    if takes_stream_and_subject || !messages.iter().any(|(to, _)| has_both(to)) {
        return Ok(());
    }
    Err(ClientError::CapabilityNotNegotiated(
        "a message that names a stream and a subject",
    ))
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
    let (stream, priority, subject, after) = match to {
        Destination::Stream("") => return Ok(FrameType::Pub),
        Destination::Stream(stream) => (stream, 0, "", None),
        Destination::Priority(stream, priority) => (stream, priority, "", None),
        Destination::After(stream, after) => (stream, 0, "", Some(after)),
        Destination::Exact {
            stream,
            priority,
            subject,
            after,
        } => (stream, priority, subject, after),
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
        after,
        subject: subject.as_bytes(),
        pub_body: &[],
    };
    encode_pub_to(&to, body)?;
    Ok(FrameType::PubTo)
}

/// `message` with this level in its flags (#494), whatever they say about it now. This is for messages with an answer.
/// Fire-and-forget (level 0) has a flag of its own, which [`encode_pub`] sets.
#[must_use]
pub fn at_level<'a>(message: &PubBody<'a>, level: AckLevel) -> PubBody<'a> {
    let bits = match level {
        // So does a message of a client that knows no levels. A 1 there is another way to say fire-and-forget.
        AckLevel::ServerAck | AckLevel::NoAck => 0,
        AckLevel::ServerAndClientAck => 2 << PUB_FLAG_ACK_LEVEL_SHIFT,
    };
    PubBody {
        flags: (message.flags & !PUB_FLAG_ACK_LEVEL_MASK) | bits,
        ..*message
    }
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
        other => Err(ClientError::Unexpected(other)),
    }
}

/// How many messages a pipelined producer holds back by default ([`Client::pipelined_producer`](crate::Client::pipelined_producer),
/// #508). The broker syncs them all at once. So one producer can publish many times as many messages a second as with
/// [`Client::produce`](crate::Client::produce), and only a few are not sent yet at any time.
pub const DEFAULT_PIPELINE_WINDOW: usize = 64;

/// What the broker has said to the messages that a [`PipelinedProducer`](crate::PipelinedProducer) has sent with one flush (#508).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlushSummary {
    /// How many messages are stored, also those that the broker had already.
    pub acked: u64,
    /// How many of these the broker had already.
    pub duplicates: u64,
    /// The offset of the last one, if there is one.
    pub last_offset: Option<u64>,
}

/// What the broker has said to the messages of [`Client::produce_stream`](crate::Client::produce_stream) (#458). If it refuses one,
/// that is counted here and is no error of the call, because the messages after it are sent all the same.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamSummary {
    /// How many messages are stored, also those that the broker had already.
    pub acked: u64,
    /// How many of these the broker had already.
    pub duplicates: u64,
    /// How many messages the broker has refused.
    pub server_errors: u64,
    /// Why it has refused the first of them. Its [`ServerError::code`] says, for example, whether there was no room for the message
    /// ([`ServerErrorCode::AtCapacity`](crate::ServerErrorCode::AtCapacity)).
    pub first_server_error: Option<ServerError>,
    /// The offset of the last message that is stored, if there is one.
    pub last_offset: Option<u64>,
}

/// How large the messages of a produce stream get together before they are sent (#458). It is enough for few writes, and little
/// enough that the first answers come while the client still sends.
pub const STREAM_FLUSH_BYTES: usize = 32 * 1024;

/// Messages for the default stream that are not sent yet.
#[derive(Debug, Default)]
pub struct Buffer {
    /// Their requests.
    pub wire: Vec<u8>,
    /// How many requests there are.
    pub count: usize,
    /// Whether the last one is the `Ping` that ends a produce stream.
    has_ping: bool,
    body: Vec<u8>,
}

impl Buffer {
    /// Adds a message.
    ///
    /// # Errors
    /// [`ClientError::Body`] or [`ClientError::Frame`] if it is too large. The others are still there then.
    pub fn add(&mut self, message: &PubBody<'_>) -> Result<(), ClientError> {
        let verb = request(Destination::Stream(""), message, &mut self.body)?;
        encode_frame(verb, &self.body, &mut self.wire).map_err(ClientError::Frame)?;
        self.count += 1;
        Ok(())
    }

    /// Ends a produce stream with a `Ping`. The broker answers in order, so when its `Pong` is there, all other answers are.
    ///
    /// # Errors
    /// None in practice, because a `Ping` always fits a frame.
    pub fn add_ping(&mut self) -> Result<(), ClientError> {
        encode_frame(FrameType::Ping, &[], &mut self.wire).map_err(ClientError::Frame)?;
        self.count += 1;
        self.has_ping = true;
        Ok(())
    }

    /// Whether a produce stream sends them now, if at most `window` requests may have no answer yet.
    #[must_use]
    pub fn is_full(&self, window: usize) -> bool {
        self.count >= window || self.wire.len() >= STREAM_FLUSH_BYTES
    }

    /// Forgets the messages, because they are sent.
    pub fn clear(&mut self) {
        self.wire.clear();
        self.count = 0;
        self.has_ping = false;
    }
}

/// How far a produce stream has got (#458). The half that sends and the half that reads share it.
#[derive(Debug, Default)]
pub struct Flow {
    /// How many requests have no answer yet.
    unanswered: usize,
    /// Whether the last of them is the `Ping` that ends the stream.
    has_ping: bool,
    /// What the answers say so far.
    pub summary: StreamSummary,
}

impl Flow {
    /// Counts all requests in `buffer` as sent, if at most `window` have no answer yet then. Returns `false` if they have to wait
    /// for more answers.
    #[must_use]
    pub fn try_send(&mut self, buffer: &Buffer, window: usize) -> bool {
        let fits = self.unanswered + buffer.count <= window;
        if fits {
            self.unanswered += buffer.count;
            self.has_ping = buffer.has_ping;
        }
        fits
    }

    /// Whether there is an answer to every request.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.unanswered == 0
    }

    /// Takes the next answer. Returns whether it was the last one.
    ///
    /// # Errors
    /// [`ClientError::BadResponse`] if there is nothing left to answer, or if the `Pong` comes too early, and the errors of
    /// [`outcome`]. A message that the broker refuses is only counted.
    pub fn take(&mut self, ty: FrameType, body: &[u8]) -> Result<bool, ClientError> {
        let is_last = match (ty, self.unanswered) {
            (_, 0) => return Err(MORE_REPLIES),
            (FrameType::Pong, 1) if self.has_ping => true,
            (FrameType::Pong, _) => {
                let early = "the broker has left out the answer to a message";
                return Err(ClientError::BadResponse(early));
            }
            _ => {
                self.count(outcome(ty, body)?);
                false
            }
        };
        self.unanswered -= 1;
        Ok(is_last)
    }

    fn count(&mut self, outcome: Result<ProduceAck, ClientError>) {
        let summary = &mut self.summary;
        match outcome {
            Ok(ack) => {
                summary.acked += 1;
                summary.duplicates += u64::from(ack.duplicate);
                summary.last_offset = Some(ack.offset);
            }
            // A node of a cluster that is not the leader has not stored the message, either (#735). The caller learns
            // where the leader is, and can publish there.
            Err(refusal) => {
                summary.server_errors += 1;
                summary
                    .first_server_error
                    .get_or_insert_with(|| match refusal {
                        ClientError::Server(error) => error,
                        other => ServerError::uncoded(other.to_string()),
                    });
            }
        }
    }
}

/// What the answers to the messages of a pipelined producer say.
#[derive(Debug, Default)]
pub struct Answers {
    summary: FlushSummary,
    refusal: Option<ClientError>,
}

impl Answers {
    /// Takes the next answer.
    ///
    /// # Errors
    /// As [`outcome`].
    pub fn add(&mut self, ty: FrameType, body: &[u8]) -> Result<(), ClientError> {
        match outcome(ty, body)? {
            Ok(ack) => {
                self.summary.acked += 1;
                self.summary.duplicates += u64::from(ack.duplicate);
                self.summary.last_offset = Some(ack.offset);
            }
            Err(refusal) => {
                self.refusal.get_or_insert(refusal);
            }
        }
        Ok(())
    }

    /// The summary, or the first refusal.
    ///
    /// # Errors
    /// If the broker has refused a message.
    pub fn finish(self) -> Result<FlushSummary, ClientError> {
        self.refusal.map_or(Ok(self.summary), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_proto::frame::MAX_FRAME_LEN;
    use ironbus_proto::message::{
        decode_pub, decode_pub_subject, decode_pub_to, encode_pub_ack, PubAckBody,
        PUB_FLAG_FIRE_AND_FORGET,
    };

    fn exact<'a>(
        stream: &'a str,
        priority: u8,
        subject: &'a str,
        after: Option<u64>,
    ) -> Destination<'a> {
        Destination::Exact {
            stream,
            priority,
            subject,
            after,
        }
    }

    fn message(payload: &[u8]) -> PubBody<'_> {
        PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload,
        }
    }

    /// So many messages, and the `Ping` that ends the stream.
    fn buffer(messages: usize, has_ping: bool) -> Buffer {
        let mut buffer = Buffer::default();
        for _ in 0..messages {
            buffer.add(&message(b"m")).unwrap();
        }
        if has_ping {
            buffer.add_ping().unwrap();
        }
        buffer
    }

    fn stored(offset: u64) -> Vec<u8> {
        let mut body = Vec::new();
        encode_pub_ack(&PubAckBody { offset }, &mut body);
        body
    }

    #[test]
    fn a_stream_waits_until_there_is_room_for_all_of_a_buffer() {
        let mut flow = Flow::default();
        assert!(flow.is_idle());
        assert!(flow.try_send(&buffer(2, false), 3));
        assert!(!flow.try_send(&buffer(2, false), 3));
        assert!(!flow.take(FrameType::PubAck, &stored(4)).unwrap());
        assert!(flow.try_send(&buffer(2, false), 3));
        for offset in 5..8 {
            assert!(!flow.is_idle());
            assert!(!flow.take(FrameType::PubAck, &stored(offset)).unwrap());
        }
        assert!(flow.is_idle());
        assert_eq!((flow.summary.acked, flow.summary.last_offset), (4, Some(7)));
        // A window of any size has room for the last buffer: at most a message less than the window, and the `Ping`.
        assert!(flow.try_send(&buffer(2, true), 3));
    }

    #[test]
    fn a_stream_knows_which_answer_is_the_last_one() {
        let sent = |messages, has_ping| {
            let mut flow = Flow::default();
            assert!(flow.try_send(&buffer(messages, has_ping), 9));
            flow
        };
        let mut flow = sent(1, true);
        assert!(!flow.take(FrameType::PubAckDuplicate, &stored(3)).unwrap());
        assert!(flow.take(FrameType::Pong, b"").unwrap());
        assert_eq!((flow.summary.acked, flow.summary.duplicates), (1, 1));

        // The broker has left out an answer, or has sent one too many.
        for mut flow in [sent(1, true), sent(1, false), sent(2, false), flow] {
            let early = flow.take(FrameType::Pong, b"");
            assert!(matches!(early, Err(ClientError::BadResponse(_))));
        }
        let mut flow = sent(0, true);
        assert!(!flow.take(FrameType::PubAck, &stored(0)).unwrap());
        let extra = flow.take(FrameType::PubAck, &stored(1));
        assert!(matches!(extra, Err(ClientError::BadResponse(_))));
    }

    #[test]
    fn a_stream_counts_what_the_broker_refuses() {
        let mut flow = Flow::default();
        assert!(flow.try_send(&buffer(3, false), 3));
        assert!(!flow.take(FrameType::Err, b"no room").unwrap());
        assert!(!flow.take(FrameType::Err, b"later").unwrap());
        assert!(!flow.take(FrameType::PubAck, &stored(0)).unwrap());
        let StreamSummary {
            acked,
            server_errors,
            first_server_error,
            ..
        } = flow.summary;
        assert_eq!((acked, server_errors), (1, 2));
        assert_eq!(first_server_error.unwrap().message, "no room");
    }

    #[test]
    fn a_stream_sends_a_full_window_or_many_bytes() {
        let filled = buffer(3, false);
        assert!(filled.is_full(3) && !filled.is_full(4));
        let mut large = buffer(1, false);
        large.add(&message(&vec![0; STREAM_FLUSH_BYTES])).unwrap();
        assert!(large.is_full(1000));
    }

    #[test]
    fn a_producer_tells_the_first_refusal() {
        let mut answers = Answers::default();
        answers.add(FrameType::PubAck, &stored(0)).unwrap();
        answers.add(FrameType::Err, b"no room").unwrap();
        answers.add(FrameType::PubAck, &stored(1)).unwrap();
        answers.add(FrameType::Err, b"later").unwrap();
        let Err(ClientError::Server(refusal)) = answers.finish() else {
            panic!("no refusal");
        };
        assert_eq!(refusal.message, "no room");
    }

    #[test]
    fn a_message_that_is_too_large_leaves_the_others_in_the_buffer() {
        let mut filled = buffer(2, false);
        let before = filled.wire.clone();
        let too_large = vec![0; MAX_FRAME_LEN as usize];
        assert!(filled.add(&message(&too_large)).is_err());
        assert_eq!((filled.count, &filled.wire), (2, &before));
        filled.add(&message(b"m")).unwrap();
        assert!(filled.wire == buffer(3, false).wire);
    }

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
                Destination::After("orders", 17),
                Destination::After("", 0),
                exact("orders", 0, "orders.new", None),
                exact("", 3, "orders.new", Some(17)),
            ] {
                let verb = request(to, &message, &mut body).unwrap();
                let (place, sent) = match verb {
                    FrameType::Pub => (Destination::Stream(""), &body[..]),
                    FrameType::PubTo => {
                        let request = decode_pub_to(&body).unwrap();
                        let stream = std::str::from_utf8(request.stream_id).unwrap();
                        let subject = std::str::from_utf8(request.subject).unwrap();
                        let place = match (request.priority, request.after) {
                            (priority, after) if !subject.is_empty() => {
                                exact(stream, priority, subject, after)
                            }
                            (0, None) => Destination::Stream(stream),
                            (0, Some(after)) => Destination::After(stream, after),
                            (priority, _) => Destination::Priority(stream, priority),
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
