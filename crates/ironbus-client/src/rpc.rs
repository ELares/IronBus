// SPDX-License-Identifier: MIT OR Apache-2.0
//! Request/reply over subjects (#764): what this client and the async one have in common. There is no IO here.
//!
//! A request is a message like any other, published to a subject. Its headers say to which subject the reply goes, and by
//! which id the requester knows it ([`request_reply`]). Those who answer it are a consumer group of the stream that the
//! subject belongs to. The requester reads the replies as an ephemeral group, which only gets new messages, and only those
//! for its own subject. So it does not have to read what others get, or have got before.

use crate::{
    deadline_after, random_id, ClientError, Fetch, Message, SubjectOptions, SubscribeOptions,
};
use ironbus_core::request_reply::{self, CorrelationId};
use ironbus_core::ttl::{decode_ttl_headers, encode_ttl_headers, Ttl};
use ironbus_proto::err::ServerErrorCode;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// A requester asks for so many replies at once.
pub const REPLIES_AT_ONCE: u32 = 64;

/// How a requester subscribes to the subject for its replies.
pub const REPLIES: SubjectOptions = SubjectOptions {
    filtered: true,
    ephemeral: true,
    only_new: true,
};

/// How a responder subscribes to the subject of its requests.
pub const REQUESTS: SubjectOptions = SubjectOptions {
    filtered: true,
    ephemeral: false,
    only_new: true,
};

/// The names of streams and groups have at most so many bytes here. A broker allows 120 for a group and more for a stream,
/// but puts the name of a tenant in front, which has up to 64, and a `/`.
const MAX_NAME_LEN: usize = 55;

/// The shortest time between two requests for messages if there are none.
const PAUSE: Duration = Duration::from_millis(2);

/// The reply to a request ([`Client::request`](crate::Client::request)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    /// What the responder has sent.
    pub payload: Vec<u8>,
    /// All headers of the reply. One of them is the id of the request ([`request_reply::CORRELATION_ID_HEADER_NAME`]).
    pub headers: Vec<u8>,
}

/// A request that a responder has got with [`Client::next_request`](crate::Client::next_request). It answers with
/// [`Client::reply`](crate::Client::reply).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RequestMessage {
    /// What the requester has sent.
    pub payload: Vec<u8>,
    /// All headers of the request, without its time limit.
    pub headers: Vec<u8>,
    /// The subject for the reply.
    pub reply_to: String,
    /// The id by which the requester knows the reply.
    pub correlation_id: CorrelationId,
    /// Where the request is in its stream. With this and `generation`, a responder that needs more time says so
    /// ([`Client::progress`](crate::Client::progress)).
    pub offset: u64,
    /// See `offset`.
    pub generation: u64,
}

impl RequestMessage {
    /// Takes `message` for a request, or gives it back if it is none: nobody waits for an answer.
    ///
    /// # Errors
    /// The message.
    #[doc(hidden)]
    pub fn read(message: Message) -> Result<RequestMessage, Message> {
        let (_, headers) = decode_ttl_headers(&message.headers);
        let Some(request) = request_reply::request_headers_from(headers) else {
            return Err(message);
        };
        let Ok(reply_to) = std::str::from_utf8(request.reply_to) else {
            return Err(message);
        };
        Ok(RequestMessage {
            reply_to: reply_to.to_string(),
            correlation_id: request.correlation_id,
            headers: headers.strip_prefix(b"\n").unwrap_or(headers).to_vec(),
            payload: message.payload,
            offset: message.offset,
            generation: message.generation,
        })
    }
}

/// A request, and the replies that have come so far.
#[derive(Debug)]
pub struct Request {
    id: CorrelationId,
    deadline: Instant,
    expected: usize,
    replies: Vec<Reply>,
    /// Those that this client cannot decompress. They count, too: nobody sends another one in their place.
    unreadable: Vec<ClientError>,
}

impl Request {
    /// A request whose sender waits for so many replies, but not longer than `timeout`.
    #[must_use]
    pub fn new(expected: usize, timeout: Duration) -> Request {
        Request {
            id: random_id(),
            deadline: deadline_after(timeout),
            expected,
            replies: Vec::new(),
            unreadable: Vec::new(),
        }
    }

    /// The subject for the replies.
    #[must_use]
    pub fn inbox(&self) -> String {
        request_reply::inbox_subject(&self.id)
    }

    /// The group that reads them.
    #[must_use]
    pub fn group(&self) -> String {
        format!("_rpc.{}", request_reply::format_correlation_id(&self.id))
    }

    /// The headers of the request. When its sender has given up, it expires, so that nobody works on it any more.
    #[must_use]
    pub fn headers(&self) -> Vec<u8> {
        // Clients before this one look for whole lines, so the time limit is not on one of them.
        let headers = request_reply::encode_request_headers(self.inbox().as_bytes(), &self.id, b"");
        let headers = [&b"\n"[..], &headers].concat();
        let left = self.time_left().as_millis();
        // 0 would be no limit.
        let left = u64::try_from(left).unwrap_or(u64::MAX).max(1);
        encode_ttl_headers(Ttl::from_millis(left), &headers)
    }

    fn time_left(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    /// How long its sender goes on waiting, if it does.
    #[must_use]
    pub fn patience(&self) -> Option<Duration> {
        let left = self.time_left();
        let is_complete = self.replies.len() + self.unreadable.len() >= self.expected;
        (!is_complete && !left.is_zero()).then_some(left)
    }

    /// Takes the replies out of `answer`. If its sender goes on waiting, it has to confirm these messages, or the broker
    /// stops sending some at a certain number.
    pub fn take(&mut self, answer: Fetch) -> Vec<(u64, u64)> {
        let id = self.id;
        let is_reply =
            |m: &Message| request_reply::correlation_id_from_headers(&m.headers) == Some(id);
        let token = |m: &Message| (m.offset, m.generation);
        let unreadable = answer.unreadable.iter().map(|u| token(&u.message));
        let tokens = unreadable.chain(answer.messages.iter().map(token));
        let tokens = tokens.collect();
        let unreadable = answer.unreadable.iter();
        self.unreadable.extend(
            unreadable
                .filter(|u| is_reply(&u.message))
                .map(ClientError::from),
        );
        let missing = self.expected.saturating_sub(self.replies.len());
        let replies = answer.messages.into_iter().filter(is_reply).take(missing);
        self.replies.extend(replies.map(|message| Reply {
            payload: message.payload,
            headers: message.headers,
        }));
        tokens
    }

    /// The replies, or why there are none if there is one that this client cannot decompress.
    ///
    /// # Errors
    /// [`ClientError::Decompress`].
    pub fn end(self) -> Result<Vec<Reply>, ClientError> {
        match self.unreadable.into_iter().next() {
            Some(error) if self.replies.is_empty() => Err(error),
            _ => Ok(self.replies),
        }
    }
}

/// The same for all messages of a stream. This is for a broker that does not store the subjects of its messages.
#[must_use]
pub fn without_filter(options: &SubjectOptions) -> SubscribeOptions {
    SubscribeOptions {
        ephemeral: options.ephemeral,
        only_new: options.only_new,
        ..SubscribeOptions::default()
    }
}

/// The stream that a responder makes for `subject` if there is none yet. Every client comes up with the same name.
#[must_use]
pub fn stream_for(subject: &str) -> String {
    let name = escaped(subject, "-.").replace('.', "_");
    within_limit(format!("_rpc_{name}"))
}

/// The group in which the responders of `group` read their requests to `subject`. All consumers of a group get the messages
/// for the same subject, so it is another one for each subject.
#[must_use]
pub fn group_for(subject: &str, group: &str) -> String {
    let [subject, group] = [subject, group].map(|name| escaped(name, "-._"));
    within_limit(format!("{group}:{subject}"))
}

/// `name` with `=` and two hexadecimal digits for each byte that is no ASCII letter, no digit, and not in `others`.
fn escaped(name: &str, others: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for byte in name.bytes() {
        let c = char::from(byte);
        if c.is_ascii_alphanumeric() || others.contains(c) {
            out.push(c);
        } else {
            let _ = write!(out, "={byte:02X}");
        }
    }
    out
}

/// `name`, which is ASCII, with a hash in place of its end if it is too long.
fn within_limit(mut name: String) -> String {
    if name.len() > MAX_NAME_LEN {
        // FNV-1a. It must be the same in every client, now and later.
        let hash = name.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
        name.truncate(MAX_NAME_LEN - 17);
        let _ = write!(name, "~{hash:016x}");
    }
    name
}

fn has_code(answer: &Result<(), ClientError>, codes: &[ServerErrorCode]) -> bool {
    let Err(ClientError::Server(error)) = answer else {
        return false;
    };
    error.code().is_some_and(|code| codes.contains(&code))
}

/// Whether the broker has refused something because no stream has the subject.
#[must_use]
pub fn is_unbound(answer: &Result<(), ClientError>) -> bool {
    has_code(answer, &[ServerErrorCode::NoStreamForSubject])
}

/// Whether the broker has refused a subscription because it cannot filter messages by their subjects.
#[must_use]
pub fn has_no_filters(answer: &Result<(), ClientError>) -> bool {
    has_code(answer, &[ServerErrorCode::UnsupportedSubscription])
}

/// Whether the broker has refused a reply because nobody can ever get it: the subject that the request names is wrong.
#[must_use]
pub fn is_undeliverable(answer: &Result<(), ClientError>) -> bool {
    has_code(
        answer,
        &[
            ServerErrorCode::NoStreamForSubject,
            ServerErrorCode::AmbiguousSubject,
            ServerErrorCode::InvalidSubject,
            ServerErrorCode::ImportNotGranted,
        ],
    )
}

/// How long to wait before the next request for messages if the last one, from `asked`, was answered with nothing. Usually,
/// the broker has waited for some, and this is 0. But it can answer at once, and that must not keep both sides busy.
#[must_use]
pub fn pause_after(asked: Instant) -> Duration {
    PAUSE.saturating_sub(asked.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Unreadable;
    use ironbus_core::compress::DecompressError;
    use std::collections::BTreeSet;

    /// Two subjects never share a stream, and no group reads the requests to two subjects.
    #[test]
    fn all_names_are_different_and_valid() {
        let long = "a.long.subject.".repeat(20);
        let subjects = [
            "a.b",
            "a_b",
            "a-b",
            "a=5Fb",
            "a.B",
            "a b",
            "ä.b",
            "a:b",
            "a/b",
            "a",
            "b",
            &format!("{long}a"),
            &format!("{long}b"),
        ];
        let is_valid = |name: &str| {
            let is_name = name
                .bytes()
                .all(|byte| byte.is_ascii_graphic() && byte != b'/');
            is_name && (1..=MAX_NAME_LEN).contains(&name.len())
        };
        let mut streams = BTreeSet::new();
        let mut groups = BTreeSet::new();
        for subject in subjects {
            let stream = stream_for(subject);
            assert!(is_valid(&stream), "{stream}");
            assert!(streams.insert(stream), "{subject}");
            for group in ["", "g", "g:a", "a", "ä", "a b", long.as_str()] {
                let group = group_for(subject, group);
                assert!(is_valid(&group), "{group}");
                assert!(groups.insert(group), "{subject}");
            }
        }
    }

    /// Clients of different versions must find each other.
    #[test]
    fn the_names_stay_the_same() {
        assert_eq!(stream_for("rpc.echo-1"), "_rpc_rpc_echo-1");
        assert_eq!(stream_for("a_b"), "_rpc_a=5Fb");
        assert_eq!(group_for("rpc.echo", "my_group"), "my_group:rpc.echo");
        assert_eq!(group_for("a:b", ""), ":a=3Ab");
        assert_eq!(
            stream_for(&"x".repeat(100)),
            format!("_rpc_{}~28fc85993f1561e6", "x".repeat(33))
        );
    }

    fn message(offset: u64, headers: Vec<u8>) -> Message {
        Message {
            offset,
            generation: 7,
            flags: 0,
            timestamp_ms: 0,
            key: Vec::new(),
            headers,
            payload: vec![1],
        }
    }

    #[test]
    fn a_responder_reads_the_request_and_nothing_else() {
        let request = Request::new(1, Duration::from_secs(9));
        let read = RequestMessage::read(message(3, request.headers())).unwrap();
        assert_eq!((read.offset, read.generation), (3, 7));
        assert_eq!((read.payload, read.correlation_id), (vec![1], request.id));
        assert_eq!(read.reply_to, request.inbox());
        let headers = request_reply::encode_request_headers(b"\xff", &request.id, b"");
        assert!(
            read.headers.starts_with(b"ib-reply-to: "),
            "{:?}",
            read.headers
        );
        for other in [Vec::new(), b"a: b".to_vec(), headers] {
            let other = message(4, other);
            assert_eq!(RequestMessage::read(other.clone()), Err(other));
        }
    }

    /// The broker counts the time from the moment when it stores the request.
    #[test]
    fn a_request_expires_when_nobody_waits_any_more() {
        let limit = |timeout| {
            let request = Request::new(1, timeout);
            decode_ttl_headers(&request.headers()).0.as_millis()
        };
        assert_eq!(limit(Duration::ZERO), 1);
        assert!((20_000..=30_000).contains(&limit(Duration::from_secs(30))));
        assert!(limit(Duration::MAX) > 1 << 40);
    }

    fn replies(request: &Request, readable: &[u64], unreadable: &[u64]) -> Fetch {
        let headers = request_reply::encode_reply_headers(&request.id, b"");
        let of_others = request_reply::encode_reply_headers(&[9; 16], b"");
        let mut answer = Fetch::default();
        for &offset in readable {
            let headers = if offset < 100 { &headers } else { &of_others };
            answer.messages.push(message(offset, headers.clone()));
        }
        for &offset in unreadable {
            let headers = if offset < 100 { &headers } else { &of_others };
            let message = message(offset, headers.clone());
            answer.unreadable.push(Unreadable {
                message,
                reason: DecompressError::CorruptStream,
            });
        }
        answer
    }

    #[test]
    fn a_requester_takes_its_own_replies() {
        let hour = Duration::from_secs(3_600);
        for (expected, readable, unreadable, count, goes_on) in [
            (1, &[][..], &[][..], Some(0), true),
            (1, &[100, 101], &[102], Some(0), true),
            (1, &[1, 2], &[], Some(1), false),
            (3, &[1, 100, 2], &[], Some(2), true),
            (3, &[1, 100, 2], &[3], Some(2), false),
            (1, &[2], &[1], Some(1), false),
            (1, &[], &[1], None, false),
            (2, &[], &[1], None, true),
        ] {
            let mut request = Request::new(expected, hour);
            let answer = replies(&request, readable, unreadable);
            let tokens = request.take(answer);
            let offsets: BTreeSet<u64> = tokens.iter().map(|token| token.0).collect();
            let all = readable.iter().chain(unreadable).copied().collect();
            assert_eq!(offsets, all);
            let name = format!("{expected}, {readable:?}, {unreadable:?}");
            assert_eq!(request.patience().is_some(), goes_on, "{name}");
            let found = request.end().ok().map(|replies| replies.len());
            assert_eq!(found, count, "{name}");
        }
        assert_eq!(Request::new(1, Duration::ZERO).patience(), None);
    }
}
