// SPDX-License-Identifier: MIT OR Apache-2.0
//! What requesters and responders ask a broker for (#764). Both Rust clients use this file for their tests.

use crate::scripted::{broker, deliver_with, flow_end, ok, pub_ack, Peer};
use ironbus_core::request_reply;
use ironbus_proto::err::encode_err_body;
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_bind_subject, decode_fetch, decode_pub, decode_pub_subject, decode_sub_subject,
    decode_sub_to,
};
use std::net::SocketAddr;
use std::sync::mpsc::{channel, Receiver};
use std::time::Duration;

fn refusal(code: &str) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_err_body(Some(code), "refused", &mut body);
    (FrameType::Err, body)
}

/// A request in the words of these tests. If a group is asked for, the letters after its name say that it is for the
/// subjects that match only (`f`), ephemeral (`e`), and for new messages only (`n`).
fn describe(ty: FrameType, body: &[u8]) -> String {
    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    let options = |all: &[(bool, char)]| -> String {
        let is_set = all.iter().filter(|(is_set, _)| *is_set);
        is_set.map(|(_, letter)| *letter).collect()
    };
    match ty {
        FrameType::SubSubject => {
            let sub = decode_sub_subject(body).unwrap();
            let is_filtered = sub.filter_mode == 1;
            let options = options(&[
                (is_filtered, 'f'),
                (sub.ephemeral, 'e'),
                (sub.only_new, 'n'),
            ]);
            let (subject, group) = (text(sub.subject), text(sub.group));
            format!("subscribe to subject {subject} as {group} {options}")
        }
        FrameType::SubTo => {
            let sub = decode_sub_to(body).unwrap();
            let options = options(&[(sub.ephemeral, 'e'), (sub.only_new, 'n')]);
            let (stream, group) = (text(sub.stream_id), text(sub.group));
            format!("subscribe to stream {stream} as {group} {options}")
        }
        FrameType::BindSubject => {
            let binding = decode_bind_subject(body).unwrap();
            format!(
                "bind {} to {}",
                text(binding.pattern),
                text(binding.stream_id)
            )
        }
        FrameType::PubSubject => {
            format!(
                "publish to {}",
                text(decode_pub_subject(body).unwrap().subject)
            )
        }
        other => format!("{other:?}"),
    }
}

/// A broker that refuses some requests, and answers each request to a subject with one reply. Gives everything that it was
/// asked for, with `ID` in place of the id of the request.
pub fn requests_broker(refused: &'static [(&str, &str)]) -> (SocketAddr, Receiver<String>) {
    let (asked, requests) = channel();
    let addr = broker(move |peer| {
        let mut left = refused.iter();
        let mut next = left.next();
        let mut id = None;
        let mut reply = Vec::new();
        peer.serve(|ty, body| {
            let mut request = describe(ty, body);
            if let (FrameType::SubSubject, None) = (ty, &id) {
                let subject = String::from_utf8_lossy(decode_sub_subject(body).unwrap().subject);
                id = subject.strip_prefix("_INBOX.").map(str::to_string);
            }
            if let Some(id) = &id {
                request = request.replace(id, "ID");
            }
            asked.send(request.clone()).unwrap();
            if let Some((_, code)) = next.filter(|(refused, _)| request.starts_with(refused)) {
                next = left.next();
                return vec![refusal(code)];
            }
            match ty {
                FrameType::PubSubject => {
                    let message = decode_pub(decode_pub_subject(body).unwrap().pub_body).unwrap();
                    let id = request_reply::correlation_id_from_headers(message.headers).unwrap();
                    let headers = request_reply::encode_reply_headers(&id, b"");
                    reply = vec![deliver_with(0, 0, &headers, b"done")];
                    vec![pub_ack(0)]
                }
                FrameType::Fetch => {
                    let mut answer = std::mem::take(&mut reply);
                    answer.push(flow_end());
                    answer
                }
                _ => vec![ok()],
            }
        });
    });
    (addr, requests)
}

/// What the broker refuses, and the requests that it gets then.
type Case = (
    &'static [(&'static str, &'static str)],
    &'static [&'static str],
);

const JOIN_INBOX: &str = "subscribe to subject _INBOX.ID as _rpc.ID fen";

/// What a client asks for in one request to `a.b`. Every reply is in one stream, also those to others and to all requests before. So
/// it only asks for its own, and it does so before it sends its request.
pub const REQUESTER: [Case; 2] = [
    (&[], &[JOIN_INBOX, "publish to a.b", "Fetch", "Unsub"]),
    // Nobody has ever sent a request.
    (
        &[("subscribe to subject", "ERR_NO_STREAM_FOR_SUBJECT")],
        &[
            JOIN_INBOX,
            "bind _INBOX.> to _INBOX",
            JOIN_INBOX,
            "publish to a.b",
            "Fetch",
            "Unsub",
        ],
    ),
];

const JOIN_ECHO: &str = "subscribe to subject rpc.echo as workers:rpc.echo fn";

/// What a client asks for that registers for `rpc.echo` in the group `workers`. The first responder for a subject makes a stream for
/// it. No request can come before its group is there.
pub const RESPONDER: [Case; 2] = [
    (&[], &[JOIN_ECHO]),
    (
        &[("subscribe to subject", "ERR_NO_STREAM_FOR_SUBJECT")],
        &[
            JOIN_ECHO,
            "StreamDeclare",
            "subscribe to stream _rpc_rpc_echo as workers:rpc.echo n",
            "bind rpc.echo to _rpc_rpc_echo",
        ],
    ),
];

/// Requests that are refused, and how many the broker gets then for one request to `a.b`.
pub const REFUSED: [(&[(&str, &str)], usize); 3] = [
    (&[("subscribe", "ERR_TOO_MANY_GROUPS")], 1),
    (&[("publish", "ERR_AT_CAPACITY")], 3),
    (&[("Fetch", "ERR_STORAGE")], 4),
];

/// A broker that answers a request with `replies` replies at once, and nothing of the type `last` any more: it leaves
/// that to `end`.
pub fn broker_that_ends(replies: u64, last: FrameType, end: fn(Peer)) -> SocketAddr {
    broker(move |mut peer| {
        let mut correlation = Vec::new();
        while let Some((ty, body)) = peer.recv() {
            match ty {
                _ if ty == last => return end(peer),
                FrameType::PubSubject => {
                    let request = decode_pub_subject(&body).unwrap();
                    let headers = decode_pub(request.pub_body).unwrap().headers;
                    let id = request_reply::correlation_id_from_headers(headers).unwrap();
                    correlation = request_reply::encode_reply_headers(&id, b"");
                    peer.send(&[pub_ack(0)]);
                }
                FrameType::Fetch => {
                    let mut frames: Vec<_> = (0..replies)
                        .map(|offset| deliver_with(offset, 0, &correlation, b"done"))
                        .collect();
                    frames.push(flow_end());
                    peer.send(&frames);
                }
                _ => peer.send(&[ok()]),
            }
        }
    })
}

/// A broker that hands out one request after the other, and hangs up instead of confirming that the first one is done.
pub fn broker_without_confirmations() -> SocketAddr {
    broker(|mut peer| {
        let headers = request_reply::encode_request_headers(b"reply.to", &[7; 16], b"");
        while let Some((ty, _)) = peer.recv() {
            match ty {
                FrameType::Sub => peer.send(&[ok()]),
                FrameType::Fetch => {
                    peer.send(&[deliver_with(0, 0, &headers, b"work"), flow_end()]);
                }
                FrameType::PubSubject => peer.send(&[pub_ack(0)]),
                _ => return,
            }
        }
    })
}

/// A broker that answers at once although there is nothing. Gives how long it could have waited each time.
pub fn hasty_broker() -> (SocketAddr, Receiver<u64>) {
    let (asked, requests) = channel();
    let addr = broker(move |peer| {
        peer.serve(|ty, body| {
            if ty == FrameType::Fetch {
                asked.send(decode_fetch(body).unwrap().expires_ms).unwrap();
                return vec![flow_end()];
            }
            vec![if ty == FrameType::PubSubject {
                pub_ack(0)
            } else {
                ok()
            }]
        });
    });
    (addr, requests)
}

/// A client that has waited two times for `wait`, and for `took` in all, must not have asked a [`hasty_broker`] without end.
pub fn check_that_it_has_paused(requests: &Receiver<u64>, wait: Duration, took: Duration) {
    // The broker may wait for all of the time.
    let limits: Vec<_> = requests.iter().collect();
    assert!(limits[0] > 100, "{limits:?}");
    let most = took.as_millis() / 2 + 4;
    assert!(
        took >= wait * 2 && limits.len() as u128 <= most,
        "{took:?}: {limits:?}"
    );
}
