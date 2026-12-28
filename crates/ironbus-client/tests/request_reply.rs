// SPDX-License-Identifier: MIT OR Apache-2.0
//! What requesters and responders ask a broker for (#764).

mod scripted;

use ironbus_client::{Client, ClientError};
use ironbus_core::request_reply;
use ironbus_proto::err::encode_err_body;
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_bind_subject, decode_fetch, decode_pub, decode_pub_subject, decode_sub_subject,
    decode_sub_to,
};
use scripted::{broker, deliver_with, flow_end, ok, pub_ack};
use std::net::SocketAddr;
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);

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
fn requests_broker(refused: &'static [(&str, &str)]) -> (SocketAddr, Receiver<String>) {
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

/// What the broker refuses, and the requests that it gets first.
type Case<'a> = (&'static [(&'static str, &'static str)], &'a [&'a str]);

/// Every reply is in one stream, also those to others and to all requests before. So a requester only asks for its own, and
/// it does so before it sends its request.
#[test]
fn a_requester_only_asks_for_its_own_replies() {
    const SUBSCRIBE: &str = "subscribe to subject _INBOX.ID as _rpc.ID fen";
    let cases: [Case; 3] = [
        (&[], &[SUBSCRIBE]),
        // Nobody has ever sent a request.
        (
            &[("subscribe to subject", "ERR_NO_STREAM_FOR_SUBJECT")],
            &[SUBSCRIBE, "bind _INBOX.> to _INBOX", SUBSCRIBE],
        ),
        // The broker does not store the subjects of its messages.
        (
            &[("subscribe to subject", "ERR_UNSUPPORTED_SUBSCRIPTION")],
            &[SUBSCRIBE, "subscribe to stream _INBOX as _rpc.ID en"],
        ),
    ];
    for (refused, first) in cases {
        let (addr, requests) = requests_broker(refused);
        let mut client = Client::connect(addr).unwrap();
        let reply = client.request("a.b", b"work", PATIENCE).unwrap();
        assert_eq!(reply.payload, b"done");
        drop(client);
        let mut expected = first.to_vec();
        expected.extend(["publish to a.b", "Fetch", "Unsub"]);
        assert_eq!(requests.iter().collect::<Vec<_>>(), expected, "{refused:?}");
    }
}

/// If the broker refuses something, the client is as it was before.
#[test]
fn a_refused_request_leaves_no_subscription() {
    for (refused, count) in [
        (&[("subscribe", "ERR_TOO_MANY_GROUPS")][..], 1),
        (&[("publish", "ERR_AT_CAPACITY")], 3),
        (&[("Fetch", "ERR_STORAGE")], 4),
    ] {
        let (addr, requests) = requests_broker(refused);
        let mut client = Client::connect(addr).unwrap();
        let answer = client.request("a.b", b"work", PATIENCE);
        let was_refused = matches!(answer, Err(ClientError::Server(_)));
        assert!(was_refused, "{refused:?}: {answer:?}");
        assert_eq!(requests.try_iter().count(), count, "{refused:?}");
        client.request("a.b", b"work", PATIENCE).unwrap();
    }
}

/// A broker that answers at once although there is nothing must not be asked without end.
#[test]
fn a_client_does_not_ask_all_the_time() {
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
    let mut client = Client::connect(addr).unwrap();
    let wait = Duration::from_millis(300);
    let start = Instant::now();
    let reply = client.request("a.b", b"work", wait);
    assert!(
        matches!(reply, Err(ClientError::RequestTimeout)),
        "{reply:?}"
    );
    client.subscribe("workers").unwrap();
    assert_eq!(client.next_request(wait).unwrap(), None);
    let took = start.elapsed();
    drop(client);
    // The broker may wait for all of the time.
    let limits: Vec<_> = requests.iter().collect();
    assert!(limits[0] > 100, "{limits:?}");
    let most = took.as_millis() / 2 + 4;
    assert!(
        took >= wait * 2 && limits.len() as u128 <= most,
        "{took:?}: {limits:?}"
    );
}

/// The first responder for a subject makes a stream for it. No request can come before its group is there.
#[test]
fn a_responder_joins_before_requests_can_come() {
    const SUBSCRIBE: &str = "subscribe to subject rpc.echo as workers:rpc.echo fn";
    const WHOLE_STREAM: &str = "subscribe to stream _rpc_rpc_echo as workers:rpc.echo n";
    let cases: [Case; 3] = [
        (&[], &[SUBSCRIBE]),
        (
            &[("subscribe to subject", "ERR_NO_STREAM_FOR_SUBJECT")],
            &[
                SUBSCRIBE,
                "StreamDeclare",
                WHOLE_STREAM,
                "bind rpc.echo to _rpc_rpc_echo",
            ],
        ),
        (
            &[("subscribe to subject", "ERR_UNSUPPORTED_SUBSCRIPTION")],
            &[SUBSCRIBE, WHOLE_STREAM],
        ),
    ];
    for (refused, expected) in cases {
        let (addr, requests) = requests_broker(refused);
        let mut client = Client::connect(addr).unwrap();
        client.register_responder("rpc.echo", "workers").unwrap();
        drop(client);
        assert_eq!(requests.iter().collect::<Vec<_>>(), expected, "{refused:?}");
    }
}
