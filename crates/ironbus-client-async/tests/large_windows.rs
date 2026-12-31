// SPDX-License-Identifier: MIT OR Apache-2.0
//! A run of requests, or a single one, may be larger than the socket buffers.
//!
//! The async twin of the sync client's test of the same name. The broker answers while it reads, and
//! once its unread replies fill the socket buffers it stops reading. A client that sends the whole run
//! before it reads the first reply then waits for the broker, which waits for the client. The scripted
//! broker here takes that to the extreme, so that it happens on every machine: it sends every reply
//! before it reads the first request.

#[path = "../../ironbus-client/tests/scripted/notices.rs"]
mod notices;
mod scripted;
#[path = "../../ironbus-client/tests/scripted/streams.rs"]
mod streams;

use ironbus_client_async::proto::PubBody;
use ironbus_client_async::{AsyncClient, ClientConfig, ClientError, Destination, TxnDecision};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{decode_ack, decode_pub, decode_pub_to};
use notices::{asks_about_many, MANY};
use scripted::{broker, pong, Peer};
use std::future::Future;
use std::sync::mpsc;
use std::time::Duration;
use streams::refuses_at_length;

/// More than the socket buffers of one connection hold in one direction.
const MORE_THAN_THE_BUFFERS: usize = 16 << 20;

/// Whether the client connects over TLS.
const TRANSPORTS: &[bool] = &[
    false,
    #[cfg(feature = "tls")]
    true,
];

/// Connects to a broker with this script. The client gives up when nothing has moved for as long as `limit`.
async fn connect(
    tls: bool,
    limit: Option<Duration>,
    script: impl FnOnce(Peer) + Send + 'static,
) -> AsyncClient {
    let config = ClientConfig {
        read_timeout: limit,
        write_timeout: limit,
        ..ClientConfig::default()
    };
    #[cfg(feature = "tls")]
    if tls {
        let config = ClientConfig {
            tls: Some(scripted::tls()),
            ..config
        };
        let addr = scripted::tls_broker(script);
        return AsyncClient::connect_with(addr, &config).await.unwrap();
    }
    assert!(!tls);
    AsyncClient::connect_with(broker(script), &config)
        .await
        .unwrap()
}

/// Runs `call` with a time limit that only a deadlock runs into, however busy the machine is. The call
/// also has to be `Send`, or a caller could not spawn it.
async fn in_time<T>(call: impl Future<Output = T> + Send) -> T {
    let finished = tokio::time::timeout(Duration::from_secs(60), call).await;
    finished.expect("the call hangs")
}

/// Refuses `count` requests before reading any of them. Then reads them, each of which has to pass
/// `check`, and answers every later request with a `Pong`.
fn refuse_unread(count: usize, check: fn(usize, FrameType, &[u8])) -> impl FnOnce(Peer) + Send {
    move |mut peer| {
        let padding = "x".repeat(MORE_THAN_THE_BUFFERS / count);
        let refusals: Vec<_> = (0..count)
            .map(|nth| (FrameType::Err, format!("{nth} {padding}").into_bytes()))
            .collect();
        peer.send(&refusals);
        for nth in 0..count {
            let (ty, body) = peer.recv().expect("the client hung up");
            check(nth, ty, &body);
        }
        peer.serve(|_, _| vec![pong()]);
    }
}

/// Every request was refused, the client reports the first refusal, and it has read all the others: the
/// next request gets its own reply.
async fn assert_refused_and_in_step<T: std::fmt::Debug>(
    result: Result<T, ClientError>,
    client: &mut AsyncClient,
) {
    match result {
        Err(ClientError::Server(refusal)) => assert_eq!(refusal.split(' ').next(), Some("0")),
        other => panic!("expected the first refusal, got {other:?}"),
    }
    in_time(client.ping()).await.unwrap();
}

/// The payload of the nth message of a window that is larger than the buffers.
fn payload(nth: usize) -> Vec<u8> {
    nth.to_le_bytes().repeat(512)
}

/// How many messages with such a payload it takes.
const MESSAGES: usize = MORE_THAN_THE_BUFFERS / 4096;

fn is_the_nth_message(nth: usize, ty: FrameType, body: &[u8]) {
    assert_eq!(ty, FrameType::Pub);
    assert!(
        decode_pub(body).unwrap().payload == payload(nth),
        "message {nth} was garbled"
    );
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

#[tokio::test]
async fn a_produce_window_may_be_larger_than_the_buffers() {
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let window: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();
    for tls in TRANSPORTS {
        let script = refuse_unread(MESSAGES, is_the_nth_message);
        let mut client = connect(*tls, None, script).await;
        let result = in_time(client.produce_window(&window)).await;
        assert_refused_and_in_step(result, &mut client).await;
    }
}

/// Here every message has a result of its own.
#[tokio::test]
async fn a_window_for_many_streams_may_be_larger_than_the_buffers() {
    const STREAMS: [&str; 3] = ["orders", "jobs", "audit"];
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let to = |nth: usize| Destination::Stream(STREAMS[nth % STREAMS.len()]);
    let window = payloads.iter().enumerate();
    let window: Vec<_> = window
        .map(|(nth, payload)| (to(nth), message(payload)))
        .collect();
    for tls in TRANSPORTS {
        let script = refuse_unread(MESSAGES, |nth, ty, body| {
            assert_eq!(ty, FrameType::PubTo);
            let request = decode_pub_to(body).unwrap();
            assert_eq!(request.stream_id, STREAMS[nth % STREAMS.len()].as_bytes());
            let message = decode_pub(request.pub_body).unwrap();
            assert!(message.payload == payload(nth), "message {nth} was garbled");
        });
        let mut client = connect(*tls, None, script).await;
        let results = in_time(client.publish_window(&window)).await.unwrap();
        assert_eq!(results.len(), MESSAGES);
        for (nth, result) in results.into_iter().enumerate() {
            match result {
                Err(ClientError::Server(refusal)) => {
                    let number = refusal.split(' ').next();
                    assert_eq!(number, Some(nth.to_string().as_str()));
                }
                other => panic!("message {nth}: expected its refusal, got {other:?}"),
            }
        }
        in_time(client.ping()).await.unwrap();
    }
}

#[tokio::test]
async fn a_pipelined_producer_may_hold_back_more_than_the_buffers_hold() {
    for tls in TRANSPORTS {
        let script = refuse_unread(MESSAGES, is_the_nth_message);
        let mut client = connect(*tls, None, script).await;
        let mut producer = client.pipelined_producer_with_window(MESSAGES + 1);
        for nth in 0..MESSAGES {
            producer.produce(&message(&payload(nth))).await.unwrap();
        }
        let result = in_time(producer.finish()).await;
        assert_refused_and_in_step(result, &mut client).await;
    }
}

/// Here the broker reads each message before it answers it.
#[tokio::test]
async fn a_produce_stream_may_be_larger_than_the_buffers() {
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    for tls in TRANSPORTS {
        let script = |peer| refuses_at_length(peer, MORE_THAN_THE_BUFFERS / MESSAGES, payload);
        let mut client = connect(*tls, None, script).await;
        let messages = payloads.iter().map(|payload| message(payload));
        let summary = in_time(client.produce_stream(messages, MESSAGES)).await;
        let summary = summary.unwrap();
        assert_eq!(summary.server_errors, MESSAGES as u64);
        let first = summary.first_server_error.unwrap();
        assert_eq!(first.split(' ').next(), Some("0"));
        in_time(client.ping()).await.unwrap();
    }
}

#[tokio::test]
async fn a_batch_of_acks_may_be_larger_than_the_buffers() {
    let count = MORE_THAN_THE_BUFFERS / 32;
    let acks: Vec<_> = (0..count as u64).map(|offset| (offset, 7)).collect();
    for tls in TRANSPORTS {
        let script = refuse_unread(count, |nth, ty, body| {
            assert_eq!(ty, FrameType::Ack);
            let ack = decode_ack(body).unwrap();
            assert_eq!((ack.offset, ack.generation), (nth as u64, 7));
        });
        let mut client = connect(*tls, None, script).await;
        let result = in_time(client.ack_many(&acks)).await;
        assert_refused_and_in_step(result, &mut client).await;
    }
}

/// The broker sends its replies to the answers before it reads any of those.
#[tokio::test]
async fn the_answers_to_many_transaction_checks_may_be_larger_than_the_buffers() {
    for tls in TRANSPORTS {
        let script = |peer| asks_about_many(peer, MORE_THAN_THE_BUFFERS);
        let mut client = connect(*tls, None, script).await;
        let commit = |_| std::future::ready(TxnDecision::Commit);
        let listening = client.run_transaction_listener(commit, Duration::from_secs(3));
        assert_eq!(in_time(listening).await.unwrap(), MANY);
        in_time(client.ping()).await.unwrap();
    }
}

/// The time limits are for a connection on which nothing moves. Here a single reply takes longer than that to arrive, and
/// the broker reads nothing meanwhile.
#[tokio::test]
async fn a_slow_reply_is_not_taken_for_a_stuck_connection() {
    let limit = Duration::from_secs(2);
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let window: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();
    for tls in TRANSPORTS {
        let script = move |mut peer: Peer| {
            peer.trickle(&(FrameType::Err, b"0 ".repeat(1000)), limit * 3 / 2);
            peer.send(&vec![(FrameType::Err, b"later".to_vec()); MESSAGES - 1]);
            for _ in 0..MESSAGES {
                peer.recv().expect("the client hung up");
            }
            peer.serve(|_, _| vec![pong()]);
        };
        let mut client = connect(*tls, Some(limit), script).await;
        let result = in_time(client.produce_window(&window)).await;
        assert_refused_and_in_step(result, &mut client).await;
    }
}

#[tokio::test]
async fn a_broker_that_neither_reads_nor_answers_is_given_up() {
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let window: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();
    let (connection_ends, end) = mpsc::channel::<()>();
    let script = move |peer: Peer| {
        let _ = end.recv();
        drop(peer);
    };
    let mut client = connect(false, Some(Duration::from_secs(2)), script).await;
    match in_time(client.produce_window(&window)).await {
        Err(ClientError::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut => {}
        other => panic!("expected a timeout, got {other:?}"),
    }
    assert!(client.is_closed());
    drop(connection_ends);
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn a_request_larger_than_the_buffers_arrives_whole_over_tls() {
    let large = vec![7; MORE_THAN_THE_BUFFERS / 2];
    let expected = large.clone();
    let mut client = connect(true, None, move |mut peer| {
        peer.pause = Duration::from_micros(50);
        let (_, body) = peer.recv().expect("the client hung up");
        assert!(
            decode_pub(&body).unwrap().payload == expected,
            "the message was garbled"
        );
        peer.send(&[(FrameType::Err, b"0 no".to_vec())]);
        peer.serve(|_, _| vec![pong()]);
    })
    .await;
    let result = in_time(client.produce(&message(&large))).await;
    assert_refused_and_in_step(result, &mut client).await;
}
