// SPDX-License-Identifier: MIT OR Apache-2.0
//! A run of requests may be larger than the socket buffers.
//!
//! The broker answers while it reads, and once its unread replies fill the socket buffers it stops
//! reading. A client that sends the whole run before it reads the first reply then waits for the broker,
//! which waits for the client. The scripted broker here takes that to the extreme, so that it happens on
//! every machine: it sends every reply before it reads the first request.

mod scripted;

use ironbus_client::proto::PubBody;
use ironbus_client::{Client, ClientConfig, ClientError, Destination, TxnDecision};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_ack, decode_pub, decode_pub_to, decode_txn_check_result, encode_txn_resolve,
    TxnResolveBody,
};
use scripted::{broker, pong, Peer};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// More than the socket buffers of one connection hold in one direction.
const MORE_THAN_THE_BUFFERS: usize = 16 << 20;

type Script = Box<dyn FnOnce(Peer) + Send>;

/// Connects to a broker with this script, with the default write timeout of these tests or another one.
type Connect = fn(Script, Option<Duration>) -> Client;

fn over_tcp(script: Script, write_timeout: Option<Duration>) -> Client {
    let config = ClientConfig {
        write_timeout: write_timeout.or(config().write_timeout),
        ..config()
    };
    Client::connect_with(broker(script), &config).unwrap()
}

#[cfg(feature = "tls")]
fn over_tls(script: Script, write_timeout: Option<Duration>) -> Client {
    let config = ClientConfig {
        write_timeout: write_timeout.or(config().write_timeout),
        tls: Some(scripted::tls()),
        ..config()
    };
    Client::connect_with(scripted::tls_broker(script), &config).unwrap()
}

const TRANSPORTS: &[Connect] = &[
    over_tcp,
    #[cfg(feature = "tls")]
    over_tls,
];

/// Timeouts that only a deadlock runs into, however busy the machine is.
fn config() -> ClientConfig {
    ClientConfig {
        read_timeout: Some(Duration::from_secs(60)),
        write_timeout: Some(Duration::from_secs(60)),
        ..ClientConfig::default()
    }
}

/// Refuses `count` requests before reading any of them. Then reads them, each of which has to pass
/// `check`, and answers every later request with a `Pong`, but not at once: a client that was left in
/// non-blocking mode would not wait for it.
fn refuse_unread(count: usize, check: fn(usize, FrameType, &[u8])) -> Script {
    Box::new(move |mut peer| {
        let padding = "x".repeat(MORE_THAN_THE_BUFFERS / count);
        let refusals: Vec<_> = (0..count)
            .map(|nth| (FrameType::Err, format!("{nth} {padding}").into_bytes()))
            .collect();
        peer.send(&refusals);
        for nth in 0..count {
            let (ty, body) = peer.recv().expect("the client hung up");
            check(nth, ty, &body);
        }
        peer.serve(|_, _| {
            std::thread::sleep(Duration::from_millis(50));
            vec![pong()]
        });
    })
}

/// Every request was refused, the client reports the first refusal, and it has read all the others: the
/// next request gets its own reply.
fn assert_refused_and_in_step<T: std::fmt::Debug>(
    result: Result<T, ClientError>,
    client: &mut Client,
) {
    match result {
        Err(ClientError::Server(refusal)) => assert_eq!(refusal.split(' ').next(), Some("0")),
        other => panic!("expected the first refusal, got {other:?}"),
    }
    client.ping().unwrap();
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

#[test]
fn a_produce_window_may_be_larger_than_the_buffers() {
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let window: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();
    for connect in TRANSPORTS {
        let mut client = connect(refuse_unread(MESSAGES, is_the_nth_message), None);
        let result = client.produce_window(&window);
        assert_refused_and_in_step(result, &mut client);
    }
}

/// Here every message has a result of its own.
#[test]
fn a_window_for_many_streams_may_be_larger_than_the_buffers() {
    const STREAMS: [&str; 3] = ["orders", "jobs", "audit"];
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let to = |nth: usize| Destination::Stream(STREAMS[nth % STREAMS.len()]);
    let window = payloads.iter().enumerate();
    let window: Vec<_> = window
        .map(|(nth, payload)| (to(nth), message(payload)))
        .collect();
    for connect in TRANSPORTS {
        let script = refuse_unread(MESSAGES, |nth, ty, body| {
            assert_eq!(ty, FrameType::PubTo);
            let request = decode_pub_to(body).unwrap();
            assert_eq!(request.stream_id, STREAMS[nth % STREAMS.len()].as_bytes());
            is_the_nth_message(nth, FrameType::Pub, request.pub_body);
        });
        let mut client = connect(script, None);
        let results = client.publish_window(&window).unwrap();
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
        client.ping().unwrap();
    }
}

#[test]
fn a_pipelined_producer_may_buffer_more_than_the_buffers_hold() {
    for connect in TRANSPORTS {
        let mut client = connect(refuse_unread(MESSAGES, is_the_nth_message), None);
        let mut producer = client.pipelined_producer_with_window(MESSAGES + 1);
        for nth in 0..MESSAGES {
            producer.produce(&message(&payload(nth))).unwrap();
        }
        let result = producer.finish();
        assert_refused_and_in_step(result, &mut client);
    }
}

#[test]
fn a_batch_of_acks_may_be_larger_than_the_buffers() {
    let count = MORE_THAN_THE_BUFFERS / 32;
    let acks: Vec<_> = (0..count as u64).map(|offset| (offset, 7)).collect();
    for connect in TRANSPORTS {
        let script = refuse_unread(count, |nth, ty, body| {
            assert_eq!(ty, FrameType::Ack);
            let ack = decode_ack(body).unwrap();
            assert_eq!((ack.offset, ack.generation), (nth as u64, 7));
        });
        let mut client = connect(script, None);
        let result = client.ack_many(&acks);
        assert_refused_and_in_step(result, &mut client);
    }
}

/// The broker sends its replies to the answers before it reads any of those. There are never more than some
/// 280 KB of answers at once, so with large buffers this passes even if the client does not read meanwhile.
#[test]
fn the_answers_to_many_transaction_checks_may_be_larger_than_the_buffers() {
    const CHECKS: usize = 1024;
    let id = |nth: usize| format!("{nth:0>256}").into_bytes();
    for connect in TRANSPORTS {
        let script: Script = Box::new(move |mut peer| {
            assert_eq!(peer.recv().unwrap().0, FrameType::Ping);
            let mut frames = vec![pong()];
            for nth in 0..CHECKS {
                let mut body = Vec::new();
                encode_txn_resolve(&TxnResolveBody { txn_id: &id(nth) }, &mut body).unwrap();
                frames.push((FrameType::TxnCheck, body));
            }
            let padding = vec![0; MORE_THAN_THE_BUFFERS / CHECKS];
            frames.extend((0..CHECKS).map(|_| (FrameType::Ok, padding.clone())));
            peer.send(&frames);
            for nth in 0..CHECKS {
                let (ty, body) = peer.recv().expect("the client hung up");
                assert_eq!(ty, FrameType::TxnCheckResult);
                assert_eq!(decode_txn_check_result(&body).unwrap().txn_id, id(nth));
            }
            peer.serve(|_, _| vec![pong()]);
        });
        let mut client = connect(script, None);
        let answered = client
            .run_transaction_listener(|_| TxnDecision::Commit, Duration::from_secs(3))
            .unwrap();
        assert_eq!(answered, CHECKS);
        client.ping().unwrap();
    }
}

/// The write timeout is for a connection on which nothing moves. Here a single reply takes longer than that
/// to arrive, and the broker reads nothing meanwhile.
#[test]
fn a_slow_reply_is_not_taken_for_a_stuck_connection() {
    let limit = Duration::from_secs(2);
    let script = move || -> Script {
        Box::new(move |mut peer| {
            peer.trickle(&(FrameType::Err, b"0 ".repeat(1000)), limit * 3 / 2);
            peer.send(&vec![(FrameType::Err, b"later".to_vec()); MESSAGES - 1]);
            for nth in 0..MESSAGES {
                let (ty, body) = peer.recv().expect("the client hung up");
                is_the_nth_message(nth, ty, &body);
            }
            peer.serve(|_, _| vec![pong()]);
        })
    };
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let window: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();
    for connect in TRANSPORTS {
        let mut client = connect(script(), Some(limit));
        let result = client.produce_window(&window);
        assert_refused_and_in_step(result, &mut client);
    }
}

#[test]
fn a_broker_that_neither_reads_nor_answers_times_out() {
    // Windows takes a window of any size at once, so there the call goes on to wait for the replies.
    let config = ClientConfig {
        read_timeout: Some(Duration::from_secs(5)),
        write_timeout: Some(Duration::from_millis(200)),
        ..config()
    };
    let (connection_ends, end) = mpsc::channel::<()>();
    let addr = broker(move |peer| {
        let _ = end.recv();
        drop(peer);
    });
    let mut client = Client::connect_with(addr, &config).unwrap();
    let payloads: Vec<_> = (0..MESSAGES).map(payload).collect();
    let window: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();

    let started = Instant::now();
    match client.produce_window(&window) {
        Err(ClientError::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut => {}
        other => panic!("expected a timeout, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(30));
    assert!(client.is_closed());
    drop(connection_ends);
}
