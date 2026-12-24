// SPDX-License-Identifier: MIT OR Apache-2.0
//! A request that is interrupted or cancelled must never leave its reply for the next request to read
//! (#819).
//!
//! The async twin of the sync client's test of the same name: the wire has no request ids, so these
//! tests run the client against a scripted broker, which decides exactly what is sent and when, and
//! check that every reply is paired with its own request after every way a request can end.

use ironbus_client_async::proto::PubBody;
use ironbus_client_async::{AsyncClient, ClientConfig, ClientError, StreamConsumerConfig, TxnId};
use ironbus_core::types::RecordFlags;
use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{
    decode_stream_fetch, encode_deliver, encode_info, encode_not_leader, encode_produce_confirm,
    encode_pub_ack, produce_confirm_status, DeliverBody, InfoBody, NotLeaderBody,
    ProduceConfirmBody, PubAckBody,
};
use std::future::Future;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::mpsc;
use std::time::Duration;
use tokio::time::timeout;

/// The broker's end of one connection, on a blocking thread as in the real broker.
struct Peer {
    socket: TcpStream,
    buf: Vec<u8>,
}

impl Peer {
    /// The next request, or `None` once the client has hung up.
    fn recv(&mut self) -> Option<(FrameType, Vec<u8>)> {
        loop {
            if let FrameDecode::Frame {
                type_tag,
                body,
                consumed,
            } = decode_frame(&self.buf).unwrap()
            {
                let request = (FrameType::from_u8(type_tag).unwrap(), body.to_vec());
                self.buf.drain(..consumed);
                return Some(request);
            }
            let mut chunk = [0u8; 4096];
            match self.socket.read(&mut chunk) {
                Ok(n) if n > 0 => self.buf.extend_from_slice(&chunk[..n]),
                _ => return None,
            }
        }
    }

    /// Sends the frames in ONE write, as the broker flushes everything a request produced.
    fn send(&mut self, frames: &[(FrameType, Vec<u8>)]) {
        let mut wire = Vec::new();
        for (ty, body) in frames {
            encode_frame(*ty, body, &mut wire).unwrap();
        }
        // The client may already have given up on this connection.
        let _ = self.socket.write_all(&wire);
    }

    /// Answers every request with whatever `answer` returns, until the client hangs up.
    fn serve(mut self, mut answer: impl FnMut(FrameType, &[u8]) -> Vec<(FrameType, Vec<u8>)>) {
        while let Some((ty, body)) = self.recv() {
            let frames = answer(ty, &body);
            self.send(&frames);
        }
    }
}

/// Starts a broker for one connection. It completes the handshake, confirming every capability, and
/// hands the connection to `script`.
fn broker(script: impl FnOnce(Peer) + Send + 'static) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut peer = Peer {
            socket,
            buf: Vec::new(),
        };
        assert_eq!(peer.recv().unwrap().0, FrameType::Connect);
        let mut info = Vec::new();
        encode_info(
            &InfoBody {
                ephemeral_groups: true,
                streaming: true,
                streams: true,
                ..InfoBody::default()
            },
            &mut info,
        );
        peer.send(&[(FrameType::Info, info)]);
        script(peer);
    });
    addr
}

/// Connects with every capability on.
async fn connect(addr: SocketAddr) -> AsyncClient {
    let config = ClientConfig {
        understands_streams: true,
        understands_streaming: true,
        request_ephemeral_groups: true,
        ..ClientConfig::default()
    };
    AsyncClient::connect_with(addr, &config).await.unwrap()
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

fn pub_ack(offset: u64) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_pub_ack(&PubAckBody { offset }, &mut body);
    (FrameType::PubAck, body)
}

fn consumed(offset: u64) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    let status = produce_confirm_status::CONSUMED;
    encode_produce_confirm(&ProduceConfirmBody { offset, status }, &mut body);
    (FrameType::ProduceConfirm, body)
}

fn pong() -> (FrameType, Vec<u8>) {
    (FrameType::Pong, Vec::new())
}

fn flow_end() -> (FrameType, Vec<u8>) {
    (FrameType::FlowEnd, 0u32.to_le_bytes().to_vec())
}

fn deliver(offset: u64, flags: u8, headers: &[u8], payload: &[u8]) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_deliver(
        &DeliverBody {
            offset,
            generation: 1,
            flags,
            timestamp_ms: 0,
            key: b"",
            headers,
            payload,
        },
        &mut body,
    )
    .unwrap();
    (FrameType::Deliver, body)
}

/// `Send`, so that a client can be used from a spawned task.
type Call<'a> = Pin<Box<dyn Future<Output = Result<(), ClientError>> + Send + 'a>>;
type Request = fn(&mut AsyncClient) -> Call<'_>;

macro_rules! requests {
    ($($name:ident: |$client:ident| $call:expr,)*) => {
        &[$((stringify!($name), |$client| Box::pin(async move { $call.await.map(drop) }))),*]
    };
}

/// Every request the client can make.
const REQUESTS: &[(&str, Request)] = requests! {
    produce: |c| c.produce(&message(b"m")),
    produce_dedup: |c| c.produce_dedup(&message(b"m")),
    produce_window: |c| c.produce_window(&[message(b"m"), message(b"n")]),
    fetch: |c| c.fetch(8),
    fetch_batch: |c| c.fetch_batch(8, 0, 0, true),
    stream_fetch: |c| c.stream_fetch(0, 8, 0),
    stream_fetch_by_time: |c| c.stream_fetch_by_time(0, None, 8, 0),
    stream_commit: |c| c.stream_commit("g", 1),
    streaming_consumer: |c| c.streaming_consumer("g").next_batch(),
    ack: |c| c.ack(0, 1),
    ack_many: |c| c.ack_many(&[(0, 1), (1, 1)]),
    nack: |c| c.nack(0, 1, None),
    term: |c| c.term(0, 1),
    progress: |c| c.progress(0, 1),
    ping: |c| c.ping(),
    subscribe: |c| c.subscribe("g"),
    unsubscribe: |c| c.unsubscribe(),
    cumulative_ack: |c| c.cumulative_ack("g", 1),
    declare_stream: |c| c.declare_stream("s"),
    declare_priority_stream: |c| c.declare_priority_stream("s", 3),
    pause_group: |c| c.pause_group("s", "g", 1),
    resume_group: |c| c.resume_group("s", "g"),
    stream_info: |c| c.stream_info("s"),
    publish_to: |c| c.publish_to("s", &message(b"m")),
    publish_to_with_priority: |c| c.publish_to_with_priority("s", 1, &message(b"m")),
    subscribe_to: |c| c.subscribe_to("s", "g"),
    subscribe_ephemeral: |c| c.subscribe_ephemeral("s", "g"),
    prepare: |c| c.prepare("s", &message(b"m")),
    commit: |c| c.commit(&TxnId::new(*b"t")),
    rollback: |c| c.rollback(&TxnId::new(*b"t")),
};

/// A broker that answers every request with whatever `answer` returns.
fn answering(answer: fn(FrameType) -> Vec<(FrameType, Vec<u8>)>) -> SocketAddr {
    broker(move |peer| peer.serve(|ty, _| answer(ty)))
}

#[tokio::test]
async fn the_late_ack_of_a_cancelled_produce_is_never_taken_for_the_next_message() {
    let (gave_up, client_gave_up) = mpsc::channel();
    let addr = broker(move |mut peer| {
        peer.recv().unwrap();
        client_gave_up.recv().unwrap();
        peer.send(&[pub_ack(41)]);
        // The second message is never answered, so it must never look stored.
        while peer.recv().is_some() {}
    });
    let mut client = connect(addr).await;

    let first = timeout(
        Duration::from_millis(50),
        client.produce(&message(b"first")),
    )
    .await;
    assert!(first.is_err(), "{first:?}");
    gave_up.send(()).unwrap();

    let second = timeout(Duration::from_secs(5), client.produce(&message(b"second"))).await;
    assert!(matches!(second, Ok(Err(ClientError::Closed))), "{second:?}");
}

#[tokio::test]
async fn every_cancelled_request_closes_the_client() {
    for (name, request) in REQUESTS {
        let mut client = connect(answering(|_| Vec::new())).await;
        // One poll sends the request and finds no reply.
        let cancelled = timeout(Duration::ZERO, request(&mut client)).await;
        assert!(cancelled.is_err(), "{name}: {cancelled:?}");
        assert!(client.is_closed(), "{name}");
        let next = timeout(Duration::from_secs(5), client.ping()).await;
        assert!(
            matches!(next, Ok(Err(ClientError::Closed))),
            "{name}, then ping: {next:?}"
        );
    }
}

#[tokio::test]
async fn every_request_that_gets_a_senseless_reply_closes_the_client() {
    for (name, request) in REQUESTS {
        let mut client = connect(answering(|_| vec![(FrameType::Connect, Vec::new())])).await;
        let result = request(&mut client).await;
        assert!(
            matches!(result, Err(ClientError::Unexpected(FrameType::Connect))),
            "{name}: {result:?}"
        );
        assert!(client.is_closed(), "{name}");
    }
}

#[tokio::test]
async fn a_refused_request_leaves_the_client_usable() {
    for (name, request) in REQUESTS {
        let addr = answering(|ty| match ty {
            FrameType::Ping => vec![pong()],
            _ => vec![(FrameType::Err, b"refused".to_vec())],
        });
        let mut client = connect(addr).await;
        let result = request(&mut client).await;
        assert!(
            matches!(result, Ok(()) | Err(ClientError::Server(_))),
            "{name}: {result:?}"
        );
        assert_eq!(result.is_ok(), *name == "ping", "{name}: {result:?}");
        assert!(!client.is_closed(), "{name}");
        client.ping().await.unwrap();
    }
}

#[tokio::test]
async fn a_request_cancelled_while_being_sent_closes_the_client() {
    let (done, test_done) = mpsc::channel::<()>();
    let addr = broker(move |peer| {
        // Never reads, so a request larger than the socket buffers cannot be sent whole.
        let _ = test_done.recv();
        drop(peer);
    });
    let payload = vec![0; 12 << 20];
    let mut client = connect(addr).await;
    let sending = timeout(
        Duration::from_millis(50),
        client.produce(&message(&payload)),
    )
    .await;
    assert!(sending.is_err(), "{sending:?}");
    assert!(client.is_closed());
    drop(done);
}

#[tokio::test]
async fn a_fire_and_forget_publish_owes_no_reply() {
    let addr = answering(|ty| match ty {
        FrameType::Pub => Vec::new(),
        _ => vec![pong()],
    });
    let mut client = connect(addr).await;
    client
        .produce_fire_and_forget(&message(b"m"))
        .await
        .unwrap();
    client.ping().await.unwrap();
    let mut producer = client.fire_and_forget_producer();
    producer.produce(&message(b"m")).await.unwrap();
    producer.flush().await.unwrap();
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_fire_and_forget_publish_does_not_hide_an_interrupted_request() {
    let mut client = connect(answering(|_| Vec::new())).await;
    let cancelled = timeout(Duration::ZERO, client.produce(&message(b"m"))).await;
    assert!(cancelled.is_err());

    // It owes no reply itself, but the broker still owes the one before.
    let mut producer = client.fire_and_forget_producer();
    producer.produce(&message(b"m")).await.unwrap();
    let flushed = producer.flush().await;
    assert!(matches!(flushed, Err(ClientError::Closed)), "{flushed:?}");
    let sent = client.produce_fire_and_forget(&message(b"m")).await;
    assert!(matches!(sent, Err(ClientError::Closed)), "{sent:?}");
}

#[tokio::test]
async fn an_empty_stream_name_is_answered_like_a_produce() {
    let addr = broker(|peer| {
        let mut leader = Vec::new();
        let leader_hint = "10.0.0.2:7000";
        encode_not_leader(&NotLeaderBody { leader_hint }, &mut leader).unwrap();
        // The message is stored already; then this node is no longer the leader.
        let mut answers = [
            (FrameType::PubAckDuplicate, pub_ack(3).1),
            (FrameType::NotLeader, leader),
            pong(),
        ]
        .into_iter();
        peer.serve(move |_, _| answers.next().into_iter().collect());
    });
    let mut client = connect(addr).await;
    assert_eq!(client.publish_to("", &message(b"m")).await.unwrap(), 3);
    match client.publish_to("", &message(b"m")).await {
        Err(ClientError::NotLeader { leader_hint }) => {
            assert_eq!(leader_hint.as_deref(), Some("10.0.0.2:7000"));
        }
        other => panic!("expected a redirect to the leader, got {other:?}"),
    }
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_message_that_does_not_decompress_leaves_the_client_usable() {
    let mut client = connect(answering(|ty| match ty {
        FrameType::Flow => {
            let compressed = RecordFlags::COMPRESSED.bits();
            let garbled = deliver(0, compressed, b"", b"\xffgarbled");
            vec![garbled, deliver(1, 0, b"", b"m"), flow_end()]
        }
        _ => vec![pong()],
    }))
    .await;
    let fetched = client.fetch(8).await;
    assert!(
        matches!(fetched, Err(ClientError::Decompress { .. })),
        "{fetched:?}"
    );
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_request_that_cannot_be_encoded_leaves_the_client_usable() {
    let mut client = connect(answering(|_| vec![pong()])).await;
    let too_large = client.produce(&message(&vec![0; 17 << 20])).await;
    assert!(
        matches!(too_large, Err(ClientError::Frame(_) | ClientError::Body(_))),
        "{too_large:?}"
    );
    assert!(!client.is_closed());
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_confirmation_is_never_taken_for_a_reply() {
    // The broker sends one in front of every reply.
    let addr = broker(|peer| {
        let mut next = 0;
        peer.serve(move |ty, _| {
            let reply = match ty {
                FrameType::Ping => pong(),
                FrameType::Pub => {
                    next += 1;
                    pub_ack(next - 1)
                }
                FrameType::Ack => (FrameType::AckStatus, vec![1]),
                FrameType::Flow => flow_end(),
                other => panic!("unexpected request {other:?}"),
            };
            vec![consumed(900), reply]
        });
    });
    let mut client = connect(addr).await;
    client.ping().await.unwrap();
    assert_eq!(client.produce(&message(b"m")).await.unwrap(), 0);
    let acks = client.produce_window(&[message(b"m"), message(b"n")]).await;
    let offsets: Vec<u64> = acks.unwrap().iter().map(|ack| ack.offset).collect();
    assert_eq!(offsets, [1, 2]);
    let acked = client.ack_many(&[(0, 1), (1, 1)]).await;
    assert_eq!(acked.unwrap(), [true, true]);
    // It does not use up the fetch's credit either.
    assert!(client.fetch(1).await.unwrap().messages.is_empty());
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_read_ahead_that_cannot_be_discarded_closes_the_client() {
    // Serves the first window, but not the read-ahead that follows it.
    let addr = broker(|mut peer| {
        peer.recv().unwrap();
        peer.send(&[deliver(0, 0, b"", b"m"), flow_end()]);
        while peer.recv().is_some() {}
    });
    let mut client = connect(addr).await;
    let batch = client.streaming_consumer("g").next_batch().await.unwrap();
    assert_eq!(batch.messages.len(), 1);
    let next = timeout(Duration::from_millis(50), client.stream_fetch(100, 8, 0)).await;
    assert!(next.is_err(), "{next:?}");
    assert!(client.is_closed());
}

#[tokio::test]
async fn dropping_a_streaming_consumer_leaves_the_client_in_step() {
    // Serves two records per window from an endless stream, so there is always a read-ahead in flight.
    let addr = broker(|peer| {
        peer.serve(|ty, body| match ty {
            FrameType::StreamFetch => {
                let start = decode_stream_fetch(body).unwrap().start_offset;
                let record = |offset| deliver(offset, 0, b"", b"m");
                vec![record(start), record(start + 1), flow_end()]
            }
            FrameType::Ping => vec![pong()],
            other => panic!("unexpected request {other:?}"),
        });
    });
    let mut client = connect(addr).await;
    let config = StreamConsumerConfig {
        max_records: 2,
        ..StreamConsumerConfig::default()
    };
    for ping_between in [true, false, false] {
        // Each new consumer starts over, and must not be handed the last one's read-ahead.
        let mut consumer = client.streaming_consumer_with("g", &config);
        let batch = consumer.next_batch().await.unwrap();
        assert_eq!(batch.messages[0].offset, 0);
        if ping_between {
            client.ping().await.unwrap();
        }
    }
    assert!(!client.is_closed());
}
