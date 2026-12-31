// SPDX-License-Identifier: MIT OR Apache-2.0
//! A request that is interrupted or cancelled must never leave its reply for the next request to read
//! (#819).
//!
//! The async twin of the sync client's test of the same name: the wire has no request ids, so these
//! tests run the client against a scripted broker, which decides exactly what is sent and when, and
//! check that every reply is paired with its own request after every way a request can end.

#[path = "../../ironbus-client/tests/scripted/notices.rs"]
mod notices;
mod scripted;

use ironbus_client_async::proto::{AckLevel, PubBody};
use ironbus_client_async::{
    AsyncClient, ClientConfig, ClientError, Destination, Message, ProduceAck, RequestMessage,
    StreamConsumerConfig, StreamStart, SubjectOptions, SubscribeOptions, TxnDecision, TxnId,
};
use ironbus_core::request_reply;
use ironbus_core::types::RecordFlags;
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::decode_stream_fetch;
use notices::{
    always_asks, asks_about_two, asks_and_falls_silent, asks_in_between, chatty_broker,
    refuses_first_answer, replies_to_an_answer, reports_first_answer, wants_all_answers,
};
use scripted::{broker, deliver, deliver_with, flow_end, ok, pong, pub_ack};
use std::future::{pending, ready, Future, Ready};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::pin::Pin;
use std::sync::mpsc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tokio::time::timeout;

async fn connect(addr: SocketAddr) -> AsyncClient {
    AsyncClient::connect(addr).await.unwrap()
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

/// A request that a responder has got.
fn request_message() -> RequestMessage {
    let message = Message {
        generation: 1,
        headers: request_reply::encode_request_headers(b"reply.to", &[7; 16], b""),
        payload: b"work".to_vec(),
        ..Message::default()
    };
    RequestMessage::read(message).unwrap()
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
    produce_with_ack_level: |c| c.produce_with_ack_level(&message(b"m"), AckLevel::ServerAndClientAck),
    produce_confirmed: |c| c.produce_confirmed(&message(b"m"), Duration::ZERO),
    produce_window: |c| c.produce_window(&[message(b"m"), message(b"n")]),
    publish_window: |c| c.publish_window(&[
        (Destination::Stream("s"), message(b"m")),
        (Destination::Subject("a.b"), message(b"n")),
    ]),
    publish: |c| c.publish(Destination::Stream("s"), &message(b"m")),
    produce_stream: |c| c.produce_stream([message(b"m"), message(b"n")], 2),
    pipelined_producer: |c| async {
        let mut producer = c.pipelined_producer();
        producer.produce(&message(b"m")).await?;
        producer.produce(&message(b"n")).await?;
        producer.finish().await
    },
    fetch: |c| c.fetch(8),
    fetch_batch: |c| c.fetch_batch(8, 0, Duration::ZERO, true),
    stream_fetch: |c| c.stream_fetch(0, 8, 0),
    stream_fetch_by_time: |c| c.stream_fetch_by_time(0, None, 8, 0),
    stream_commit: |c| c.stream_commit("g", 1),
    streaming_consumer: |c| c.streaming_consumer("s", "g"),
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
    declare_partitioned_stream: |c| c.declare_partitioned_stream("s", 3),
    declare_priority_stream: |c| c.declare_priority_stream("s", 3),
    pause_group: |c| c.pause_group("s", "g", 1),
    resume_group: |c| c.resume_group("s", "g"),
    stream_info: |c| c.stream_info("s"),
    stream_history: |c| c.stream_history("s"),
    publish_to: |c| c.publish_to("s", &message(b"m")),
    publish_to_dedup: |c| c.publish_to_dedup("s", &message(b"m")),
    publish_to_with_priority: |c| c.publish_to_with_priority("s", 1, &message(b"m")),
    subscribe_to: |c| c.subscribe_to("s", "g"),
    subscribe_to_partition: |c| c.subscribe_to_partition("s", 1, "g"),
    subscribe_ephemeral: |c| c.subscribe_ephemeral("s", "g"),
    subscribe_with: |c| c.subscribe_with("s", "g", &SubscribeOptions::default()),
    bind_subject: |c| c.bind_subject("s", "a.*"),
    unbind_subject: |c| c.unbind_subject("s", "a.*"),
    publish_subject: |c| c.publish_subject("a.b", &message(b"m")),
    publish_subject_dedup: |c| c.publish_subject_dedup("a.b", &message(b"m")),
    subscribe_subject: |c| c.subscribe_subject("a.b", "g"),
    subscribe_subject_filtered: |c| c.subscribe_subject_filtered("a.*", "g"),
    subscribe_subject_with: |c| c.subscribe_subject_with("a.b", "g", &SubjectOptions::default()),
    request: |c| c.request("a.b", b"m", Duration::ZERO),
    request_many: |c| c.request_many("a.b", b"m", 2, Duration::ZERO),
    register_responder: |c| c.register_responder("a.b", "g"),
    unregister_responder: |c| c.unregister_responder("a.b"),
    next_request: |c| async {
        c.subscribe("g").await?;
        c.next_request(Duration::ZERO).await
    },
    reply: |c| c.reply(&request_message(), b"m"),
    prepare: |c| c.prepare("s", &message(b"m")),
    transact: |c| c.transact(&TxnId::random(), "s", &message(b"m"), ready(Ok::<(), String>(()))),
    register_transaction_listener: |c| c.register_transaction_listener(b"g"),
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

/// Without a time limit of its own, the client gives up on a broker that does not answer.
#[tokio::test]
async fn every_request_that_gets_no_reply_closes_the_client() {
    let mut calls = JoinSet::new();
    for &(name, request) in REQUESTS {
        calls.spawn(async move {
            // Long enough for a busy machine to connect.
            let config = ClientConfig {
                read_timeout: Some(Duration::from_secs(2)),
                ..ClientConfig::default()
            };
            let addr = answering(|_| Vec::new());
            let mut client = AsyncClient::connect_with(addr, &config).await.unwrap();
            let result = timeout(Duration::from_secs(30), request(&mut client)).await;
            assert!(is_late(&result.expect(name)), "{name}");
            assert!(client.is_closed(), "{name}");
        });
    }
    while let Some(call) = calls.join_next().await {
        call.unwrap();
    }
}

fn is_late<T>(result: &Result<T, ClientError>) -> bool {
    matches!(result, Err(ClientError::Io(e)) if e.kind() == io::ErrorKind::TimedOut)
}

/// The system takes the connection, but the broker hangs.
#[tokio::test]
async fn a_client_does_not_wait_forever_for_the_handshake() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = silent.local_addr().unwrap();
    let limit = Duration::from_millis(100);
    let config = ClientConfig {
        read_timeout: Some(limit),
        ..ClientConfig::default()
    };
    let configs = [
        config.clone(),
        #[cfg(feature = "tls")]
        ClientConfig {
            tls: Some(scripted::tls()),
            ..config
        },
    ];
    for config in configs {
        let start = Instant::now();
        let connected = timeout(
            Duration::from_secs(30),
            AsyncClient::connect_with(addr, &config),
        );
        let connected = connected.await.expect("the call hangs");
        assert!(is_late(&connected), "{connected:?}");
        assert!(start.elapsed() >= limit);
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
        // `publish_window` returns the refusals as the results of the messages, and `produce_stream` counts them.
        let is_fine = ["ping", "publish_window", "produce_stream"].contains(name);
        assert_eq!(result.is_ok(), is_fine, "{name}: {result:?}");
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

/// Nobody answers such a message. But a broker that takes nothing any more must not hold up its client for ever. (Windows takes a
/// message of any size at once.)
#[cfg(unix)]
#[tokio::test]
async fn a_fire_and_forget_publish_does_not_wait_forever() {
    let (done, test_done) = mpsc::channel::<()>();
    let addr = broker(move |peer| {
        let _ = test_done.recv();
        drop(peer);
    });
    let config = ClientConfig {
        write_timeout: Some(Duration::from_millis(100)),
        ..ClientConfig::default()
    };
    let mut client = AsyncClient::connect_with(addr, &config).await.unwrap();
    let payload = vec![0; 12 << 20];
    let message = message(&payload);
    let sent = timeout(
        Duration::from_secs(30),
        client.produce_fire_and_forget(&message),
    );
    assert!(is_late(&sent.await.expect("the call hangs")));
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

/// Whoever wants to know gets told that a message was there already.
#[tokio::test]
async fn a_repeated_message_can_be_told_apart() {
    let mut client = connect(broker(|peer| {
        let mut answers = [FrameType::PubAck, FrameType::PubAckDuplicate]
            .into_iter()
            .cycle();
        peer.serve(move |_, _| vec![(answers.next().unwrap(), pub_ack(3).1)]);
    }))
    .await;
    for duplicate in [false, true] {
        let offset = 3;
        let expected = ProduceAck { offset, duplicate };
        let ack = client.publish_to_dedup("s", &message(b"m")).await.unwrap();
        assert_eq!(ack, expected);
    }
    for duplicate in [false, true] {
        let ack = client.produce_dedup(&message(b"m")).await.unwrap();
        assert_eq!(ack.duplicate, duplicate);
    }
}

#[tokio::test]
async fn an_empty_stream_name_is_answered_like_a_produce() {
    let addr = broker(|peer| {
        // The message was stored already.
        let duplicate = (FrameType::PubAckDuplicate, pub_ack(3).1);
        let mut answers = [duplicate, pong()].into_iter();
        peer.serve(move |_, _| answers.next().into_iter().collect());
    });
    let mut client = connect(addr).await;
    assert_eq!(client.publish_to("", &message(b"m")).await.unwrap(), 3);
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_message_that_cannot_be_decompressed_does_not_take_the_others_with_it() {
    let mut client = connect(answering(|ty| match ty {
        FrameType::Flow => {
            let compressed = RecordFlags::COMPRESSED.bits();
            let garbled = deliver_with(0, compressed, b"", b"\xffgarbled");
            vec![garbled, deliver(1), flow_end()]
        }
        _ => vec![pong()],
    }))
    .await;
    let fetched = client.fetch(8).await.unwrap();
    assert_eq!((fetched.messages.len(), fetched.unreadable.len()), (1, 1));
    assert_eq!(fetched.messages[0].offset, 1);
    assert_eq!(fetched.unreadable[0].message.offset, 0);
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_client_can_leave_messages_compressed() {
    let addr = answering(|ty| match ty {
        FrameType::Flow => {
            let compressed = RecordFlags::COMPRESSED.bits();
            let garbled = deliver_with(0, compressed, b"", b"\xffgarbled");
            vec![garbled, flow_end()]
        }
        _ => vec![pong()],
    });
    let config = ClientConfig {
        decompresses: false,
        ..ClientConfig::default()
    };
    let mut client = AsyncClient::connect_with(addr, &config).await.unwrap();
    let fetched = client.fetch(8).await.unwrap();
    assert!(fetched.unreadable.is_empty());
    assert_eq!(fetched.messages[0].payload, b"\xffgarbled");
    assert_eq!(fetched.messages[0].flags, RecordFlags::COMPRESSED.bits());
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
async fn a_notice_is_never_taken_for_a_reply() {
    let mut client = connect(chatty_broker()).await;
    client.ping().await.unwrap();
    assert_eq!(client.produce(&message(b"m")).await.unwrap(), 0);
    let acks = client.produce_window(&[message(b"m"), message(b"n")]).await;
    let offsets: Vec<u64> = acks.unwrap().iter().map(|ack| ack.offset).collect();
    assert_eq!(offsets, [1, 2]);
    let acked = client.ack_many(&[(0, 1), (1, 1)]).await;
    assert_eq!(acked.unwrap(), [true, true]);
    let streamed = client.produce_stream([message(b"m"), message(b"n")], 2);
    assert_eq!(streamed.await.unwrap().last_offset, Some(4));
    let mut producer = client.pipelined_producer();
    producer.produce(&message(b"m")).await.unwrap();
    assert_eq!(producer.finish().await.unwrap().last_offset, Some(5));
    // The notices do not use up the fetch's credit either.
    assert_eq!(client.fetch(1).await.unwrap().messages.len(), 1);
    client.ping().await.unwrap();
}

fn commit(_: TxnId) -> Ready<TxnDecision> {
    ready(TxnDecision::Commit)
}

/// Commits all transactions, and notes for which ones it was asked.
fn commit_all(asked: &mut Vec<TxnId>) -> impl FnMut(TxnId) -> Ready<TxnDecision> + '_ {
    |txn| {
        asked.push(txn.clone());
        commit(txn)
    }
}

#[tokio::test]
async fn the_transaction_listener_leaves_no_reply_behind() {
    let mut client = connect(asks_about_two()).await;
    let mut asked = Vec::new();
    let time = Duration::from_millis(50);
    let answered = client
        .run_transaction_listener(commit_all(&mut asked), time)
        .await;
    assert_eq!(answered.unwrap(), 2);
    assert_eq!(asked, [TxnId::new(*b"one"), TxnId::new(*b"two")]);
    assert_eq!(client.produce(&message(b"m")).await.unwrap(), 7);
}

#[tokio::test]
async fn a_transaction_check_does_not_wait_for_the_reply_to_the_answer_before_it() {
    // The broker gives a check only a few tries, so it must not wait its turn in the client.
    let mut client = connect(wants_all_answers()).await;
    let answered = client
        .run_transaction_listener(commit, Duration::ZERO)
        .await;
    assert_eq!(answered.unwrap(), 3);
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_slow_decision_does_not_hold_back_the_answer_before_it() {
    let (addr, first_answer) = reports_first_answer();
    let mut client = connect(addr).await;
    let decide = |txn: TxnId| {
        let first_answer = &first_answer;
        async move {
            // It does not even wait until this one is decided.
            while txn.as_bytes() == b"next" && first_answer.try_recv().is_err() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            TxnDecision::Commit
        }
    };
    let listening = client.run_transaction_listener(decide, Duration::ZERO);
    let answered = timeout(Duration::from_secs(20), listening).await;
    let answered = answered.expect("the first answer was held back");
    assert_eq!(answered.unwrap(), 2);
}

#[tokio::test]
async fn the_transaction_listener_stops_at_its_deadline() {
    let mut client = connect(always_asks()).await;
    let listening = client.run_transaction_listener(commit, Duration::from_millis(50));
    let answered = timeout(Duration::from_secs(60), listening).await;
    let answered = answered.expect("the listener went on after its deadline");
    assert!(answered.unwrap() > 0);
    client.ping().await.unwrap();
}

#[tokio::test]
async fn a_refused_answer_ends_the_transaction_listener_and_leaves_no_reply_behind() {
    let mut client = connect(refuses_first_answer()).await;
    let mut asked = Vec::new();
    let time = Duration::from_secs(30);
    let refused = client
        .run_transaction_listener(commit_all(&mut asked), time)
        .await;
    assert!(
        matches!(refused, Err(ClientError::Server(_))),
        "{refused:?}"
    );
    assert_eq!(client.produce(&message(b"m")).await.unwrap(), 7);
    // The check that came with the refusal was kept.
    let answered = client
        .run_transaction_listener(commit_all(&mut asked), Duration::ZERO)
        .await;
    assert_eq!(answered.unwrap(), 1);
    let expected = [&b"late"[..], b"fine", b"next"];
    assert_eq!(asked, expected.map(TxnId::new));
}

#[tokio::test]
async fn the_transaction_listener_takes_every_reply_in_its_turn() {
    // One of the replies to the ping and to the first answer cannot be right.
    for replies in [[ok(), ok()], [pong(), pong()]] {
        let mut client = connect(replies_to_an_answer(replies)).await;
        let answered = client
            .run_transaction_listener(commit, Duration::ZERO)
            .await;
        assert!(
            matches!(answered, Err(ClientError::Unexpected(_))),
            "{answered:?}"
        );
        assert!(client.is_closed());
    }
}

#[tokio::test]
async fn the_transaction_listener_decides_nothing_once_the_client_is_closed() {
    let config = ClientConfig {
        read_timeout: Some(Duration::from_millis(500)),
        ..ClientConfig::default()
    };
    let client = AsyncClient::connect_with(asks_and_falls_silent(), &config);
    let mut client = client.await.unwrap();
    client.ping().await.unwrap();
    let mut asked = Vec::new();
    let answered = client
        .run_transaction_listener(commit_all(&mut asked), Duration::from_millis(50))
        .await;
    assert_eq!(answered.unwrap(), 0);
    assert_eq!(asked, [], "the answer could not be sent");
    assert!(client.is_closed(), "the broker still owes a Pong");
}

#[tokio::test]
async fn a_transaction_check_met_by_another_request_is_answered_later() {
    let mut client = connect(asks_in_between()).await;
    client.ping().await.unwrap();
    // Resolved by the producer itself, so there is nothing left to ask.
    let committed = client.commit(&TxnId::new(*b"committed")).await;
    assert_eq!(committed.unwrap(), 7);
    let cancelled = client.rollback(&TxnId::new(*b"cancelled")).await;
    cancelled.unwrap();
    let mut asked = Vec::new();
    let answered = client
        .run_transaction_listener(commit_all(&mut asked), Duration::ZERO)
        .await;
    assert_eq!(answered.unwrap(), 1);
    assert_eq!(asked, [TxnId::new(*b"kept")]);
}

/// Nothing is owed while the caller makes up its mind, so whoever stops listening there can go on with the client.
#[tokio::test]
async fn a_cancelled_transaction_listener_loses_no_question() {
    let mut client = connect(asks_about_two()).await;
    let decide = |txn: TxnId| async move {
        if txn.as_bytes() == b"two" {
            pending::<()>().await;
        }
        TxnDecision::Commit
    };
    let listening = client.run_transaction_listener(decide, Duration::from_secs(30));
    let cancelled = timeout(Duration::from_secs(2), listening).await;
    assert!(cancelled.is_err(), "{cancelled:?}");
    assert!(!client.is_closed());
    // The broker has got the first answer in the meantime.
    let mut asked = Vec::new();
    let answered = client
        .run_transaction_listener(commit_all(&mut asked), Duration::ZERO)
        .await;
    assert_eq!(answered.unwrap(), 1);
    assert_eq!(asked, [TxnId::new(*b"two")]);
}

#[tokio::test]
async fn a_local_transaction_does_not_run_if_the_broker_refuses_the_message() {
    let refuse = |_| vec![(FrameType::Err, b"no".to_vec())];
    let mut client = connect(answering(refuse)).await;
    let mut has_run = false;
    let local = async {
        has_run = true;
        Ok::<(), String>(())
    };
    let refused = client
        .transact(&TxnId::random(), "", &message(b"m"), local)
        .await;
    assert!(
        matches!(refused, Err(ClientError::Server(_))),
        "{refused:?}"
    );
    assert!(!has_run);
}

#[tokio::test]
async fn a_read_ahead_that_cannot_be_discarded_closes_the_client() {
    // Serves the first window, but not the read-ahead that follows it.
    let addr = broker(|mut peer| {
        peer.start_streaming(0);
        peer.recv().unwrap();
        peer.send(&[deliver(0), flow_end()]);
        while peer.recv().is_some() {}
    });
    let mut client = connect(addr).await;
    let mut consumer = client.streaming_consumer("", "g").await.unwrap();
    assert_eq!(consumer.next_batch().await.unwrap().messages.len(), 1);
    let next = timeout(Duration::from_millis(50), client.stream_fetch(100, 8, 0)).await;
    assert!(next.is_err(), "{next:?}");
    assert!(client.is_closed());
}

#[tokio::test]
async fn dropping_a_streaming_consumer_leaves_the_client_in_step() {
    // Serves two records per window from an endless stream, so there is always a read-ahead in flight.
    let addr = broker(|peer| {
        peer.serve(|ty, body| match ty {
            FrameType::SubTo => vec![ok()],
            FrameType::StreamFetch => {
                let start = decode_stream_fetch(body).unwrap().start_offset;
                vec![deliver(start), deliver(start + 1), flow_end()]
            }
            FrameType::Ping => vec![pong()],
            other => panic!("unexpected request {other:?}"),
        });
    });
    let mut client = connect(addr).await;
    let config = StreamConsumerConfig {
        max_records: 2,
        start: StreamStart::Offset(0),
        ..StreamConsumerConfig::default()
    };
    for ping_between in [true, false, false] {
        // Each new consumer starts over, and must not be handed the last one's read-ahead.
        let consumer = client.streaming_consumer_with("", "g", &config);
        let mut consumer = consumer.await.unwrap();
        let batch = consumer.next_batch().await.unwrap();
        assert_eq!(batch.messages[0].offset, 0);
        if ping_between {
            client.ping().await.unwrap();
        }
    }
    assert!(!client.is_closed());
}
