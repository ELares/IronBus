// SPDX-License-Identifier: MIT OR Apache-2.0
//! Wire-compatibility tests for [`ironbus_client_async::AsyncClient`] against the REAL broker.
//!
//! These mirror the synchronous client's `start_server()` test helper: an in-memory engine, a
//! `spawn_actor` append actor, and a `std::thread` accept loop running the real `ironbus_server::serve`
//! with a shutdown `AtomicBool`. The server is sync / thread-per-connection, so its accept loop runs on
//! a BLOCKING std thread; the async client connects to it over loopback via `tokio::net::TcpStream`.
//! This proves the async client speaks the same wire as the broker, end to end.

use ironbus_client_async::proto::{AckLevel, PubBody, PubDedup};
use ironbus_client_async::{
    AsyncClient, ClientConfig, ClientError, ConfirmOutcome, DeliveryTimes, Destination, Fetch,
    FlushSummary, Message, ProgressOutcome, ServerErrorCode, StreamConsumerConfig, StreamStart,
    StreamSummary, SubscribeOptions, TxnDecision, TxnId, DEFAULT_PIPELINE_WINDOW,
};
use ironbus_core::clock::{Clock, ManualClock};
use ironbus_core::delivery::DeliveryConfig;
use ironbus_core::lease::LeaseConfig;
use ironbus_proto::message::PUB_FLAG_ACK_LEVEL_SHIFT;
use ironbus_server::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};
use ironbus_server::clock::SystemClock;
use ironbus_server::engine::{
    DiskFullPolicy, Engine, EngineConfig, DEFAULT_GROUP_IDLE_EVICT_MS, DEFAULT_MAX_GROUPS,
};
use ironbus_server::server::serve;
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::log::LogConfig;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::thread::JoinHandle;
use std::time::Duration;

/// Opens the in-memory test engine shared by the plaintext and (feature-gated) TLS broker helpers: an
/// `InMemoryFs` with this clock and the historical test `EngineConfig` (64 credit, no caps).
fn open_engine<C: Clock + Clone>(clock: C) -> Engine<InMemoryFs, C> {
    Engine::open(
        InMemoryFs::new(),
        clock,
        EngineConfig {
            min_splice_bytes: 0,
            consume_longpoll_ms: 0,
            storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
            log: LogConfig::default(),
            lease: LeaseConfig::default(),
            delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
            max_in_flight: 16,
            consumer_credit: 64,
            consumer_credit_bytes: 0,
            checkpoint_interval: 1024,
            max_acked_ahead_runs: 1024,
            max_retained_bytes: 0,
            max_age_ms: 0,
            max_messages: 0,
            max_groups: DEFAULT_MAX_GROUPS,
            // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
            max_streams: 0,
            max_open_streams: 0,
            max_metric_streams: 1024,
            group_idle_evict_ms: DEFAULT_GROUP_IDLE_EVICT_MS,
            ram_ceiling_bytes: 0,
            disk_full_policy: DiskFullPolicy::DropNew,
            dedup: ironbus_core::dedup::DedupConfig::default(),
            durability_level: ironbus_server::engine::DurabilityLevel::Sync,
            flush_interval_ms: 0,
            flush_max_bytes: 0,
            codel_target_ms: 0,
            codel_interval_ms: 0,
            retry_budget_ratio_per_million: 0,
            retry_budget_window_ms: 0,
            fire_and_forget_msg_rate: 0,
            fire_and_forget_byte_rate: 0,
            fire_and_forget_refill_ms: 0,
            egress_limit: 0,
            wal_fsync_headroom_bytes: 0,
            sync_max_dirty_bytes: 0,
            compression: ironbus_core::compress::Codec::None,
            default_message_ttl_ms: 0,
            max_delay_ms: 0,
            dead_letter_exchange: None,
            dead_letter_expired: false,
        },
    )
    .unwrap()
}

/// Starts an in-process broker on a loopback port and returns its bound address, a shutdown flag, and
/// the accept-loop thread handle. A faithful copy of the sync client's `start_server` /
/// `start_server_with` / `spawn_serving` helpers: an in-memory engine driven by a `spawn_actor` append
/// actor, served by the real `serve` accept loop on a blocking std thread.
fn start_server() -> (SocketAddr, Arc<AtomicBool>, JoinHandle<()>) {
    start_server_with(SystemClock::new())
}

/// Like [`start_server`], but this clock says what time it is for the engine.
fn start_server_with<C: Clock + Clone + Send + 'static>(
    clock: C,
) -> (SocketAddr, Arc<AtomicBool>, JoinHandle<()>) {
    start_server_for(open_engine(clock.clone()), clock)
}

/// Like [`start_server`], but with this engine.
fn start_server_for<C: Clock + Clone + Send + 'static>(
    engine: Engine<InMemoryFs, C>,
    clock: C,
) -> (SocketAddr, Arc<AtomicBool>, JoinHandle<()>) {
    // The engine is owned by the append actor; the wire server reaches it through the handle. The
    // actor join handle is detached: when the server thread stops, the actor's channel disconnects and
    // it drains and exits on its own.
    let (handle_engine, _actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle = std::thread::spawn({
        let shutdown = Arc::clone(&shutdown);
        move || {
            let beacon = ironbus_server::liveness::LivenessBeacon::new(clock.now_monotonic_nanos());
            serve(&listener, &handle_engine, &shutdown, 16, &clock, &beacon).unwrap();
        }
    });
    (addr, shutdown, handle)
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

/// The headline round-trip: connect the async client to the real broker over loopback, produce a
/// record (offset 0), subscribe, fetch it back (payload matches), and ack it. Proves the async client
/// is wire-compatible with the broker end to end.
#[tokio::test]
async fn async_client_produce_subscribe_fetch_ack_round_trip_against_a_real_server() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();
    // A keepalive proves the simplest request-response works before the data path.
    c.ping().await.unwrap();

    let offset = c
        .produce(&PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"k",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: b"async-msg",
        })
        .await
        .unwrap();
    assert_eq!(offset, 0, "the first produced record lands at offset 0");

    c.subscribe("workers").await.unwrap();

    let fetched = c.fetch(10).await.unwrap();
    assert_eq!(
        fetched.messages.len(),
        1,
        "the produced record is delivered"
    );
    assert_eq!(
        fetched.messages[0].payload, b"async-msg",
        "the payload round-trips byte-for-byte"
    );
    assert_eq!(fetched.messages[0].offset, 0);

    assert!(
        c.ack(fetched.messages[0].offset, fetched.messages[0].generation)
            .await
            .unwrap(),
        "the ack commits the lease"
    );
    // Nothing left to fetch once the only record is acked.
    assert!(
        c.fetch(10).await.unwrap().messages.is_empty(),
        "the acked record is not redelivered"
    );

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// A fire-and-forget produce reads NO reply, so a desync there would corrupt every later
/// request-response. This proves no desync: after a faf produce (offset 0), a following AWAITED produce
/// must get the NEXT offset (1), and both records fetch back in order.
#[tokio::test]
async fn async_fire_and_forget_does_not_desync_the_connection() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();

    // Fire-and-forget: no reply is read. This lands at offset 0 on a quiet, unloaded broker.
    c.produce_fire_and_forget(&PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: true,
        payload: b"faf-0",
    })
    .await
    .unwrap();

    // The very next AWAITED produce must read ITS OWN PubAck (not the absent faf reply) and get the
    // next offset (1). A wrong offset here would prove the faf path left a stale frame in the buffer.
    let offset = c
        .produce(&PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: b"awaited-1",
        })
        .await
        .unwrap();
    assert_eq!(
        offset, 1,
        "the awaited produce gets offset 1, proving the faf produce landed at 0 and left no desync"
    );

    // Both records are present and in order from the default group.
    let fetched = c.fetch(10).await.unwrap();
    assert_eq!(fetched.messages.len(), 2, "both records are delivered");
    assert_eq!(fetched.messages[0].payload, b"faf-0");
    assert_eq!(fetched.messages[0].offset, 0);
    assert_eq!(fetched.messages[1].payload, b"awaited-1");
    assert_eq!(fetched.messages[1].offset, 1);

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The coalescing fire-and-forget producer must also leave the connection framed: buffer two faf
/// produces, flush them, then prove a following awaited produce reads its own ack at the next offset.
/// Gated unix-only for determinism parity with the sync client's unix-scoped wire tests.
#[cfg(all(test, unix))]
#[tokio::test]
async fn async_coalescing_faf_producer_flushes_and_leaves_no_desync() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();
    {
        let mut faf = c.fire_and_forget_producer();
        for payload in [b"c0".as_slice(), b"c1".as_slice()] {
            faf.produce(&PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: true,
                payload,
            })
            .await
            .unwrap();
        }
        // Push the buffered tail (the two small frames never crossed the 32 KiB auto-flush threshold).
        faf.flush().await.unwrap();
    }

    // A following awaited produce must read its own ack at offset 2 (the two coalesced faf records took
    // 0 and 1), proving the coalesced write left the connection framed.
    let offset = c
        .produce(&PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: b"awaited-2",
        })
        .await
        .unwrap();
    assert_eq!(
        offset, 2,
        "the awaited produce follows the two coalesced faf records"
    );

    let fetched = c.fetch(10).await.unwrap();
    assert_eq!(fetched.messages.len(), 3, "all three records are delivered");
    assert_eq!(fetched.messages[2].payload, b"awaited-2");

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// It does not matter how the client gets its messages.
#[tokio::test]
async fn a_message_says_with_which_subject_it_was_published() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    c.bind_subject("", "jobs.new").await.unwrap();
    c.bind_subject("orders", "orders.new").await.unwrap();
    drop(c);
    let one_by_one = ClientConfig {
        understands_deliver_batch: false,
        ..ClientConfig::default()
    };
    for (number, config) in [ClientConfig::default(), one_by_one].iter().enumerate() {
        let mut c = AsyncClient::connect_with(addr, config).await.unwrap();
        assert!(c.tells_subjects());
        for (stream, subject) in [("", "jobs.new"), ("orders", "orders.new")] {
            if number == 0 {
                let message = PubBody {
                    flags: 0,
                    timestamp_ms: 0,
                    key: b"",
                    headers: b"",
                    dedup: None,
                    fire_and_forget: false,
                    payload: b"1",
                };
                let by_subject = (Destination::Subject(subject), message);
                let window = [
                    by_subject,
                    (Destination::Stream(stream), message),
                    by_subject,
                ];
                let acks = c.publish_window(&window).await.unwrap();
                assert!(acks.iter().all(Result::is_ok), "{acks:?}");
            }
            let subjects = |messages: Vec<Message>| {
                let subjects = messages.into_iter().map(|message| message.subject);
                subjects.collect::<Vec<_>>()
            };
            let expected = [subject, "", subject];
            let group = format!("group-{number}");
            c.subscribe_to(stream, &group).await.unwrap();
            assert_eq!(subjects(c.fetch(10).await.unwrap().messages), expected);
            let group = format!("streaming-{number}");
            let mut consumer = c.streaming_consumer(stream, &group).await.unwrap();
            let batch = consumer.next_batch().await.unwrap();
            assert_eq!(subjects(batch.messages), expected);
        }
    }
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// How long a producer waits is up to it (#494), and it can also wait for a consumer (#497).
#[tokio::test]
async fn a_producer_can_wait_for_a_consumer() {
    let (addr, shutdown, handle) = start_server();
    let mut producer = AsyncClient::connect(addr).await.unwrap();
    let message = PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload: b"m",
    };
    for (level, offset) in [
        (AckLevel::NoAck, None),
        (AckLevel::ServerAck, Some(1)),
        (AckLevel::ServerAndClientAck, Some(2)),
    ] {
        let stored = producer.produce_with_ack_level(&message, level).await;
        assert_eq!(stored.unwrap(), offset);
    }
    // Nobody reads anything yet.
    let short = Duration::from_millis(100);
    let nothing = producer.produce_confirmed(&message, short).await.unwrap();
    let expected = (3, ConfirmOutcome::LocalTimeout);
    assert_eq!((nothing.offset, nothing.outcome), expected);

    let mut consumer = AsyncClient::connect(addr).await.unwrap();
    let consume = async {
        let mut next = 0;
        while next < 5 {
            for message in consumer.fetch(8).await.unwrap().messages {
                assert_eq!(message.offset, next);
                let acked = consumer.ack(message.offset, message.generation).await;
                assert!(acked.unwrap());
                next += 1;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let confirmed = producer.produce_confirmed(&message, Duration::from_secs(30));
    let both = async { tokio::join!(confirmed, consume).0 };
    let both = tokio::time::timeout(Duration::from_secs(60), both).await;
    let confirmation = both.expect("the consumer waits for a message").unwrap();
    let expected = (4, ConfirmOutcome::Consumed);
    assert_eq!((confirmation.offset, confirmation.outcome), expected);
    // Every answer has gone to its own request.
    assert_eq!(producer.produce(&message).await.unwrap(), 5);
    drop((producer, consumer));
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The consumers only get the message if the local transaction succeeds, and not before.
#[tokio::test]
async fn a_message_is_published_together_with_a_local_transaction() {
    let (addr, shutdown, handle) = start_server();
    let mut producer = AsyncClient::connect(addr).await.unwrap();
    producer.declare_stream("orders").await.unwrap();
    for stream in ["", "orders"] {
        let mut consumer = AsyncClient::connect(addr).await.unwrap();
        consumer.subscribe_to(stream, "g").await.unwrap();
        let mut waiting = None;
        let paid = async {
            waiting = Some(consumer.fetch(8).await.unwrap().messages.len());
            Ok::<(), String>(())
        };
        let offset = producer
            .transact(&TxnId::random(), stream, &message(b"paid"), paid)
            .await;
        assert_eq!(offset.unwrap(), 0);
        assert_eq!(waiting, Some(0));

        let failed = async { Err::<(), _>("no money") };
        let failed = producer
            .transact(&TxnId::random(), stream, &message(b"failed"), failed)
            .await;
        assert!(
            matches!(&failed, Err(ClientError::LocalTransaction(reason)) if reason == "no money"),
            "{failed:?}"
        );

        // A cancelled call leaves the transaction open, and the producer can still end it.
        let txn = TxnId::random();
        let forever = std::future::pending::<Result<(), String>>();
        let late = message(b"late");
        let cancelled = producer.transact(&txn, stream, &late, forever);
        let cancelled = tokio::time::timeout(Duration::from_secs(1), cancelled).await;
        assert!(cancelled.is_err(), "{cancelled:?}");
        assert_eq!(producer.commit(&txn).await.unwrap(), 1);

        let messages = consumer.fetch(8).await.unwrap().messages;
        let payloads: Vec<_> = messages.iter().map(|m| &m.payload[..]).collect();
        assert_eq!(payloads, [&b"paid"[..], b"late"]);
    }
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// A producer can end between the two steps of a transaction. The broker asks the others of its group what became of it.
#[tokio::test]
async fn a_producer_answers_for_another_one_of_its_group() {
    let clock = Arc::new(ManualClock::new());
    let (addr, shutdown, handle) = start_server_with(Arc::clone(&clock));
    let mut first = AsyncClient::connect(addr).await.unwrap();
    first.register_transaction_listener(b"group").await.unwrap();
    for id in ["commit", "cancel", "unknown"] {
        let (txn, message) = (TxnId::new(id), message(id.as_bytes()));
        first.prepare_with_id(&txn, "", &message).await.unwrap();
    }
    drop(first);

    let mut second = AsyncClient::connect(addr).await.unwrap();
    second
        .register_transaction_listener(b"group")
        .await
        .unwrap();
    // Everything is asked once, and what nobody knows is asked again.
    for (wait, expected) in [(30_000, 3), (15_000, 1)] {
        clock.advance_millis(wait);
        let mut asked = Vec::new();
        for _ in 0..500 {
            let answer = |txn: TxnId| {
                let decision = match txn.as_bytes() {
                    b"commit" => TxnDecision::Commit,
                    b"cancel" => TxnDecision::Rollback,
                    _ => TxnDecision::Unknown,
                };
                asked.push(txn);
                std::future::ready(decision)
            };
            let time = Duration::from_millis(20);
            second.run_transaction_listener(answer, time).await.unwrap();
            if asked.len() >= expected {
                break;
            }
        }
        assert_eq!(asked.len(), expected, "{asked:?}");
        assert_eq!(asked[expected - 1], TxnId::new("unknown"));
    }

    // Only one of them was published, and the last one is still open.
    second.subscribe("g").await.unwrap();
    let messages = second.fetch(8).await.unwrap().messages;
    let payloads: Vec<_> = messages.iter().map(|m| &m.payload[..]).collect();
    assert_eq!(payloads, [b"commit"]);
    assert_eq!(second.commit(&TxnId::new("unknown")).await.unwrap(), 1);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

#[tokio::test]
async fn a_client_can_use_subjects() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    let message = PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload: b"1",
    };
    c.bind_subject("orders", "orders.>").await.unwrap();
    for (offset, subject) in ["orders.us", "orders.eu", "orders.eu.vip"]
        .iter()
        .enumerate()
    {
        let stored = c.publish_subject(subject, &message).await.unwrap();
        assert_eq!(stored, offset as u64);
    }
    // Without a filter, a group gets everything in the stream.
    c.subscribe_subject("orders.us", "all").await.unwrap();
    let subjects = |fetch: Fetch| -> Vec<String> {
        let messages = fetch.messages.into_iter();
        messages.map(|message| message.subject).collect()
    };
    let all = c.fetch(10).await.unwrap();
    assert_eq!(subjects(all), ["orders.us", "orders.eu", "orders.eu.vip"]);
    let filtered = c.subscribe_subject_filtered("orders.eu.*", "vip").await;
    filtered.unwrap();
    assert_eq!(subjects(c.fetch(10).await.unwrap()), ["orders.eu.vip"]);

    assert!(c.unbind_subject("orders", "orders.>").await.unwrap());
    assert!(!c.unbind_subject("orders", "orders.>").await.unwrap());
    let refused = c.publish_subject("orders.us", &message).await;
    let Err(ClientError::Server(error)) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(error.code(), Some(ServerErrorCode::NoStreamForSubject));
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// Each group of responders answers a request once.
#[tokio::test]
async fn requests_are_answered() {
    const WAIT: Duration = Duration::from_secs(30);
    let (addr, shutdown, handle) = start_server();
    let mut requester = AsyncClient::connect(addr).await.unwrap();
    let answer = requester.request("rpc.echo", b"0", WAIT).await;
    assert!(
        matches!(answer, Err(ClientError::NoResponders)),
        "{answer:?}"
    );
    let mut responders = Vec::new();
    for group in ["a", "a", "b"] {
        let mut responder = AsyncClient::connect(addr).await.unwrap();
        responder
            .register_responder("rpc.echo", group)
            .await
            .unwrap();
        responders.push(tokio::spawn(async move {
            let idle = Duration::from_secs(1);
            let answer = |payload: Vec<u8>| async move {
                tokio::task::yield_now().await;
                [&payload, group.as_bytes()].concat()
            };
            let served = responder.serve_requests(100, idle, answer).await;
            (served.unwrap(), responder)
        }));
    }
    for number in ["1", "2", "3"] {
        let replies = requester.request_many("rpc.echo", number.as_bytes(), 2, WAIT);
        let replies = replies.await.unwrap().into_iter();
        let mut texts: Vec<_> = replies.map(|reply| reply.payload).collect();
        texts.sort();
        let expected = ["a", "b"].map(|group| [number, group].concat().into_bytes());
        assert_eq!(texts, expected);
    }
    let mut served = Vec::new();
    for responder in responders {
        let (count, mut client) = responder.await.unwrap();
        served.push(count);
        client.unregister_responder("rpc.echo").await.unwrap();
    }
    assert_eq!((served[0] + served[1], served[2]), (3, 3));
    let answer = requester.request("rpc.echo", b"4", WAIT).await;
    assert!(
        matches!(answer, Err(ClientError::NoResponders)),
        "{answer:?}"
    );
    requester.ping().await.unwrap();
    drop(requester);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The subject does not have to lead to the stream.
#[tokio::test]
async fn a_message_can_name_its_stream_and_a_subject() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    assert!(c.takes_stream_and_subject());
    let message = PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload: b"1",
    };
    let to = |stream, subject| Destination::Exact {
        stream,
        priority: 0,
        subject,
        after: None,
    };
    for stream in ["", "orders"] {
        let ack = c.publish(to(stream, "nobody.has.this"), &message).await;
        assert_eq!(ack.unwrap().offset, 0);
        c.subscribe_to(stream, "g").await.unwrap();
        let messages = c.fetch(1).await.unwrap().messages;
        assert_eq!(messages[0].subject, "nobody.has.this");
    }
    let refused = c.publish(to("orders", "a..b"), &message).await;
    let Err(ClientError::Server(error)) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(error.code(), Some(ServerErrorCode::InvalidSubject));
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// One window can have messages for any streams. One that is refused does not concern the others.
#[tokio::test]
async fn a_window_can_be_for_many_streams() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    c.declare_priority_stream("jobs", 2).await.unwrap();
    let message = |payload: &'static [u8]| PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    };
    let window = [
        (Destination::Stream(""), message(b"a")),
        (Destination::Subject("nobody.has.this"), message(b"b")),
        (Destination::Stream("orders"), message(b"c")),
        (Destination::Priority("jobs", 1), message(b"d")),
        (Destination::Stream("orders"), message(b"e")),
    ];
    let results = c.publish_window(&window).await.unwrap();
    let results = results.into_iter().map(|result| match result {
        Ok(ack) => Ok(ack.offset),
        Err(ClientError::Server(error)) => Err(error.code()),
        Err(other) => panic!("{other}"),
    });
    let nowhere = Err(Some(ServerErrorCode::NoStreamForSubject));
    let expected = [Ok(0), nowhere, Ok(0), Ok(0), Ok(1)];
    assert_eq!(results.collect::<Vec<_>>(), expected);
    assert!(c.publish_window(&[]).await.unwrap().is_empty());

    for (stream, expected) in [("", "a"), ("orders", "ce"), ("jobs", "d")] {
        c.subscribe_to(stream, "workers").await.unwrap();
        let messages = c.fetch(16).await.unwrap().messages;
        let payloads: Vec<_> = messages.into_iter().flat_map(|m| m.payload).collect();
        assert_eq!(payloads, expected.as_bytes(), "{stream}");
    }
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The LOAD-BEARING producer path for the gateway migration: `produce_window` writes a window of N
/// publishes with one coalesced write and drains N `PubAck`s FIFO, returning the offsets in input order.
/// This proves the pipelined durable producer is wire-compatible end to end against the real broker:
/// the window's offsets are `0..N` in order, and every record fetches back in the same order.
#[tokio::test]
async fn async_produce_window_returns_fifo_offsets_against_a_real_server() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();

    // A window of five durable publishes in ONE pipelined batch.
    let payloads: [&[u8]; 5] = [b"w0", b"w1", b"w2", b"w3", b"w4"];
    let window: Vec<PubBody<'_>> = payloads
        .iter()
        .map(|p| PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: p,
        })
        .collect();

    let acks = c.produce_window(&window).await.unwrap();
    assert_eq!(acks.len(), 5, "one ack per windowed publish");
    let offsets: Vec<u64> = acks.iter().map(|a| a.offset).collect();
    assert_eq!(
        offsets,
        vec![0, 1, 2, 3, 4],
        "the window's acks are FIFO: the Nth ack belongs to the Nth publish"
    );
    assert!(
        acks.iter().all(|a| !a.duplicate),
        "no dedup blocks set, so no slot is a duplicate"
    );

    // An empty window never touches the wire and leaves the connection framed.
    assert!(
        c.produce_window(&[]).await.unwrap().is_empty(),
        "an empty window is a no-op empty vec"
    );

    // Every windowed record is durable and fetches back in order.
    c.subscribe("workers").await.unwrap();
    let fetched = c.fetch(10).await.unwrap();
    assert_eq!(fetched.messages.len(), 5, "all five records are delivered");
    for (i, payload) in payloads.iter().enumerate() {
        assert_eq!(fetched.messages[i].payload, *payload);
        assert_eq!(fetched.messages[i].offset, i as u64);
    }

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The payloads of all messages in the default stream.
async fn all_payloads(client: &mut AsyncClient) -> Vec<Vec<u8>> {
    let mut payloads = Vec::new();
    let mut consumer = client.streaming_consumer("", "all").await.unwrap();
    loop {
        let messages = consumer.next_batch().await.unwrap().messages;
        if messages.is_empty() {
            return payloads;
        }
        payloads.extend(messages.into_iter().map(|message| message.payload));
    }
}

/// There are far more messages than the window has room for, so the client sends while the broker answers.
#[tokio::test]
async fn a_produce_stream_goes_on_while_the_answers_arrive() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    let payloads: Vec<_> = (0..100u8).map(|number| vec![b's', number]).collect();
    let messages = payloads.iter().map(|payload| message(payload));
    let summary = c.produce_stream(messages, 8).await.unwrap();
    let expected = StreamSummary {
        acked: 100,
        last_offset: Some(99),
        ..StreamSummary::default()
    };
    assert_eq!(summary, expected);
    assert_eq!(all_payloads(&mut c).await, payloads);

    let empty = c.produce_stream([], 0).await.unwrap();
    assert_eq!(empty, StreamSummary::default());
    assert_eq!(c.produce(&message(b"next")).await.unwrap(), 100);
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

#[tokio::test]
async fn a_pipelined_producer_sends_a_window_at_a_time() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    let payloads: Vec<_> = (0..10u8).map(|number| vec![b'p', number]).collect();
    let stored = |acked, last_offset| FlushSummary {
        acked,
        last_offset: Some(last_offset),
        ..FlushSummary::default()
    };
    let mut producer = c.pipelined_producer_with_window(4);
    assert_eq!(producer.window(), 4);
    for (nth, payload) in payloads.iter().enumerate() {
        let summary = producer.produce(&message(payload)).await.unwrap();
        let expected = match nth {
            3 | 7 => stored(4, nth as u64),
            _ => FlushSummary::default(),
        };
        assert_eq!(summary, expected, "message {nth}");
        assert_eq!(producer.buffered(), (nth + 1) % 4);
    }
    assert_eq!(producer.finish().await.unwrap(), stored(2, 9));
    assert_eq!(all_payloads(&mut c).await, payloads);

    // Nothing to send, and a window without room.
    let producer = c.pipelined_producer();
    assert_eq!(producer.window(), DEFAULT_PIPELINE_WINDOW);
    assert_eq!(producer.finish().await.unwrap(), FlushSummary::default());
    let mut producer = c.pipelined_producer_with_window(0);
    assert_eq!(producer.window(), 1);
    let known = PubDedup {
        producer_id: b"a producer",
        epoch: 1,
        msg_id: b"an order",
        seq: None,
    };
    let order = PubBody {
        dedup: Some(known),
        ..message(b"order")
    };
    assert_eq!(producer.produce(&order).await.unwrap(), stored(1, 10));
    let again = FlushSummary {
        duplicates: 1,
        ..stored(1, 10)
    };
    assert_eq!(producer.produce(&order).await.unwrap(), again);
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The flags of a message can say that nobody waits for an answer. But whoever calls one of these does.
#[tokio::test]
async fn whoever_waits_for_an_answer_gets_one() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    let quiet = PubBody {
        flags: 1 << PUB_FLAG_ACK_LEVEL_SHIFT,
        fire_and_forget: true,
        ..message(b"m")
    };
    let calls = async {
        assert_eq!(c.produce(&quiet).await.unwrap(), 0);
        assert_eq!(c.produce_dedup(&quiet).await.unwrap().offset, 1);
        assert_eq!(c.produce_window(&[quiet, quiet]).await.unwrap().len(), 2);
        let summary = c.produce_stream([quiet, quiet], 1).await.unwrap();
        assert_eq!(summary.last_offset, Some(5));
        let mut producer = c.pipelined_producer();
        producer.produce(&quiet).await.unwrap();
        assert_eq!(producer.finish().await.unwrap().last_offset, Some(6));
    };
    let calls = tokio::time::timeout(Duration::from_secs(60), calls);
    calls.await.expect("a call waits for an answer");
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

#[tokio::test]
async fn many_messages_can_be_confirmed_at_once() {
    let (addr, shutdown, handle) = start_server();
    let mut c = AsyncClient::connect(addr).await.unwrap();
    c.produce_window(&[message(b"m"); 5]).await.unwrap();
    c.subscribe("workers").await.unwrap();
    let messages = c.fetch(5).await.unwrap().messages;
    let mut acks: Vec<_> = messages.iter().map(|m| (m.offset, m.generation)).collect();
    // Not as it was delivered.
    acks[2].1 += 1;
    let confirmed = c.ack_many(&acks).await.unwrap();
    assert_eq!(confirmed, [true, true, false, true, true]);
    assert!(c.ack_many(&[]).await.unwrap().is_empty());

    assert!(c
        .nack(acks[2].0, messages[2].generation, None)
        .await
        .unwrap());
    let left = c.fetch(5).await.unwrap().messages;
    let left: Vec<_> = left.iter().map(|m| m.offset).collect();
    assert_eq!(left, [2]);
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

#[tokio::test]
async fn a_broadcast_group_confirms_everything_before_an_offset() {
    let clock = SystemClock::new();
    let mut engine = open_engine(clock.clone());
    engine.set_broadcast_in("audience", true).unwrap();
    let (addr, shutdown, handle) = start_server_for(engine, clock);
    let mut c = AsyncClient::connect(addr).await.unwrap();
    c.produce_window(&[message(b"m"); 5]).await.unwrap();
    c.subscribe("audience").await.unwrap();
    assert_eq!(c.fetch(3).await.unwrap().messages.len(), 3);
    c.cumulative_ack("audience", 3).await.unwrap();
    // Another consumer goes on after these.
    drop(c);
    let mut c = AsyncClient::connect(addr).await.unwrap();
    let start = std::time::Instant::now();
    while let Err(error) = c.subscribe("audience").await {
        // The broker has not noticed yet that the first one is gone.
        assert!(start.elapsed() < Duration::from_secs(60), "{error}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let left = c.fetch(5).await.unwrap().messages;
    let left: Vec<_> = left.iter().map(|m| m.offset).collect();
    assert_eq!(left, [3, 4]);

    // In other groups, each message is confirmed for itself.
    match c.cumulative_ack("workers", 3).await {
        Err(ClientError::Server(_)) => c.ping().await.unwrap(),
        other => panic!("{other:?}"),
    }
    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The consume-settle NAK path end to end: produce a record, subscribe, fetch it, NAK it (the broker
/// requeues it), then a re-fetch REDELIVERS it under a fresh generation — proving the async `nack`
/// requeued it. The stale (nacked) token can no longer ack; the fresh one commits and drains. The async
/// port of the sync client's `a_nacked_message_is_redelivered_against_a_real_server`.
#[tokio::test]
async fn async_nack_redelivers_a_message_against_a_real_server() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();
    let off = c
        .produce(&PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: b"retry-me",
        })
        .await
        .unwrap();

    c.subscribe("workers").await.unwrap();
    let first = c.fetch(10).await.unwrap().messages;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].payload, b"retry-me");

    // Nack with no explicit delay: the default 30s visibility means the record would not otherwise
    // redeliver within this test, so the nack is what brings it back. The in-process server has an
    // empty backoff schedule, so `None` requeues it immediately.
    assert!(c
        .nack(first[0].offset, first[0].generation, None)
        .await
        .unwrap());

    let second = c.fetch(10).await.unwrap().messages;
    assert_eq!(second.len(), 1, "the nacked record is redelivered");
    assert_eq!(second[0].offset, off);
    assert_eq!(second[0].payload, b"retry-me");
    assert_ne!(
        second[0].generation, first[0].generation,
        "redelivery fences the old generation"
    );

    // The stale (nacked) token can no longer commit; the fresh one does.
    assert!(
        !c.ack(first[0].offset, first[0].generation).await.unwrap(),
        "the nacked generation is fenced"
    );
    assert!(
        c.ack(second[0].offset, second[0].generation).await.unwrap(),
        "the redelivered generation commits"
    );
    assert!(
        c.fetch(10).await.unwrap().messages.is_empty(),
        "the committed record is not redelivered"
    );

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The consume-settle TERM and PROGRESS paths end to end: produce two records, fetch both, extend the
/// first's lease with `progress` (Extended), `term` the second (an intentional drop — committed past,
/// never redelivered), then ack the first so the whole prefix is committed and nothing remains. A
/// `progress`/`term` on a now-stale token is fenced. The async port of the sync client's
/// `term_drops_a_message_and_progress_extends_a_lease`.
#[tokio::test]
async fn async_term_drops_and_progress_extends_against_a_real_server() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();
    for p in [&b"keep"[..], b"drop"] {
        c.produce(&PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: p,
        })
        .await
        .unwrap();
    }

    c.subscribe("workers").await.unwrap();
    let msgs = c.fetch(10).await.unwrap().messages;
    assert_eq!(msgs.len(), 2);

    // Progress on the first: the lease is extended.
    assert_eq!(
        c.progress(msgs[0].offset, msgs[0].generation)
            .await
            .unwrap(),
        ProgressOutcome::Extended
    );
    // Term the second: an intentional drop (committed past, never redelivered, not dead-lettered).
    assert!(c.term(msgs[1].offset, msgs[1].generation).await.unwrap());

    // Ack the first; now the whole prefix is committed and nothing remains.
    assert!(c.ack(msgs[0].offset, msgs[0].generation).await.unwrap());
    assert!(
        c.fetch(10).await.unwrap().messages.is_empty(),
        "the termed record never redelivers"
    );

    // A progress or term on a now-stale token is fenced.
    assert_eq!(
        c.progress(msgs[0].offset, msgs[0].generation)
            .await
            .unwrap(),
        ProgressOutcome::Fenced
    );
    assert!(!c.term(msgs[1].offset, msgs[1].generation).await.unwrap());

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The stream-addressed verbs end to end (#588): a streams-capable async client DECLARES a named
/// stream, queries its `stream_info`, PUBLISHES to it by id (offset 0), and consumes the record back
/// via the named stream's own work-group (`subscribe_to` + `fetch` + `ack`). Proves `declare_stream` /
/// `stream_info` / `publish_to` are wire-compatible with the broker.
#[tokio::test]
async fn async_stream_addressed_declare_publish_consume_round_trip() {
    let (addr, shutdown, handle) = start_server();

    let mut c = AsyncClient::connect(addr).await.unwrap();
    assert!(c.streams_enabled(), "the server confirms stream addressing");

    // A query before declare: the named stream does not exist yet.
    let info = c.stream_info("s").await.unwrap();
    assert!(!info.exists, "an undeclared named stream does not exist");

    // Declare it (idempotent), then a re-declare is still Ok.
    c.declare_stream("s").await.unwrap();
    c.declare_stream("s").await.unwrap();
    let info = c.stream_info("s").await.unwrap();
    assert!(info.exists, "the declared named stream now exists");
    assert_eq!(info.head, 0, "a freshly declared stream has an empty head");
    let id = c.stream_history("s").await.unwrap();
    assert!(id.is_some());
    assert_eq!(c.stream_history("s").await.unwrap(), id);
    assert_ne!(c.stream_history("").await.unwrap(), id);
    assert_eq!(c.stream_history("other").await.unwrap(), None);

    // Publish to the NAMED stream by id: the first record lands at the stream's OWN offset 0.
    let off = c
        .publish_to(
            "s",
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"stream-record",
            },
        )
        .await
        .unwrap();
    assert_eq!(
        off, 0,
        "the named stream has its own offset space starting at 0"
    );

    let info = c.stream_info("s").await.unwrap();
    assert_eq!(
        info.head, 1,
        "the named stream's durable head advanced by one"
    );

    // Subscribe to the named stream's work-group and consume + ack the record via that group.
    c.subscribe_to("s", "g").await.unwrap();
    let fetched = c.fetch(10).await.unwrap();
    assert_eq!(
        fetched.messages.len(),
        1,
        "the named-stream record is delivered"
    );
    assert_eq!(
        fetched.messages[0].payload, b"stream-record",
        "the named-stream payload round-trips byte-for-byte"
    );
    assert_eq!(fetched.messages[0].offset, 0);
    assert!(
        c.ack(fetched.messages[0].offset, fetched.messages[0].generation)
            .await
            .unwrap(),
        "the named-stream record acks"
    );

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// Nobody has to switch on what both sides can do.
#[tokio::test]
async fn a_client_needs_no_settings() {
    let (addr, shutdown, handle) = start_server();
    let client = AsyncClient::connect(addr).await.unwrap();
    assert!(client.streams_enabled());
    assert!(client.streaming_enabled());
    assert!(client.deliver_batch_enabled());
    assert!(client.ephemeral_groups_enabled());
    drop(client);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// A stream with partitions (#693): each message is in one of them, and each partition has a position of its own.
#[tokio::test]
async fn a_stream_with_partitions_is_read_one_partition_at_a_time() {
    let (addr, shutdown, handle) = start_server();
    let mut client = AsyncClient::connect(addr).await.unwrap();
    client
        .declare_partitioned_stream("orders", 3)
        .await
        .unwrap();
    let info = client.stream_info("orders").await.unwrap();
    assert!(info.exists && !info.has_priorities, "{info:?}");
    assert_eq!(info.partitions, 3);

    let message = |payload: &'static [u8]| PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    };
    // Without a key, each one goes to the next partition.
    for payload in [b"a", b"b", b"c"] {
        client
            .publish_to("orders", &message(payload))
            .await
            .unwrap();
    }
    let mut found = Vec::new();
    for partition in 0..3 {
        client
            .subscribe_to_partition("orders", partition, "workers")
            .await
            .unwrap();
        let fetched = client.fetch(10).await.unwrap().messages;
        assert_eq!(fetched.len(), 1, "partition {partition}");
        assert_eq!(fetched[0].offset, 0);
        client.ack(0, fetched[0].generation).await.unwrap();
        found.push(fetched[0].payload.clone());
    }
    found.sort();
    assert_eq!(found, [b"a", b"b", b"c"]);

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// A message has the times that its producer has set, and only its own headers (#549, #555).
#[tokio::test]
async fn a_message_says_when_its_times_are_over() {
    let (addr, shutdown, handle) = start_server();
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let times = DeliveryTimes {
        delay: Some(Duration::from_millis(100)),
        ttl: Some(Duration::from_secs(3_600)),
    };
    let message = PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: &times.with_headers(b"a: b"),
        dedup: None,
        fire_and_forget: false,
        payload: b"payload",
    };
    client.publish_to("orders", &message).await.unwrap();
    client.subscribe_to("orders", "workers").await.unwrap();
    let mut messages = Vec::new();
    for _ in 0..100 {
        if messages.is_empty() {
            let wait = Duration::from_secs(1);
            let fetched = client.fetch_batch(1, 0, wait, false).await.unwrap();
            messages = fetched.messages;
        }
    }
    let [message] = messages.as_slice() else {
        panic!("{messages:?}")
    };
    assert_eq!(message.headers, b"a: b");
    assert!(message.due_at_ms >= Some(message.timestamp_ms + 100));
    assert_eq!(
        message.expires_at_ms,
        Some(message.timestamp_ms + 3_600_000)
    );

    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// The DURABLE Tier-S streaming consume path end to end (#544 / #550): produce a prefix to the default
/// stream, then consume it with the batched-default [`AsyncStreamingConsumer`] (windowed `stream_fetch`
/// + PERIODIC cumulative `stream_commit`, the consumer-managed-offset NATS-pull contract). The payloads
/// match in order and the commit advances; a FRESH streaming consumer resuming from the committed offset
/// sees NOTHING, proving the periodic cumulative commit durably advanced the cursor. This is the path a
/// JetStream-pull-style durable named-stream consumer reuses.
#[tokio::test]
async fn async_streaming_consumer_durably_consumes_and_commits_against_a_real_server() {
    let (addr, shutdown, handle) = start_server();

    // Produce a durable prefix of 10 records to the default stream.
    {
        let mut p = AsyncClient::connect(addr).await.unwrap();
        for i in 0..10u64 {
            p.produce(&PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: &[(i & 0xff) as u8],
            })
            .await
            .unwrap();
        }
    }

    // A Tier-S consumer consumes in windows of 4 with a commit cadence
    // of 2 (commit once windows 1 and 2 are processed, and on drain: periodic, NOT per record). Read-ahead
    // off keeps the assertions on committed/next offsets deterministic.
    let mut c = AsyncClient::connect(addr).await.unwrap();

    let cfg = StreamConsumerConfig {
        max_records: 4,
        commit_every_batches: 2,
        read_ahead: false,
        ..StreamConsumerConfig::default()
    };

    let mut seen = Vec::new();
    {
        let consumer = c.streaming_consumer_with("", "s", &cfg).await;
        let mut consumer = consumer.unwrap();

        let b0 = consumer.next_batch().await.unwrap();
        assert_eq!(
            b0.messages.len(),
            4,
            "window one is a full batch, not one record"
        );
        assert_eq!(b0.messages[0].offset, 0);
        for m in &b0.messages {
            seen.push(m.offset);
        }
        assert_eq!(
            consumer.committed_offset(),
            0,
            "no commit after one window (cadence 2)"
        );
        assert_eq!(consumer.next_offset(), 4);

        let b1 = consumer.next_batch().await.unwrap();
        assert_eq!(b1.messages.len(), 4);
        for m in &b1.messages {
            seen.push(m.offset);
        }
        assert_eq!(
            consumer.committed_offset(),
            0,
            "window two is still being processed"
        );

        let b2 = consumer.next_batch().await.unwrap();
        assert_eq!(b2.messages.len(), 2, "the short tail window");
        for m in &b2.messages {
            seen.push(m.offset);
        }
        assert_eq!(consumer.next_offset(), 10);
        // The cadence (2) is reached: the cumulative commit covers offsets [0, 8).
        assert_eq!(
            consumer.committed_offset(),
            8,
            "periodic commit once two windows are processed"
        );

        // Drained: an empty window flushes the final commit so the whole prefix is durable.
        let b3 = consumer.next_batch().await.unwrap();
        assert!(b3.is_empty(), "the stream has drained to its head");
        assert_eq!(
            consumer.committed_offset(),
            10,
            "the drain flushed the final commit"
        );
    }
    assert_eq!(
        seen,
        (0..10).collect::<Vec<u64>>(),
        "all ten records were delivered in order"
    );
    drop(c);

    // A fresh streaming consumer resuming from the committed offset sees nothing: the periodic
    // cumulative commit durably advanced the group cursor past every record (no per-record ack needed).
    let mut c2 = AsyncClient::connect(addr).await.unwrap();
    let mut resumed = c2.streaming_consumer("", "s").await.unwrap();
    assert_eq!(resumed.next_offset(), 10);
    assert!(
        resumed.next_batch().await.unwrap().is_empty(),
        "everything below offset 10 was durably committed"
    );

    drop(c2);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// End-to-end async client TLS (ADR-0004 / #957), compiled only under `--features tls`. The async twin of
/// the sync client's `a_client_produces_over_a_verified_tls_connection_and_a_wrong_anchor_is_rejected`:
/// an `AsyncClient` VERIFIES a real TLS-terminating broker and produces over the encrypted session, while
/// a client pointed at the WRONG trust anchor is rejected at the handshake (mandatory verification, no
/// plaintext fallback).
#[cfg(feature = "tls")]
mod tls {
    use super::*;
    use ironbus_client_async::{ClientConfig, TlsClientConfig};

    // A long-lived self-signed server cert + key for "localhost", and a DIFFERENT (wrong) trust anchor.
    // The SAME embedded fixtures the sync client's TLS test uses (rcgen pulls banned ring, so no runtime
    // cert generation).
    const TLS_SERVER_CERT: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBVzCB/aADAgECAhMjGIxpQAwb+081fMl2nX2WEMQ8MAoGCCqGSM49BAMCMB4x
HDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIwIBcNMjAwMTAxMDAwMDAwWhgP
MjEwMDAxMDEwMDAwMDBaMB4xHDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+AoxgwFjAU
BgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwIDSQAwRgIhAJ+smDY9Jybx
FoJDOjOor9Cb56IyQQ64ts0roLO5NVx9AiEAnB1pAliacK3UDfG6xKEig12h4tzf
UrjVOalNQ4uwFJg=
-----END CERTIFICATE-----
";
    const TLS_SERVER_KEY: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgWd4kisc5NnK6Nv0I
RL0rrbnn9ozoIOti7I4eisF3CHWhRANCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+A
-----END PRIVATE KEY-----
";
    const TLS_OTHER_CERT: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBWjCCAQCgAwIBAgIUfIjY91xg+z0LSwh5bngCs73UQLswCgYIKoZIzj0EAwIw
HTEbMBkGA1UEAwwSaXJvbmJ1cy10ZXN0LW90aGVyMCAXDTIwMDEwMTAwMDAwMFoY
DzIxMDAwMTAxMDAwMDAwWjAdMRswGQYDVQQDDBJpcm9uYnVzLXRlc3Qtb3RoZXIw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAS/sQWpzoGIBq0tyDdZLN7918LWW/j0
+CsRiYQa+vfAdERrw1POkGOIed4wUocAT9+tMkOY/VB/OSbHJxeZwPSBoxwwGjAY
BgNVHREEETAPgg1vdGhlci5pbnZhbGlkMAoGCCqGSM49BAMCA0gAMEUCIC4trwko
Aq57VS5iw0sm+NFBdTHX5XSCUQvACWp0elXzAiEArjyI3F1SeVHMY/DKGtuy7J/3
toYtkjmdU2eQ2pK/3gM=
-----END CERTIFICATE-----
";

    /// Spins a TLS-terminating in-process broker: the same engine + append actor as [`start_server`], but
    /// served by `serve_clients` with a `TlsTermination`, so every accepted
    /// connection completes a TLS 1.3 handshake before the app-level `Connect`.
    fn start_tls_server() -> (SocketAddr, Arc<AtomicBool>, JoinHandle<()>) {
        let (handle_engine, _actor) =
            spawn_actor(open_engine(SystemClock::new()), DEFAULT_CHANNEL_BOUND);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let server_config =
            ironbus_server::tls::server_config_from_pem(TLS_SERVER_CERT, TLS_SERVER_KEY).unwrap();
        let tls = ironbus_server::server::TlsTermination::with_config(Arc::new(server_config));
        let handle = std::thread::spawn({
            let shutdown = Arc::clone(&shutdown);
            move || {
                let clock = SystemClock::new();
                let beacon =
                    ironbus_server::liveness::LivenessBeacon::new(clock.now_monotonic_nanos());
                let clients = ironbus_server::server::Clients {
                    tls,
                    ..ironbus_server::server::Clients::new(16)
                };
                ironbus_server::server::serve_clients(
                    &listener,
                    &handle_engine,
                    &shutdown,
                    &clock,
                    &beacon,
                    &clients,
                )
                .unwrap();
            }
        });
        (addr, shutdown, handle)
    }

    #[tokio::test]
    async fn async_client_produces_over_a_verified_tls_connection_and_a_wrong_anchor_is_rejected() {
        let (addr, shutdown, handle) = start_tls_server();

        // Correct trust anchor: verify the broker, connect over TLS 1.3, and produce.
        let config = ClientConfig {
            tls: Some(TlsClientConfig::new(TLS_SERVER_CERT.to_vec(), "localhost")),
            ..Default::default()
        };
        let mut client = AsyncClient::connect_with(addr, &config)
            .await
            .expect("the async client verifies the broker and connects");
        let offset = client
            .produce(&PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"produced-over-async-client-tls",
            })
            .await
            .expect("a produce travels over the TLS connection");
        assert_eq!(offset, 0, "the produce is durable at offset 0");

        // Wrong trust anchor: the server certificate does not verify, so the handshake FAILS at connect.
        let bad = ClientConfig {
            tls: Some(TlsClientConfig::new(TLS_OTHER_CERT.to_vec(), "localhost")),
            ..Default::default()
        };
        assert!(
            AsyncClient::connect_with(addr, &bad).await.is_err(),
            "a client with the wrong trust anchor must be rejected at the TLS handshake"
        );

        shutdown.store(true, Ordering::Release);
        drop(client);
        let _ = handle.join();
    }
}

/// A produce whose future is dropped part-way must not have its ack credited to the next message (#819):
/// the client closes, and a new connection carries on.
#[tokio::test]
async fn a_cancelled_produce_is_never_credited_to_the_next_message_against_a_real_server() {
    let (addr, shutdown, handle) = start_server();
    let message = |payload: &'static [u8]| PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    };

    let mut c = AsyncClient::connect(addr).await.unwrap();
    // Polling once sends the message, and its ack is normally still on the way when the call is dropped.
    // The broker can win that race, so repeat until a call really is cut off.
    let first = message(b"first");
    loop {
        let mut produce = std::pin::pin!(c.produce(&first));
        let polled_once = std::future::poll_fn(|cx| Poll::Ready(produce.as_mut().poll(cx))).await;
        if polled_once.is_pending() {
            break;
        }
    }
    let next = c.produce(&message(b"second")).await;
    assert!(matches!(next, Err(ClientError::Closed)), "{next:?}");
    drop(c);

    let mut c = AsyncClient::connect(addr).await.unwrap();
    let offset = c.produce(&message(b"second")).await.unwrap();
    let stored = loop {
        let messages = c.fetch(10).await.unwrap().messages;
        for m in &messages {
            c.ack(m.offset, m.generation).await.unwrap();
        }
        if let Some(m) = messages.into_iter().find(|m| m.offset == offset) {
            break m.payload;
        }
    };
    assert_eq!(stored, b"second");

    drop(c);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}

/// A new group can start with the new messages, also a streaming one. If it is there already, it goes on where it is.
#[tokio::test]
async fn a_new_group_can_start_with_the_new_messages() {
    let (addr, shutdown, handle) = start_server();
    let mut producer = AsyncClient::connect(addr).await.unwrap();
    let config = StreamConsumerConfig {
        start: StreamStart::OnlyNew,
        ..StreamConsumerConfig::default()
    };
    let options = SubscribeOptions {
        only_new: true,
        ..SubscribeOptions::default()
    };
    let payloads = |messages: &[Message]| -> Vec<Vec<u8>> {
        messages.iter().map(|m| m.payload.clone()).collect()
    };
    let message = |payload: &'static [u8]| PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    };
    producer
        .publish_to("orders", &message(b"old"))
        .await
        .unwrap();
    for (after_subscribing, group_was_there) in [(&b"new"[..], false), (b"newer", true)] {
        let mut consumer = AsyncClient::connect(addr).await.unwrap();
        let mut streaming_client = AsyncClient::connect(addr).await.unwrap();
        if group_was_there {
            // Nobody has read this one yet, and it counts although it is older than the subscriptions.
            let missed = message(b"missed");
            producer.publish_to("orders", &missed).await.unwrap();
        }
        consumer
            .subscribe_with("orders", "workers", &options)
            .await
            .unwrap();
        let mut streaming = streaming_client
            .streaming_consumer_with("orders", "replay", &config)
            .await
            .unwrap();
        producer
            .publish_to("orders", &message(after_subscribing))
            .await
            .unwrap();
        let mut expected = vec![after_subscribing.to_vec()];
        if group_was_there {
            expected.insert(0, b"missed".to_vec());
        }
        let messages = consumer.fetch(10).await.unwrap().messages;
        assert_eq!(payloads(&messages), expected);
        for message in messages {
            consumer
                .ack(message.offset, message.generation)
                .await
                .unwrap();
        }
        let batch = streaming.next_batch().await.unwrap();
        assert_eq!(payloads(&batch.messages), expected);
        streaming.finish().await.unwrap();
    }
    drop(producer);
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
}
