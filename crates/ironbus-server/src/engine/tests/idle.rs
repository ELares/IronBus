// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what the broker does on its own, without a request.

use super::*;
use ironbus_core::confirm::ConfirmStatus;
use ironbus_core::txn::TxnConfig;
use ironbus_storage::compaction::{CompactionConfig, CompactionMode};

type Fs = InMemoryFs;

fn start<F: Filesystem + Clone>(fs: F, config: &EngineConfig) -> TestEngine<F> {
    Engine::open(fs, Arc::new(ManualClock::new()), config.clone()).unwrap()
}

/// Lets time pass for a broker that gets no requests, and returns how often it has looked what is due.
pub(super) fn wait<F: Filesystem + Clone>(e: &mut TestEngine<F>, millis: u64) -> u64 {
    let clock = e.log.clock_clone();
    let mut left = millis;
    for looks in 1..=millis {
        e.do_what_is_due();
        let rest = u64::try_from(e.rest_time().as_millis()).unwrap();
        if rest >= left {
            clock.advance_millis(left);
            e.do_what_is_due();
            return looks + 1;
        }
        clock.advance_millis(rest);
        left -= rest;
    }
    panic!("the broker never rests");
}

fn first_kept<F: Filesystem + Clone>(e: &TestEngine<F>, kind: &Kind<F>) -> u64 {
    kind.log(e).earliest_offset().get()
}

/// Messages that are too old go, although nobody publishes any more, and also those of the newest segment. But what a group has
/// not confirmed stays.
#[test]
fn old_messages_go_without_a_request() {
    for kind in kinds::<Fs>() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            max_age_ms: 80_000,
            ..config(10, 5)
        };
        let mut e = start(Fs::new(), &config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..3 {
            kind.publish(&mut e, number).unwrap();
        }
        assert_eq!(kind.read(&mut e, "g"), Some(0));
        wait(&mut e, 200_000);
        assert_eq!(first_kept(&e, &kind), 0, "{}", kind.name);
        kind.reads(&mut e, "g", 1..3);
        wait(&mut e, 10_000);
        assert_eq!(first_kept(&e, &kind), 3, "{}", kind.name);
        kind.publish(&mut e, 3).unwrap();
        kind.reads(&mut e, "g", 3..4);
    }
}

/// A client can ask where a stream begins and ends (#693). In one with partitions or levels, only each of them could say so.
#[test]
fn the_broker_knows_where_a_stream_begins() {
    for kind in kinds::<Fs>() {
        let name = kind.name;
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            max_age_ms: 80_000,
            ..config(10, 5)
        };
        let mut e = start(Fs::new(), &config);
        assert_eq!(
            e.stream_info(kind.stream).unwrap().exists,
            kind.stream.is_empty(),
            "{name}"
        );
        (kind.declare)(&mut e).unwrap();
        for number in 0..3 {
            kind.publish(&mut e, number).unwrap();
        }
        let has_parts = matches!(name, "partitioned" | "priority");
        let info = |earliest, head| StreamInfoResponseBody {
            exists: true,
            head: if has_parts { 0 } else { head },
            earliest: if has_parts { 0 } else { earliest },
            partitions: if has_parts { 2 } else { 1 },
            has_priorities: name == "priority",
            history: None,
        };
        assert_eq!(e.stream_info(kind.stream).unwrap(), info(0, 3), "{name}");
        wait(&mut e, 200_000);
        assert_eq!(first_kept(&e, &kind), 3, "{name}");
        kind.publish(&mut e, 3).unwrap();
        assert_eq!(e.stream_info(kind.stream).unwrap(), info(3, 4), "{name}");
    }
}

/// If a stream cannot be opened right now, the answer is an error, and not that it holds nothing.
#[test]
fn a_stream_that_cannot_be_opened_is_not_called_empty() {
    let (fs, control) = FaultFs::new(Fs::new());
    let config = EngineConfig {
        max_open_streams: 1,
        ..config(10, 5)
    };
    let mut e = start(fs, &config);
    // The second one closes the first one.
    for stream in ["first", "second"] {
        publish_to(&mut e, stream, b"key");
    }
    control.set_fail_read(true);
    let refused = e.stream_info("first");
    assert!(refused.is_err(), "{refused:?}");
    control.set_fail_read(false);
    assert_eq!(e.stream_info("first").unwrap().head, 1);
}

/// A stream with few messages would have all of them in one segment for very long.
#[test]
fn a_message_stays_only_a_little_longer_than_its_time() {
    const MAX_AGE_MS: u64 = 800_000;
    for kind in kinds::<Fs>() {
        let name = kind.name;
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            max_age_ms: MAX_AGE_MS,
            ..config(10, 5)
        };
        let mut e = start(Fs::new(), &config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..300 {
            // One message every ten seconds.
            let sent = |number: u64| number * 10_000;
            let message = Append {
                timestamp_ms: sent(number),
                ..part_keyed(b"key", b"message")
            };
            e.produce_in_stream(kind.stream, &message).unwrap();
            wait(&mut e, 10_000);
            let (now, first) = (sent(number + 1), first_kept(&e, &kind));
            let latest = MAX_AGE_MS + MAX_AGE_MS / 8 + 20_000;
            assert!(now - sent(first) <= latest, "{name}: {number}");
            let is_too_old = |last: u64| now - sent(last) > MAX_AGE_MS;
            assert!(first.checked_sub(1).map_or(true, is_too_old), "{name}");
            assert!(kind.log(&e).segment_count() <= 10, "{name}: {number}");
        }
    }
}

/// With the level `interval`, a confirmed message is synced in time, whether another request comes or not.
#[test]
fn the_level_interval_syncs_without_a_request() {
    let start_with = |level, millis, bytes| {
        let mut e = start(
            Fs::new(),
            &EngineConfig {
                durability_level: level,
                flush_interval_ms: millis,
                flush_max_bytes: bytes,
                ..config(10, 5)
            },
        );
        e.produce(&append_at(b"message")).unwrap();
        assert!(e.log.has_unsynced_records());
        e
    };
    let mut e = start_with(DurabilityLevel::Interval, 700, 0);
    wait(&mut e, 699);
    assert!(e.log.has_unsynced_records());
    wait(&mut e, 1);
    assert!(!e.log.has_unsynced_records());
    assert_eq!(e.registry.fsync_duration().count(), 1);
    // The broker has nothing more to do, so it only looks after its logs every ten seconds.
    assert!(wait(&mut e, 100_000) <= 12);
    assert_eq!(e.registry.fsync_duration().count(), 1);

    // These have promised nothing.
    for (level, bytes) in [
        (DurabilityLevel::Interval, 1_000),
        (DurabilityLevel::Async, 0),
        (DurabilityLevel::None, 0),
    ] {
        let mut e = start_with(level, 0, bytes);
        assert!(wait(&mut e, 100_000) <= 12);
        assert!(e.log.has_unsynced_records());
    }
}

/// How long the broker waits for a request depends on what is due next.
#[test]
fn the_broker_rests_until_something_is_due() {
    let config = EngineConfig {
        durability_level: DurabilityLevel::Interval,
        flush_interval_ms: 700,
        ..config(10, 5)
    };
    let mut e = start(Fs::new(), &config);
    let clock = e.log.clock_clone();
    let rest = |e: &TestEngine<Fs>| e.rest_time().as_millis();
    e.do_what_is_due();
    assert_eq!(rest(&e), 10_000);
    clock.advance_millis(4_000);
    assert_eq!(rest(&e), 6_000);
    // Somebody has to end this one.
    e.set_txn_config(TxnConfig {
        timeout_ms: 2_000,
        ..TxnConfig::default()
    });
    e.txn_prepare(b"id", "", &append_at(b"message"), b"")
        .unwrap();
    assert_eq!(rest(&e), 2_000);
    // The first message is synced at once, because the last sync was long ago.
    for _ in 0..2 {
        e.produce(&append_at(b"message")).unwrap();
    }
    assert_eq!(rest(&e), 700);
    clock.advance_millis(699);
    assert_eq!(rest(&e), 1);
    clock.advance_millis(5);
    assert_eq!(rest(&e), 1);
    e.do_what_is_due();
    assert_eq!(rest(&e), 2_000 - 704);
}

/// Whatever goes wrong, the broker does not try it again and again without a pause.
#[test]
fn the_broker_also_rests_after_a_failure() {
    let config = EngineConfig {
        max_age_ms: 80_000,
        durability_level: DurabilityLevel::Interval,
        flush_interval_ms: 1_000,
        ..config(10, 5)
    };
    // A segment that cannot be deleted.
    let (fs, control) = FaultFs::new(Fs::new());
    let mut e = start(fs, &config);
    e.produce(&append_at(b"message")).unwrap();
    control.set_undeletable(Some(&segment_file_name(0)));
    assert!(wait(&mut e, 200_000) <= 30);
    let failures = e.housekeeping_failures().retention;
    assert!((5..=20).contains(&failures), "{failures}");
    control.set_undeletable(None);
    wait(&mut e, 20_000);
    assert_eq!(e.log.earliest_offset().get(), 1);

    // A sync that fails is the end of the log. The first message is synced at once, because the last sync was long ago.
    for _ in 0..2 {
        e.produce(&append_at(b"message")).unwrap();
    }
    assert!(e.log.has_unsynced_records());
    control.set_fail_sync(true);
    assert!(wait(&mut e, 100_000) <= 15);
    assert!(!e.log.is_writable());

    // A transaction that cannot be ended.
    let (fs, control) = FaultFs::new(Fs::new());
    let mut e = start(fs, &config);
    e.set_txn_config(TxnConfig {
        timeout_ms: 60_000,
        ..TxnConfig::default()
    });
    e.txn_prepare(b"id", "", &append_at(b"message"), b"")
        .unwrap();
    control.set_fail_write(true);
    let looks = wait(&mut e, 200_000);
    assert!(looks <= 50, "{looks}");
    assert_eq!(e.open_transactions(), 1);
}

/// A group that nobody uses any more goes, and the producer that waits for a consumer hears that none has confirmed.
#[test]
fn groups_and_confirmations_end_without_a_request() {
    let mut e = start(Fs::new(), &config_with_idle_evict_ms(5_000));
    let offset = e.produce(&append_at(b"message")).unwrap();
    let producer = MemberId::new(7);
    e.register_l2_confirm(offset, producer);
    let Poll::Message(d) = e.poll_in("g", 0).unwrap() else {
        panic!("there is a message");
    };
    assert_eq!(e.ack_in("g", &d.token), AckResult::Acked);
    assert!(e.groups.contains_key("g"));
    wait(&mut e, 20_000);
    assert!(!e.groups.contains_key("g"));
    assert!(e.drain_l2_confirms(producer).is_empty());
    wait(&mut e, 300_000);
    let told = e.drain_l2_confirms(producer);
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].status, ConfirmStatus::TimedOut);
}

/// A log that a compaction has just begun to work on, one small step for each look.
pub(super) fn compacting(kind: &Kind<Fs>, config: &EngineConfig) -> TestEngine<Fs> {
    let config = EngineConfig {
        storage_mode: kind.storage_mode,
        log: LogConfig {
            max_segment_bytes: 200,
            ..config.log
        },
        ..config.clone()
    };
    let mut e = start(Fs::new(), &config);
    (kind.declare)(&mut e).unwrap();
    for _ in 0..60 {
        let message = part_keyed(b"key", b"message");
        e.produce_in_stream(kind.stream, &message).unwrap();
    }
    wait(&mut e, 1);
    e.set_compaction_config(CompactionConfig {
        mode: CompactionMode::InSteps,
        ..CompactionConfig::enabled()
    });
    let message = part_keyed(b"key", b"message");
    e.produce_in_stream(kind.stream, &message).unwrap();
    assert_eq!(kind.log(&e).durable_record_count(), 61, "{}", kind.name);
    e
}

/// A compaction goes on in small steps, also without a request. When it is over, the broker rests as before.
#[test]
fn a_compaction_goes_on_without_a_request() {
    for kind in kinds::<Fs>() {
        if kind.name == "shared" {
            continue; // this log is never compacted
        }
        let mut e = compacting(&kind, &config(10, 5));
        let looks = wait(&mut e, 5_000);
        assert!((5..50).contains(&looks), "{}: {looks}", kind.name);
        let left = kind.log(&e).durable_record_count();
        assert!(left < 10, "{}: {left}", kind.name);
        assert!(wait(&mut e, 100_000) <= 12, "{}", kind.name);
    }
}

/// If the last message of a log is a deletion, a compaction can remove it before another one comes. A consumer that has not
/// read it yet goes on after it.
#[test]
fn a_deletion_at_the_end_can_go_before_it_is_read() {
    // It has to be in the same partition as the others.
    let two = PartitionCount::new(2).unwrap();
    let is_there = |key: &[u8; 1]| ironbus_core::partition::partition_for_key(key, two).get() == 1;
    let deleted = (0..=9).map(|key| [key]).find(is_there).unwrap();
    for kind in kinds::<Fs>() {
        let name = kind.name;
        if name == "shared" {
            continue; // this log is never compacted
        }
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            max_age_ms: 800_000,
            ..config(10, 5)
        };
        let mut e = start(Fs::new(), &config);
        (kind.declare)(&mut e).unwrap();
        e.set_compaction_config(CompactionConfig {
            tombstone_ttl_ms: 1_000,
            ..CompactionConfig::enabled()
        });
        kind.publish(&mut e, 0).unwrap();
        for payload in [&b"content"[..], b""] {
            try_publish_to(&mut e, kind.stream, &deleted, payload).unwrap();
        }
        // The segment is finished after a while, although nothing is published, so that its messages can go in time.
        wait(&mut e, 200_000);
        assert_eq!(kind.log(&e).durable_record_count(), 1, "{name}");

        assert_eq!(kind.read(&mut e, "g"), Some(0), "{name}");
        match (kind.poll)(&mut e, "g", 0) {
            Ok(Poll::Compacted { from, to }) => {
                assert_eq!((from.get(), to.get()), (1, 3), "{name}");
            }
            other => panic!("{name}: {other:?}"),
        }
        assert_eq!(kind.read(&mut e, "g"), None, "{name}");
        let can_be_streamed = ["default", "named"].contains(&name);
        if can_be_streamed {
            assert_eq!(streamed(&mut e, kind.stream, 0), [0], "{name}");
            assert_eq!(streamed(&mut e, kind.stream, 1), [0; 0], "{name}");
        }
        kind.publish(&mut e, 3).unwrap();
        assert_eq!(kind.read(&mut e, "g"), Some(3), "{name}");
        if can_be_streamed {
            assert_eq!(streamed(&mut e, kind.stream, 1), [3], "{name}");
        }
    }
}

/// The offsets that a streaming consumer gets from `start` on, in parts of one message.
fn streamed(e: &mut TestEngine<Fs>, stream: &str, start: u64) -> Vec<u64> {
    let member = MemberId::new(0);
    let consumer = Subscription {
        streaming: Streaming::Only,
        ..Subscription::to(stream, "s")
    };
    e.subscribe(&consumer, member).unwrap();
    let mut offsets = Vec::new();
    let mut rest = Some(Window::new(Offset::new(start), 100, None).in_parts_of(1));
    for _ in 0..10 {
        let Some(window) = rest else {
            return offsets;
        };
        let batch = e.stream_fetch_in_stream(stream, "s", member, window);
        let batch = batch.unwrap();
        offsets.extend(batch.records.iter().map(|record| record.offset.get()));
        rest = batch.rest;
    }
    panic!("the answer has no end: {offsets:?}");
}

/// A stream can be closed in the middle of a compaction. The broker must not look for it for ever then.
#[test]
fn a_compaction_ends_with_its_stream() {
    let kinds = kinds::<Fs>();
    let kind = kinds.iter().find(|kind| kind.name == "named").unwrap();
    let one_open_stream = EngineConfig {
        max_open_streams: 1,
        ..config(10, 5)
    };
    let mut e = compacting(kind, &one_open_stream);
    publish_to(&mut e, "other", b"key");
    assert!(!e.streams.is_open(&sid(kind.stream)));
    assert!(wait(&mut e, 100_000) <= 12);
    // When it is open again, the compaction starts again.
    let message = part_keyed(b"key", b"message");
    e.produce_in_stream(kind.stream, &message).unwrap();
    wait(&mut e, 5_000);
    assert!(kind.log(&e).durable_record_count() < 10);
}

/// If a full log can delete its oldest messages, it does not need a pass for each new segment.
#[test]
fn only_a_log_that_refuses_messages_is_compacted_early() {
    let mut e = start(Fs::new(), &config(10, 5));
    e.set_compaction_config(CompactionConfig::enabled());
    for (policy, when_full) in [
        (DiskFullPolicy::DropNew, true),
        (DiskFullPolicy::DropOldest, false),
    ] {
        e.disk_full_policy = policy;
        let expected = CompactionConfig {
            when_full,
            ..CompactionConfig::enabled()
        };
        assert_eq!(e.current_compaction(), expected);
    }
}

/// Somebody removes the file that messages go to. The broker notices it soon after the next message, or within a day if none comes, and
/// refuses the next messages. They would be gone after a restart. Other streams go on, unless they share the log.
#[test]
fn a_stream_whose_file_is_gone_takes_no_messages() {
    let runs = [false, true].into_iter().flat_map(|is_quiet| {
        let kinds = kinds::<Fs>().into_iter();
        kinds.map(move |kind| (kind, is_quiet))
    });
    for (kind, is_quiet) in runs {
        let name = kind.name;
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let mut e = start(Fs::new(), &config);
        (kind.declare)(&mut e).unwrap();
        e.declare_stream("another").unwrap();
        kind.publish(&mut e, 0).unwrap();
        wait(&mut e, 10_000);
        kind.reads(&mut e, "g", 0..1);
        let log = kind.log(&e);
        let file = segment_file_name(log.active_segment_id());
        log.filesystem().remove(&file).unwrap();
        wait(&mut e, 20_000);
        assert_eq!(e.unavailable_streams(), 0, "nothing is lost yet: {name}");
        if is_quiet {
            wait(&mut e, 24 * 60 * 60 * 1000);
        } else {
            kind.publish(&mut e, 1).unwrap();
            wait(&mut e, 10_000);
        }
        // The metric says it at once. A stream in the shared log counts as soon as it has refused a message.
        let has_own_log = !kind.stream.is_empty() && e.shared_wal.is_none();
        assert_eq!(e.unavailable_streams(), usize::from(has_own_log), "{name}");

        let error = kind.publish(&mut e, 2).unwrap_err();
        let is_refused = match error {
            EngineError::StreamUnavailable { reason, .. } => reason.contains(&file),
            error => {
                !has_own_log && matches!(error, EngineError::Storage(StorageError::WriterFrozen))
            }
        };
        assert!(is_refused, "{name}");
        assert_eq!(e.is_healthy(), has_own_log, "{name}");
        assert_eq!(
            e.unavailable_streams() == 0,
            kind.stream.is_empty(),
            "{name}"
        );
        let another = e.produce_in_stream("another", &append_at(b"message"));
        assert_eq!(another.is_ok(), e.shared_wal.is_none(), "{name}");
        // The group has read from the file before, so it still gets what is in there.
        kind.reads(&mut e, "g", if is_quiet { 1..1 } else { 1..2 });
    }
}

/// The same for transactions and dead letters.
#[test]
fn transactions_and_dead_letters_whose_files_are_gone_stop() {
    let fs = Fs::new();
    // The first message is a dead letter as soon as somebody asks for it again.
    let mut e = start(fs.clone(), &config(25, 1));
    let prepare = |e: &mut TestEngine<Fs>, id: &[u8]| {
        e.txn_prepare(id, "", &append_at(b"half"), b"").map(drop)
    };
    prepare(&mut e, b"first").unwrap();
    e.produce(&append_at(b"message")).unwrap();
    e.commit_batch().unwrap();
    assert!(matches!(e.poll(0).unwrap(), Poll::Message(_)));
    assert!(matches!(e.poll(1_000).unwrap(), Poll::Parked { .. }));
    for dir in ["txn", DLQ_SUBDIR] {
        let dir = fs.subdir(dir).unwrap();
        dir.remove(&segment_file_name(0)).unwrap();
    }
    wait(&mut e, 10_000);

    assert_eq!(e.unavailable_streams(), 1);
    let refused = prepare(&mut e, b"second").unwrap_err().to_string();
    assert!(refused.contains("was removed or renamed"), "{refused}");
    let sink = e.dead_letters.get(&LogId::root(), DLQ_SUBDIR).unwrap();
    assert!(!sink.log().is_writable());
    assert!(e.is_healthy(), "messages can still be published");
    e.produce(&append_at(b"message")).unwrap();
}
