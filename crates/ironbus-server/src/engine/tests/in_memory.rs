// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for a broker that stores everything in memory: all streams share it.

use super::idle::wait;
use super::*;
use ironbus_storage::fs::EphemeralFs;
use ironbus_storage::sim::{seeds, SplitMix64};
use std::collections::BTreeSet;

type Fs = EphemeralFs;

/// How much there is for messages.
const MEMORY: u64 = 4 << 20;
/// How much more there is for the rest.
const KEPT: u64 = 100_000;

fn config_of(storage_mode: StorageMode) -> EngineConfig {
    EngineConfig {
        storage_mode,
        max_retained_bytes: MEMORY,
        log: LogConfig {
            max_total_bytes: MEMORY,
            min_free_bytes: Some(KEPT),
            ..LogConfig::default()
        },
        ..config(10, 5)
    }
}

fn start(config: &EngineConfig) -> TestEngine<Fs> {
    let fs = Fs::with_size(MEMORY + KEPT);
    Engine::open(fs, Arc::new(ManualClock::new()), config.clone()).unwrap()
}

/// A stream, or one of its partitions. `"levels"` has priority levels.
type Place = (&'static str, Option<u32>);

/// Reads and confirms the next message there.
fn read(e: &mut TestEngine<Fs>, (stream, partition): Place, group: &str) -> Option<Vec<u8>> {
    let now = e.now_monotonic();
    let poll = match (stream, partition) {
        ("", _) => e.poll_in(group, now),
        ("levels", _) => e.poll_priority(stream, group, now),
        (_, Some(partition)) => e.poll_partition(stream, partition, group, now),
        (_, None) => e.poll_in_stream(stream, group, now),
    };
    let message = match poll.unwrap() {
        Poll::Message(message) => message,
        Poll::Idle => return None,
        other => panic!("{stream}: {other:?}"),
    };
    let acked = match (stream, partition) {
        ("", _) => e.ack_in(group, &message.token),
        ("levels", _) => e.ack_priority(stream, group, &message.token),
        (_, Some(partition)) => e.ack_partition(stream, partition, group, &message.token),
        (_, None) => e.ack_in_stream(stream, group, &message.token),
    };
    assert_eq!(acked, AckResult::Acked, "{stream}");
    Some(message.record.payload.to_vec())
}

/// A payload that says which one it is.
fn payload(number: usize, len: usize) -> Vec<u8> {
    let mut payload = vec![0; len.max(4)];
    payload[..4].copy_from_slice(&u32::try_from(number).unwrap().to_le_bytes());
    payload
}

fn number_of(payload: &[u8]) -> usize {
    u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize
}

fn publish(e: &mut TestEngine<Fs>, stream: &str, number: usize, len: usize) -> bool {
    let key = number.to_le_bytes();
    match try_publish_to(e, stream, &key, &payload(number, len)) {
        Ok(_) => true,
        Err(error) => {
            assert!(error.is_at_capacity(), "{error}");
            assert!(error.to_string().contains("of 4194304 bytes"), "{error}");
            false
        }
    }
}

fn let_time_pass(e: &TestEngine<Fs>) {
    e.log.clock_clone().advance_millis(25);
}

/// Producers and consumers of many streams, in any order. The messages never take more than the memory, all together, and none
/// is lost. When the consumers have read everything, each stream takes messages again.
#[test]
fn all_streams_share_the_memory() {
    const OWN_LOGS: [Place; 8] = [
        ("", None),
        ("a", None),
        ("b", None),
        ("c", None),
        ("parts", Some(0)),
        ("parts", Some(1)),
        ("parts", Some(2)),
        ("levels", None),
    ];
    for (storage_mode, places) in [
        (StorageMode::PerStreamLogs, &OWN_LOGS[..]),
        (StorageMode::SharedWal, &OWN_LOGS[..4]),
    ] {
        let mut e = start(&config_of(storage_mode));
        if places.len() > 4 {
            e.declare_partitioned_stream("parts", 3).unwrap();
            e.declare_priority_stream("levels", 2).unwrap();
        }
        for stream in ["a", "b", "c"] {
            e.declare_stream(stream).unwrap();
        }
        // Retention keeps only what a group still needs.
        for &place in places {
            assert_eq!(read(&mut e, place, "g"), None);
        }
        let mut random = SplitMix64::new(seeds(5..6).start);
        let mut below = |n: usize| usize::try_from(random.next_u64() % n as u64).unwrap();
        // The numbers of the messages in each stream that nobody has read yet.
        let mut unread: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
        let mut refused = 0;
        for step in 0..12_000 {
            e.log.clock_clone().advance_millis(1);
            let place = places[below(places.len())];
            let messages = unread.entry(place.0).or_default();
            // First, the consumers are slower than the producers, and then faster.
            if below(10) < if step % 4_000 < 2_000 { 9 } else { 2 } {
                if publish(&mut e, place.0, step, below(6_000)) {
                    messages.insert(step);
                } else {
                    refused += 1;
                }
            } else {
                for _ in 0..below(4) {
                    if let Some(payload) = read(&mut e, place, "g") {
                        assert!(messages.remove(&number_of(&payload)), "{step}");
                    }
                }
            }
            let space = e.log.filesystem().disk_space().unwrap();
            assert!(space.free > KEPT - 1_000, "{step}: {space:?}");
        }
        assert!(refused > 100, "{refused}");
        for &place in places {
            while let Some(payload) = read(&mut e, place, "g") {
                let messages = unread.get_mut(place.0).unwrap();
                assert!(messages.remove(&number_of(&payload)));
            }
        }
        assert!(unread.values().all(BTreeSet::is_empty), "{unread:?}");
        let_time_pass(&e);
        for &(stream, _) in places {
            assert!(publish(&mut e, stream, 0, 100_000), "{stream}");
        }
    }
}

/// If the consumers are only a little behind, no message is refused, however many streams there are.
#[test]
fn consumers_that_keep_up_do_not_stop_anybody() {
    const STREAMS: [&str; 12] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"];
    for storage_mode in [StorageMode::PerStreamLogs, StorageMode::SharedWal] {
        let mut e = start(&config_of(storage_mode));
        for round in 0..1_500 {
            e.log.clock_clone().advance_millis(1);
            for stream in STREAMS {
                assert!(publish(&mut e, stream, round, 1_000), "{round} {stream}");
                if let Some(before) = round.checked_sub(1) {
                    let read = read(&mut e, (stream, None), "g").unwrap();
                    assert_eq!(number_of(&read), before, "{stream}");
                }
            }
        }
    }
}

/// Without a setting for it, nothing is ever deleted, and new messages are refused when the memory is full.
#[test]
fn without_retention_everything_stays() {
    let config = EngineConfig {
        max_retained_bytes: 0,
        ..config_of(StorageMode::PerStreamLogs)
    };
    let mut e = start(&config);
    let mut accepted = 0;
    while accepted < 10_000 && publish(&mut e, ["a", "b"][accepted % 2], accepted, 1_000) {
        accepted += 1;
    }
    let bytes = accepted as u64 * (44 + 8 + 1_000);
    assert!((MEMORY * 99 / 100..=MEMORY).contains(&bytes), "{bytes}");
    for number in 0..accepted {
        let place = (["a", "b"][number % 2], None);
        assert_eq!(number_of(&read(&mut e, place, "g").unwrap()), number);
    }
    for stream in ["", "a", "b", "c"] {
        let_time_pass(&e);
        assert!(!publish(&mut e, stream, 0, 1_000), "{stream}");
    }
    assert_eq!(number_of(&read(&mut e, ("a", None), "new").unwrap()), 0);
}

/// With `drop-oldest`, the stream with the most messages loses its oldest ones, and the others keep theirs. A message can
/// be longer than all that any stream has.
#[test]
fn the_stream_with_the_most_messages_makes_room() {
    for storage_mode in [StorageMode::PerStreamLogs, StorageMode::SharedWal] {
        let config = EngineConfig {
            max_retained_bytes: 0,
            disk_full_policy: DiskFullPolicy::DropOldest,
            ..config_of(storage_mode)
        };
        let mut e = start(&config);
        for number in 0..30 {
            assert!(publish(&mut e, "small", number, 1_000));
        }
        for number in 0..3_000 {
            assert!(publish(&mut e, "large", number, 4_000), "{number}");
        }
        if storage_mode == StorageMode::PerStreamLogs {
            for number in 0..30 {
                let read = read(&mut e, ("small", None), "g").unwrap();
                assert_eq!(number_of(&read), number);
            }
            let large = StreamId::named("large").unwrap();
            let kept = e.streams.stored_bytes(&large);
            assert!(kept > MEMORY / 2, "{kept}");
        }

        let mut e = start(&config);
        for number in 0..500 {
            let stream = format!("s{}", number % 50);
            assert!(publish(&mut e, &stream, number, 10_000), "{number}");
        }
        assert!(publish(&mut e, "s0", 500, 2_000_000));
        // This one can never fit, so nothing goes for it.
        let before: u64 = e.stored_logs().iter().map(|log| log.bytes).sum();
        assert!(!publish(&mut e, "s0", 501, 5_000_000));
        let after: u64 = e.stored_logs().iter().map(|log| log.bytes).sum();
        assert_eq!(after, before);
    }
}

/// All files that are not segments of a log, and how long they are.
fn other_files(fs: &Fs) -> BTreeMap<String, u64> {
    let mut found = BTreeMap::new();
    for name in fs.list().unwrap() {
        if !name.starts_with("seg-") {
            let len = fs.open(&name).unwrap().len().unwrap();
            found.insert(name, len);
        }
    }
    for dir in fs.list_subdirs().unwrap() {
        found.extend(other_files(&fs.subdir(&dir).unwrap()));
    }
    found
}

/// Nobody can read the positions of the groups after the broker, or dead letters, so they do not take any memory. The same goes
/// for everything else that only a restart needs. The groups go on all the same, whatever happens to them.
#[test]
fn what_only_the_next_broker_could_read_is_not_stored() {
    for kind in kinds::<Fs>() {
        let name = kind.name;
        let config = EngineConfig {
            group_idle_evict_ms: 1,
            checkpoint_interval: 1,
            delivery: DeliveryConfig::new(1, false, vec![]).unwrap(),
            ..config_of(kind.storage_mode)
        };
        let mut e = start(&config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..20 {
            kind.publish(&mut e, number).unwrap();
        }
        let group = kind.group("g");
        for number in 0..5 {
            assert_eq!(kind.read(&mut e, "g"), Some(number), "{name}");
        }
        // Nobody confirms the next one in time.
        let first = (kind.poll)(&mut e, "g", 0).unwrap();
        assert!(matches!(first, Poll::Message(_)), "{name}");
        let dead = (kind.poll)(&mut e, "g", 1_000).unwrap();
        assert!(matches!(dead, Poll::Parked { .. }), "{name}: {dead:?}");
        assert_eq!(e.counters().dead_lettered, 1, "{name}");
        e.save_group(&group).unwrap();
        e.save_group_if_due(&group).unwrap();
        kind.reads(&mut e, "g", 6..20);
        let_time_pass(&e);
        e.do_what_is_due();
        e.evict_group_if_idle("g");

        e.bind_subject("other", "a.>").unwrap();
        e.unbind_subject("other", "a.>").unwrap();
        let payload = 20_u32.to_le_bytes();
        let message = part_keyed(b"key", &payload);
        e.txn_prepare(b"t", kind.stream, &message, b"g").unwrap();
        for _ in 0..2 {
            assert_eq!(e.txn_commit(b"t").unwrap(), Offset::new(20), "{name}");
        }
        kind.reads(&mut e, "g", 20..21);
        for number in 0..600 {
            assert!(publish(&mut e, "other", number, 10_000), "{name}");
        }
        e.checkpoint_all_groups().unwrap();

        let files = other_files(e.log.filesystem());
        let bytes: u64 = files.values().sum();
        assert!(bytes < 1_000, "{name}: {files:?}");
        for of_group in [group_checkpoint_name("g"), group_attempts_name("g")] {
            assert!(!files.contains_key(&of_group), "{name}: {files:?}");
        }
    }
}

/// A group can give up a message that it cannot deal with, although the memory is full.
#[test]
fn a_full_memory_does_not_hold_up_a_group() {
    for kind in kinds::<Fs>() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            log: config_of(kind.storage_mode).log,
            ..config(10, 1)
        };
        let mut e = start(&config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..2 {
            kind.publish(&mut e, number).unwrap();
        }
        let filled = (0..10_000).take_while(|n| publish(&mut e, "a", *n, 5_000));
        assert!(filled.count() > 500, "{}", kind.name);
        let mut poll = |now| (kind.poll)(&mut e, "g", now).unwrap();
        assert!(matches!(poll(0), Poll::Message(_)), "{}", kind.name);
        // Its time is over, and there is no other try.
        assert!(matches!(poll(31), Poll::Parked { .. }), "{}", kind.name);
        assert!(matches!(poll(31), Poll::Message(_)), "{}", kind.name);
        assert_eq!(e.counters().dead_lettered, 1, "{}", kind.name);
    }
}

/// Groups expire as on a disk, although they have no files.
#[test]
fn groups_expire() {
    const EXPIRY_MS: u64 = 600_000;
    for (kind, group) in kinds_and_groups::<Fs>() {
        let mut e = start(&config_of(kind.storage_mode));
        e.set_group_expiry(EXPIRY_MS);
        (kind.declare)(&mut e).unwrap();
        for number in 0..3 {
            kind.publish(&mut e, number).unwrap();
        }
        assert_eq!(kind.read(&mut e, group), Some(0), "{}", kind.name);
        wait(&mut e, EXPIRY_MS / 2);
        assert_eq!(kind.read(&mut e, group), Some(1), "{}", kind.name);
        wait(&mut e, EXPIRY_MS + 10_000);
        assert_eq!(kind.read(&mut e, group), Some(0), "{}", kind.name);
    }
}

/// A stream that is closed because too many are open keeps its groups, and only messages that somebody still needs.
#[test]
fn a_closed_stream_keeps_only_what_is_needed() {
    let config = EngineConfig {
        max_open_streams: 1,
        ..config_of(StorageMode::PerStreamLogs)
    };
    let mut e = start(&config);
    let id = StreamId::named("a").unwrap();
    for number in 0..100 {
        assert!(publish(&mut e, "a", number, 1_000));
    }
    for number in 0..50 {
        assert_eq!(number_of(&read(&mut e, ("a", None), "g").unwrap()), number);
    }
    assert!(publish(&mut e, "b", 0, 1_000));
    assert!(!e.streams.is_open(&id));
    assert!(e.streams.stored_bytes(&id) > 50_000);
    for number in 50..100 {
        assert_eq!(number_of(&read(&mut e, ("a", None), "g").unwrap()), number);
    }
    assert!(publish(&mut e, "b", 1, 1_000));
    assert!(!e.streams.is_open(&id));
    assert_eq!(e.streams.stored_bytes(&id), 0);
    assert!(publish(&mut e, "a", 100, 1_000));
    assert_eq!(number_of(&read(&mut e, ("a", None), "g").unwrap()), 100);
}

const HALF_BYTES: usize = 50_000;

/// Prepares a transaction with a message for the stream "a".
fn prepare(e: &mut TestEngine<Fs>, id: usize) -> bool {
    let half: &'static [u8] = Box::leak(payload(id, HALF_BYTES).into_boxed_slice());
    match e.txn_prepare(&id.to_le_bytes(), "a", &append_at(half), b"g") {
        Ok(()) => true,
        Err(error) => {
            assert!(error.is_at_capacity(), "{error}");
            assert!(error.to_string().contains("of 4194304 bytes"), "{error}");
            false
        }
    }
}

/// Open transactions count for the memory, and none begins if there is none for its message. They can always be rolled back,
/// and those that have ended do not take anything.
#[test]
fn transactions_share_the_memory() {
    let mut e = start(&config_of(StorageMode::PerStreamLogs));
    e.declare_stream("a").unwrap();
    assert_eq!(read(&mut e, ("a", None), "g"), None);
    assert!(prepare(&mut e, 0));
    let mut number = 0;
    while number < 10_000 && publish(&mut e, "a", number, 1_000) {
        number += 1;
    }
    assert!(!prepare(&mut e, 1));
    // Its memory is free for another one now.
    e.txn_rollback(&0_usize.to_le_bytes()).unwrap();
    assert!(prepare(&mut e, 1));
    assert!(!prepare(&mut e, 2));
    e.txn_rollback(&1_usize.to_le_bytes()).unwrap();
    while read(&mut e, ("a", None), "g").is_some() {}
    for id in 2..300 {
        let_time_pass(&e);
        assert!(prepare(&mut e, id), "{id}");
        e.txn_commit(&id.to_le_bytes()).unwrap();
        let read = read(&mut e, ("a", None), "g").unwrap();
        assert_eq!((number_of(&read), read.len()), (id, HALF_BYTES));
    }

    let open = (300..1_000)
        .take_while(|id| {
            let_time_pass(&e);
            prepare(&mut e, *id)
        })
        .count();
    let bytes = (open * HALF_BYTES) as u64;
    assert!((MEMORY * 9 / 10..MEMORY).contains(&bytes), "{open}");
    let accepted = (0..1_000).take_while(|n| publish(&mut e, "b", *n, 1_000));
    let bytes = bytes + accepted.count() as u64 * 1_000;
    assert!((MEMORY * 9 / 10..MEMORY).contains(&bytes), "{bytes}");
    // Each of them has the memory for its message already.
    for id in 300..300 + open {
        let_time_pass(&e);
        e.txn_commit(&id.to_le_bytes()).unwrap();
        assert_eq!(number_of(&read(&mut e, ("a", None), "g").unwrap()), id);
    }
}

/// With `drop-oldest`, messages also make room for transactions. But for one that would not fit even so, none is deleted.
#[test]
fn messages_make_room_for_transactions() {
    let config = EngineConfig {
        max_retained_bytes: 0,
        disk_full_policy: DiskFullPolicy::DropOldest,
        ..config_of(StorageMode::PerStreamLogs)
    };
    let mut e = start(&config);
    for number in 0..5_000 {
        assert!(publish(&mut e, "b", number, 1_000));
    }
    let id = StreamId::named("b").unwrap();
    let all = e.streams.stored_bytes(&id);
    let half = usize::try_from(MEMORY / 2).unwrap() / HALF_BYTES;
    for id in 0..half {
        assert!(prepare(&mut e, id), "{id}");
    }
    let rest = e.streams.stored_bytes(&id);
    assert!(rest < all && rest > MEMORY / 5, "{rest}");
    let message = payload(0, 3_000_000);
    let refused = e.txn_prepare(b"t", "a", &append_at(Box::leak(message.into())), b"g");
    assert!(refused.unwrap_err().is_at_capacity());
    assert_eq!(e.streams.stored_bytes(&id), rest);
    for id in 0..half {
        e.txn_commit(&id.to_le_bytes()).unwrap();
    }
}
