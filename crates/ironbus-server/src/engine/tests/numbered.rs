// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for messages with numbers and for the messages of transactions. None of them is stored twice.

use super::*;
use ironbus_core::txn::{TxnConfig, TxnError, TxnOutcome};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::sim::{seeds, SplitMix64};

type Fs = InMemoryFs;

/// What a crash does. `None`: only the broker ends. Otherwise the power fails, and these of the directory changes that were
/// not synced are on the disk all the same.
const CRASHES: [Option<u64>; 3] = [None, Some(0), Some(u64::MAX)];

fn crash(disk: &Fs, kind: Option<u64>) {
    if let Some(written) = kind {
        disk.simulate_power_loss_with(written);
    }
}

fn start<F: Filesystem + Clone>(fs: &F, config: &EngineConfig) -> TestEngine<F> {
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config.clone()).unwrap()
}

/// Streams that store no message twice: the default stream, and a named one with a log of its own.
const STREAMS: [&str; 2] = ["", "s"];

/// This number of a producer.
fn identity(producer_id: &[u8], seq: u64) -> DedupRequest<'_> {
    DedupRequest {
        producer_id,
        epoch: 0,
        msg_id: b"",
        seq: Some(seq),
        after: None,
    }
}

/// Appends a message to the default stream as this number of a producer.
fn append<F: Filesystem>(
    e: &mut TestEngine<F>,
    producer_id: &[u8],
    seq: u64,
    message: &Append<'_>,
) -> AppendOutcome {
    let identity = identity(producer_id, seq);
    e.append_no_sync_dedup(message, Some(identity)).unwrap()
}

/// Publishes a message to a stream as this number of a producer.
fn publish<F: Filesystem + Clone>(
    e: &mut TestEngine<F>,
    stream: &str,
    producer_id: &[u8],
    seq: u64,
    message: &Append<'_>,
) -> Result<AppendOutcome, EngineError> {
    publish_after(e, stream, (producer_id, seq, None), message)
}

/// The id of a producer, the number of its message, and that of the one before, if it says so.
type Number<'a> = (&'a [u8], u64, Option<u64>);

fn publish_after<F: Filesystem + Clone>(
    e: &mut TestEngine<F>,
    stream: &str,
    (producer_id, seq, after): Number<'_>,
    message: &Append<'_>,
) -> Result<AppendOutcome, EngineError> {
    let to = Destination {
        stream,
        ..Destination::default()
    };
    let identity = DedupRequest {
        after,
        ..identity(producer_id, seq)
    };
    e.publish(&to, message, Some(identity))
}

fn log<'a, F: Filesystem>(e: &'a TestEngine<F>, stream: &str) -> &'a Log<F, Arc<ManualClock>> {
    match StreamId::named(stream) {
        Ok(id) => e.streams.get(&id).unwrap(),
        Err(_) => &e.log,
    }
}

/// The messages that are in a log, and where others were lost.
pub(super) fn read_all<F: Filesystem>(
    log: &Log<F, Arc<ManualClock>>,
) -> (Vec<OwnedRecord>, Vec<Offset>) {
    let (mut messages, mut gaps) = (Vec::new(), Vec::new());
    let mut next = log.earliest_offset();
    while next < log.flushed_offset() {
        let records = match log.read_range(next, usize::MAX, None) {
            Err(StorageError::Damaged(range)) => {
                gaps.push(next);
                next = Offset::new(range.to.max(next.get() + 1));
                continue;
            }
            records => records.unwrap(),
        };
        let Some(last) = records.last() else {
            break;
        };
        next = Offset::new(last.offset.get() + 1);
        messages.extend(records);
    }
    (messages, gaps)
}

/// The payloads of the messages that are in a stream.
fn stored<F: Filesystem>(e: &TestEngine<F>, stream: &str) -> Vec<Vec<u8>> {
    let records = read_all(log(e, stream)).0;
    records.iter().map(|r| r.payload.to_vec()).collect()
}

fn prepare<F: Filesystem + Clone>(e: &mut TestEngine<F>, id: &[u8], stream: &str, payload: &[u8]) {
    e.txn_prepare(id, stream, &append_at(payload), b"").unwrap();
}

/// A commit makes several changes on the disk, and the broker can end after each of them.
#[test]
fn a_commit_that_a_crash_interrupts_stores_no_second_message() {
    let config = config(10, 5);
    for stream in STREAMS {
        let (mut was_stored, mut was_not) = (0, 0);
        for (kind, is_first) in CRASHES
            .iter()
            .flat_map(|kind| [(*kind, true), (*kind, false)])
        {
            let is_done = (0..100).any(|changes| {
                let disk = Fs::new();
                let (fs, control) = FaultFs::new(disk.clone());
                let mut e = start(&fs, &config);
                // The first message with a mark makes the broker create files for its producers.
                if !is_first {
                    prepare(&mut e, b"other", stream, b"other");
                    e.txn_commit(b"other").unwrap();
                }
                e.produce_in_stream(stream, &append_at(b"before")).unwrap();
                prepare(&mut e, b"id", stream, b"once");
                control.stop_after(control.change_count() + changes);
                let confirmed = e.txn_commit(b"id").ok();
                drop(e);
                crash(&disk, kind);

                let mut e = start(&disk, &config);
                let what = format!("{stream:?}, {kind:?}, {changes} changes");
                let mut expected = vec![b"before".to_vec(), b"once".to_vec()];
                if !is_first {
                    expected.insert(0, b"other".to_vec());
                }
                let is_stored = stored(&e, stream).len() == expected.len();
                if is_stored {
                    was_stored += u32::from(confirmed.is_none());
                } else {
                    was_not += 1;
                    assert_eq!(confirmed, None, "{what}");
                }
                // The start has finished the commit, if there was something to finish.
                assert_eq!(e.open_transactions(), usize::from(!is_stored), "{what}");
                let offset = e.txn_commit(b"id").unwrap();
                // It is the last one. A part of it can be there from before the crash, and then that has an offset, too.
                let next = log(&e, stream).next_offset();
                assert_eq!(offset.checked_next(), Some(next), "{what}");
                assert_eq!(stored(&e, stream), expected, "{what}");
                drop(e);

                disk.simulate_power_loss();
                let mut e = start(&disk, &config);
                assert_eq!(e.open_transactions(), 0, "{what}");
                assert_eq!(e.txn_commit(b"id").unwrap(), offset, "{what}");
                assert_eq!(stored(&e, stream), expected, "{what}");
                confirmed.is_some()
            });
            assert!(is_done);
        }
        assert!(was_stored >= 3, "{stream:?}: {was_stored}");
        assert!(was_not >= 6, "{stream:?}: {was_not}");
    }
}

/// If there is only space for the message itself, the commit fails, but the message has its place. The next commit writes
/// down that the transaction is committed, so that it stays so.
#[test]
fn the_next_commit_finishes_one_that_failed() {
    for kind in kinds() {
        let mut was_stored = 0;
        for free in (0..2_000).step_by(20) {
            let config = EngineConfig {
                storage_mode: kind.storage_mode,
                ..config(10, 5)
            };
            let (disk, open) = limited_disk(Fs::new(), config);
            disk.set_reservation(Nothing);
            let mut e = open();
            (kind.declare)(&mut e).unwrap();
            let message = part_keyed(b"key", b"once");
            e.txn_prepare(b"id", kind.stream, &message, b"").unwrap();
            let what = format!("{}, {free} bytes", kind.name);
            let count = |e: &_| kind.log(e).flushed_offset().get();

            disk.set_free(free);
            if let Err(error) = e.txn_commit(b"id") {
                assert!(error.is_at_capacity(), "{what}: {error}");
                was_stored += count(&e);
            }
            disk.set_free(PLENTY);
            for _ in 0..2 {
                assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO, "{what}");
                assert_eq!(count(&e), 1, "{what}");
            }
            drop(e);

            let mut e = open();
            assert_eq!(e.open_transactions(), 0, "{what}");
            assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO, "{what}");
            assert_eq!(count(&e), 1, "{what}");
        }
        assert!(was_stored > 0, "{}", kind.name);
    }
}

/// If nobody commits a transaction again after a crash, it does not stay open, and it cannot be rolled back, because consumers
/// can have its message already.
#[test]
fn a_start_finishes_the_commits_that_a_crash_has_interrupted() {
    let config = config(10, 5);
    for stream in STREAMS {
        let committed = EngineError::Txn(TxnError::AlreadyResolved {
            outcome: TxnOutcome::Committed(Offset::new(1)),
        });
        let mut was_interrupted = false;
        for free in (0..2_000).step_by(20) {
            let (disk, open) = limited_disk(Fs::new(), config.clone());
            disk.set_reservation(Nothing);
            let mut e = open();
            for id in [&b"first"[..], b"id", b"open"] {
                prepare(&mut e, id, stream, id);
            }
            e.txn_commit(b"first").unwrap();
            disk.set_free(free);
            if e.txn_commit(b"id").is_ok() {
                break;
            }
            drop(e);

            // There can be too little space at the start as well. Then the next one does it.
            for free in [free, PLENTY, PLENTY] {
                disk.set_free(free);
                let mut e = open();
                let messages = stored(&e, stream);
                if messages.len() == 1 {
                    // The commit had not come far enough.
                    assert_eq!(e.open_transactions(), 2);
                    continue;
                }
                was_interrupted = true;
                assert_eq!(messages, [&b"first"[..], b"id"]);
                assert_eq!(e.open_transactions(), 1, "{stream:?}: {free}");
                assert_eq!(
                    e.txn_rollback(b"id").unwrap_err().to_string(),
                    committed.to_string()
                );
                if free == PLENTY {
                    // The start has written it down, next to the 3 messages and the first commit.
                    let entries = e.txn.as_ref().unwrap().log().flushed_offset();
                    assert_eq!(entries, Offset::new(5));
                    assert_eq!(e.txn_commit(b"id").unwrap(), Offset::new(1));
                    assert_eq!(stored(&e, stream), messages);
                }
            }
            // Nothing has happened to the others.
            let mut e = open();
            e.txn_rollback(b"open").unwrap();
            assert!(e.txn_rollback(b"first").is_err());
        }
        assert!(was_interrupted, "{stream:?}");
    }
}

/// While the broker cannot say whether the message is stored, it does not say that the transaction is rolled back.
#[test]
fn a_rollback_needs_to_know_whether_the_message_is_stored() {
    let config = config(10, 5);
    for stream in STREAMS {
        for is_stored in [false, true] {
            let disk = Fs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            let mut e = start(&fs, &config);
            let transactions = [(&b"first"[..], stream), (b"id", stream), (b"other", "o")];
            for (id, stream) in transactions {
                prepare(&mut e, id, stream, id);
            }
            e.txn_commit(b"first").unwrap();
            control.set_fail_sync(true);
            assert!(e.txn_commit(b"id").is_err());
            control.set_fail_sync(false);
            assert_eq!(log(&e, stream).next_offset(), Offset::new(2));
            for _ in 0..2 {
                let refused = e.txn_rollback(b"id").unwrap_err();
                assert!(has_stopped(stream, &refused), "{stream:?}: {refused}");
            }
            e.txn_rollback(b"other").unwrap();
            drop(e);

            // The next start can say it.
            if !is_stored {
                disk.simulate_power_loss();
            }
            let mut e = start(&disk, &config);
            assert_eq!(stored(&e, stream).len(), 1 + usize::from(is_stored));
            assert_eq!(e.open_transactions(), usize::from(!is_stored));
            assert_eq!(e.txn_rollback(b"id").is_ok(), !is_stored);
        }
    }
}

/// The message can also be in a stream that is damaged now.
#[test]
fn a_transaction_of_a_damaged_stream_stays_open() {
    let disk = Fs::new();
    let mut e = start(&disk, &config(10, 5));
    e.produce_in_stream("s", &append_at(b"before")).unwrap();
    prepare(&mut e, b"id", "s", b"message");
    let id = StreamId::named("s").unwrap();
    let dir = e.named_stream_dir(&id).unwrap().unwrap();
    drop(e);
    let segment = dir.open(&segment_file_name(0)).unwrap();
    segment.write_all_at(&[b'?'; 80], 0).unwrap();

    let mut e = start(&disk, &config(10, 5));
    for _ in 0..2 {
        let is_unavailable = |e| matches!(e, EngineError::StreamUnavailable { .. });
        assert!(e.txn_rollback(b"id").is_err_and(is_unavailable));
        assert!(e.txn_commit(b"id").is_err_and(is_unavailable));
        assert_eq!(e.open_transactions(), 1);
    }
}

/// The next commit also finishes one that failed if the stream was closed in between, because too many were open.
#[test]
fn a_closed_stream_still_has_the_message_of_a_transaction() {
    let config = EngineConfig {
        max_open_streams: 1,
        ..config(10, 5)
    };
    let id = StreamId::named("s").unwrap();
    let mut was_stored = 0;
    for free in (0..2_000).step_by(20) {
        let (disk, open) = limited_disk(Fs::new(), config.clone());
        disk.set_reservation(Nothing);
        let mut e = open();
        prepare(&mut e, b"id", "s", b"once");
        disk.set_free(free);
        let is_confirmed = e.txn_commit(b"id").is_ok();
        was_stored += u32::from(!is_confirmed && e.stream_head("s") > Offset::ZERO);

        disk.set_free(PLENTY);
        e.produce_in_stream("another", &append_at(b"message"))
            .unwrap();
        assert!(!e.streams.is_open(&id));
        assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO, "{free}");
        e.ensure_named_stream_open(&id).unwrap();
        assert_eq!(stored(&e, "s"), [b"once"], "{free}");
    }
    assert!(was_stored > 0);
}

/// Whoever has not got the answer asks again, maybe much later.
#[test]
fn a_repeated_commit_says_where_the_message_is() {
    for kind in kinds() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..3 {
            kind.publish(&mut e, number).unwrap();
        }
        let message = part_keyed(b"key", b"once");
        e.txn_prepare(b"id", kind.stream, &message, b"").unwrap();
        assert_eq!(
            e.txn_commit(b"id").unwrap(),
            Offset::new(3),
            "{}",
            kind.name
        );
        // It takes the place of no producer from which more can come.
        assert_eq!(e.recent.counts(), [0, 0], "{}", kind.name);
        for number in 4..6 {
            kind.publish(&mut e, number).unwrap();
        }
        assert_eq!(
            e.txn_commit(b"id").unwrap(),
            Offset::new(3),
            "{}",
            kind.name
        );
        drop(e);
        let mut e = start(&disk, &config);
        assert_eq!(
            e.txn_commit(b"id").unwrap(),
            Offset::new(3),
            "{}",
            kind.name
        );
        assert_eq!(kind.log(&e).flushed_offset().get(), 6, "{}", kind.name);
    }
}

/// The broker does not remember for ever which transactions are over. Then the id is free again, but the message of the
/// first transaction can still be there.
#[test]
fn an_id_can_be_used_for_another_transaction() {
    let config = config(10, 5);
    for is_clean in [false, true] {
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        e.set_txn_config(TxnConfig {
            max_results: 1,
            ..TxnConfig::default()
        });
        for (id, payload) in [("id", "first"), ("other", "other")] {
            prepare(&mut e, id.as_bytes(), "", payload.as_bytes());
            e.txn_commit(id.as_bytes()).unwrap();
        }
        prepare(&mut e, b"id", "", b"second");
        if is_clean {
            e.checkpoint_all_groups().unwrap();
        }
        drop(e);

        let mut e = start(&disk, &config);
        assert_eq!(e.txn_commit(b"id").unwrap(), Offset::new(2), "{is_clean}");
        let expected = [&b"first"[..], b"other", b"second"];
        assert_eq!(stored(&e, ""), expected, "{is_clean}");
    }
}

/// The broker can only remember some producers in all streams together. If somebody comes with many new ones, only the
/// streams that get them forget others.
#[test]
fn a_flood_of_producers_does_not_concern_other_streams() {
    const QUIET: [&str; 2] = ["", "quiet"];
    const FLOODED: [&str; 5] = ["a", "b", "c", "x", "y"];
    let mut config = config(10, 5);
    config.dedup.max_producers = 8;
    for max_open_streams in [0, 5] {
        config.max_open_streams = max_open_streams;
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        let send = |e: &mut _, stream, id: u64| {
            publish(e, stream, &id.to_le_bytes(), 0, &append_at(b"message")).unwrap()
        };
        let check_limit = |e: &mut TestEngine<Fs>| {
            let open = e.streams.logs_mut().map(|(_, log)| &*log);
            let counts: Vec<_> = open.map(|log| log.producers().unwrap().count()).collect();
            let count = e.log.producers().unwrap().count() + counts.iter().sum::<usize>();
            assert!(count <= 4 * 8, "{count}: {counts:?}");
            // The limit is not much lower than it says.
            count
        };
        for (stream, id) in QUIET.iter().flat_map(|s| (0..3).map(move |id| (s, id))) {
            send(&mut e, stream, id);
        }
        let mut most = 0;
        for (id, stream) in (0..50).flat_map(|id| FLOODED.map(|stream| (id, stream))) {
            assert_eq!(
                send(&mut e, stream, id),
                AppendOutcome::Appended(Offset::new(id))
            );
            most = most.max(check_limit(&mut e));
        }
        assert!(most >= 3 * 8, "{max_open_streams}: {most}");

        for end in ["none", "crash", "stop"] {
            if end == "stop" {
                e.checkpoint_all_groups().unwrap();
            }
            if end != "none" {
                drop(e);
                e = start(&disk, &config);
                check_limit(&mut e);
            }
            let quiet = QUIET.iter().flat_map(|s| (0..3).map(move |id| (*s, id)));
            for (stream, id) in quiet.chain(FLOODED.map(|stream| (stream, 49))) {
                let again = send(&mut e, stream, id);
                let expected = AppendOutcome::Duplicate(Offset::new(id));
                assert_eq!(again, expected, "{max_open_streams}, {end}: {stream:?}");
                check_limit(&mut e);
            }
        }
        for (id, stream) in (50..60).flat_map(|id| FLOODED.map(|stream| (id, stream))) {
            assert_eq!(
                send(&mut e, stream, id),
                AppendOutcome::Appended(Offset::new(id))
            );
            check_limit(&mut e);
        }
    }
}

/// A stream brings its producers along when it is opened again. Then others have to go.
#[test]
fn the_producers_of_an_opened_stream_count() {
    let mut config = config(10, 5);
    config.dedup.max_producers = 8;
    config.max_open_streams = 1;
    let disk = Fs::new();
    let streams: Vec<String> = (0..8).map(|stream| format!("s{stream}")).collect();
    let publish_all = |e: &mut TestEngine<Fs>, ids: std::ops::Range<u64>| {
        for (stream, id) in streams
            .iter()
            .flat_map(|s| ids.clone().map(move |id| (s, id)))
        {
            publish(e, stream, &id.to_le_bytes(), 0, &append_at(b"message")).unwrap();
            let open = e.streams.logs_mut().map(|(_, log)| &*log);
            let count: usize = open.map(|log| log.producers().unwrap().count()).sum();
            assert!(count <= 4 * 8, "{count}");
        }
    };
    publish_all(&mut start(&disk, &config), 0..8);
    config.max_open_streams = 5;
    let mut e = start(&disk, &config);
    // The last producer of a stream is always known, so nothing is added here but what the streams bring along.
    publish_all(&mut e, 7..8);
    for stream in &streams {
        assert_eq!(e.stream_head(stream), Offset::new(8), "{stream}");
    }
}

/// Each stream can remember one producer, however many streams there are.
#[test]
fn every_stream_remembers_its_last_producer() {
    let mut config = config(10, 5);
    config.dedup.max_producers = 0;
    let disk = Fs::new();
    let mut e = start(&disk, &config);
    let streams: Vec<String> = (0..9).map(|stream| format!("s{stream}")).collect();
    for id in [b"p", b"q"] {
        for (stream, expected) in streams.iter().flat_map(|s| [(s, false), (s, true)]) {
            let outcome = publish(&mut e, stream, id, 0, &append_at(b"message")).unwrap();
            assert_eq!(matches!(outcome, AppendOutcome::Duplicate(_)), expected);
        }
        drop(e);
        e = start(&disk, &config);
        for stream in &streams {
            let outcome = publish(&mut e, stream, id, 0, &append_at(b"message")).unwrap();
            assert!(matches!(outcome, AppendOutcome::Duplicate(_)), "{stream}");
        }
    }
}

/// The broker can only remember some producers of each stream. Transactions that are over do not count.
#[test]
fn transactions_push_out_no_producer() {
    let mut config = config(10, 5);
    config.dedup.max_producers = 50;
    for stream in STREAMS {
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        let first = publish(&mut e, stream, b"p", 0, &append_at(b"first")).unwrap();
        assert_eq!(first, AppendOutcome::Appended(Offset::ZERO));
        for id in 0..100_u64 {
            let id = id.to_le_bytes();
            prepare(&mut e, &id, stream, b"");
            // Some of them are rolled back.
            if id[0] % 8 == 0 {
                e.txn_rollback(&id).unwrap();
            } else {
                e.txn_commit(&id).unwrap();
            }
            assert_eq!(log(&e, stream).producers().unwrap().count(), 1);
        }
        // The same counts when the stream is opened again, and after a start.
        if let Ok(id) = StreamId::named(stream) {
            e.evict_named_stream(&id).unwrap();
            e.ensure_named_stream_open(&id).unwrap();
        }
        for is_clean in [false, true] {
            assert_eq!(log(&e, stream).producers().unwrap().count(), 1);
            let again = publish(&mut e, stream, b"p", 0, &append_at(b"first")).unwrap();
            assert_eq!(again, AppendOutcome::Duplicate(Offset::ZERO));
            if is_clean {
                e.checkpoint_all_groups().unwrap();
            }
            drop(e);
            e = start(&disk, &config);
        }
        assert_eq!(log(&e, stream).producers().unwrap().count(), 1);
        let end = log(&e, stream).flushed_offset();
        let second = publish(&mut e, stream, b"p", 1, &append_at(b"second")).unwrap();
        assert_eq!(second, AppendOutcome::Appended(end));
    }
}

/// If the disk is full, a producer can send the message again later, and those after it have to wait. Each is stored once. That
/// is also so if the producer leaves numbers out.
#[test]
fn a_refused_message_can_come_again() {
    for (stream, reservation, step) in [
        ("", Kept, 1),
        ("", Nothing, 3),
        ("s", Kept, 3),
        ("s", Nothing, 1),
    ] {
        let mut refused = [0; 3];
        for free in (0..4_000).step_by(20) {
            let what = format!("{stream:?}, {reservation:?}, {free} bytes");
            let (disk, open) = limited_disk(Fs::new(), config(10, 5));
            disk.set_reservation(reservation);
            let mut e = open();
            let payload = |at: u64| vec![u8::try_from(at).unwrap(); 50];
            let send = |e: &mut TestEngine<_>, at: u64| {
                let after = at.checked_sub(1).filter(|_| step > 1);
                let number = (&b"p"[..], at * step, after.map(|before| before * step));
                publish_after(e, stream, number, &append_at(&payload(at)))
            };
            disk.set_free(free);
            let mut next = 0;
            while next < 10 {
                match send(&mut e, next) {
                    Ok(stored) => assert_eq!(stored, AppendOutcome::Appended(Offset::new(next))),
                    Err(error) => {
                        assert!(error.is_at_capacity(), "{what}: {error}");
                        break;
                    }
                }
                next += 1;
            }
            if next > 0 && next < 9 {
                let early = send(&mut e, next + 1).unwrap();
                let expected = (next - 1) * step + 1;
                assert_eq!(early, AppendOutcome::OutOfOrder { expected }, "{what}");
            }
            refused[usize::from(next > 0) + usize::from(next == 10)] += 1;

            disk.set_free(PLENTY);
            for seq in next..10 {
                let stored = send(&mut e, seq).unwrap();
                assert_eq!(stored, AppendOutcome::Appended(Offset::new(seq)), "{what}");
            }
            drop(e);
            let mut e = open();
            for seq in 0..10 {
                let again = send(&mut e, seq).unwrap();
                assert_eq!(again, AppendOutcome::Duplicate(Offset::new(9)), "{what}");
            }
            assert_eq!(
                stored(&e, stream),
                (0..10).map(payload).collect::<Vec<_>>(),
                "{what}"
            );
        }
        // The first message was refused, a later one, or none.
        assert!(
            refused.iter().all(|count| *count > 5),
            "{stream:?}, {reservation:?}: {refused:?}"
        );
    }
}

/// Whether `error` says that a sync of `stream` has failed. For the default stream, it ends the connection.
fn has_stopped(stream: &str, error: &EngineError) -> bool {
    error.code().as_str() == "ERR_STORAGE" && error.is_fatal() == stream.is_empty()
}

/// After a failed sync, nobody knows whether the last messages are on the disk. So the broker does not say that it has them,
/// however often the producer asks.
#[test]
fn a_failed_sync_confirms_nothing() {
    for stream in STREAMS {
        let disk = Fs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let mut e = start(&fs, &config(10, 5));
        let mut send = |seq| publish(&mut e, stream, b"p", seq, &append_at(b"message"));
        send(0).unwrap();
        control.set_fail_sync(true);
        for seq in [1, 0, 1, 2] {
            let refused = send(seq).unwrap_err();
            assert!(
                has_stopped(stream, &refused),
                "{stream:?}, {seq}: {refused}"
            );
            control.set_fail_sync(false);
        }
        drop(e);

        disk.simulate_power_loss();
        let mut e = start(&disk, &config(10, 5));
        let mut send = |seq| publish(&mut e, stream, b"p", seq, &append_at(b"message")).unwrap();
        assert_eq!(send(0), AppendOutcome::Duplicate(Offset::ZERO));
        assert_eq!(send(1), AppendOutcome::Appended(Offset::new(1)));
    }
}

/// A producer counts its messages for each stream separately.
#[test]
fn each_stream_has_numbers_of_its_own() {
    let disk = Fs::new();
    let mut e = start(&disk, &config(10, 5));
    for seq in 0..3 {
        for stream in ["", "a", "b"] {
            let outcome = publish(&mut e, stream, b"p", seq, &append_at(b"message")).unwrap();
            assert_eq!(outcome, AppendOutcome::Appended(Offset::new(seq)));
        }
    }
    let ahead = publish(&mut e, "a", b"p", 9, &append_at(b"message")).unwrap();
    assert_eq!(ahead, AppendOutcome::OutOfOrder { expected: 3 });
    assert_eq!(e.counters().dedup_hits, 0);
    for stream in ["", "a", "b"] {
        let outcome = publish(&mut e, stream, b"p", 1, &append_at(b"message")).unwrap();
        assert_eq!(outcome, AppendOutcome::Duplicate(Offset::new(2)));
    }
    assert_eq!(e.counters().dedup_hits, 3);
    assert_eq!(e.counters().producer_out_of_order, 1);

    // The broker crashes. The next start finds the numbers of all streams.
    drop(e);
    let mut e = start(&disk, &config(10, 5));
    for (stream, seq) in ["", "a", "b"].iter().flat_map(|s| [(s, 2), (s, 3)]) {
        let outcome = publish(&mut e, stream, b"p", seq, &append_at(b"message")).unwrap();
        let expected = match seq {
            2 => AppendOutcome::Duplicate(Offset::new(2)),
            _ => AppendOutcome::Appended(Offset::new(3)),
        };
        assert_eq!(outcome, expected, "{stream:?}");
    }
}

/// Starts a broker with a stream of this kind.
fn start_with_stream(disk: &Fs, kind: &Kind<Fs>) -> TestEngine<Fs> {
    let config = EngineConfig {
        storage_mode: kind.storage_mode,
        ..config(10, 5)
    };
    let mut e = start(disk, &config);
    (kind.declare)(&mut e).unwrap();
    e
}

/// Every kind of stream recognises a number. But only some have it in the log, so that it is still known after a restart.
/// The documentation of the clients says so.
#[test]
fn every_stream_knows_numbers_as_long_as_the_broker_runs() {
    for kind in kinds() {
        let disk = Fs::new();
        let mut e = start_with_stream(&disk, &kind);
        let send = |e: &mut TestEngine<Fs>, epoch, seq| {
            let to = Destination {
                stream: kind.stream,
                ..Destination::default()
            };
            let number = DedupRequest {
                epoch,
                ..identity(b"p", seq)
            };
            let outcome = e.publish(&to, &part_keyed(b"key", b"message"), Some(number));
            outcome.unwrap()
        };
        let appended = |offset| AppendOutcome::Appended(Offset::new(offset));
        let duplicate = |offset| AppendOutcome::Duplicate(Offset::new(offset));
        let what = kind.name;
        assert_eq!(send(&mut e, 0, 5), appended(0), "{what}");
        assert_eq!(send(&mut e, 0, 5), duplicate(0), "{what}");
        assert_eq!(send(&mut e, 0, 6), appended(1), "{what}");
        assert_eq!(send(&mut e, 0, 5), duplicate(1), "{what}");
        let gap = AppendOutcome::OutOfOrder { expected: 7 };
        assert_eq!(send(&mut e, 0, 8), gap, "{what}");
        assert_eq!(send(&mut e, 1, 0), appended(2), "{what}");
        let fenced = AppendOutcome::Fenced { current_epoch: 1 };
        assert_eq!(send(&mut e, 0, 7), fenced, "{what}");

        drop(e);
        let mut e = start_with_stream(&disk, &kind);
        let again = send(&mut e, 1, 0);
        let is_in_log = ["default", "named"].contains(&kind.name);
        assert_eq!(again, if is_in_log { duplicate(2) } else { appended(3) });
    }
}

/// Whoever copies messages from another stream can leave numbers out, and has to say so. The broker still notices if one is
/// missing, also after a restart, and if it knows nothing of the producer.
#[test]
fn a_producer_can_leave_numbers_out() {
    for kind in kinds() {
        let disk = Fs::new();
        let mut e = start_with_stream(&disk, &kind);
        let what = kind.name;
        let send = |e: &mut TestEngine<Fs>, seq, after| {
            let message = part_keyed(b"key", b"message");
            publish_after(e, kind.stream, (b"p", seq, after), &message).unwrap()
        };
        let appended = |offset| AppendOutcome::Appended(Offset::new(offset));
        let duplicate = |offset| AppendOutcome::Duplicate(Offset::new(offset));
        let gap = |expected| AppendOutcome::OutOfOrder { expected };
        assert_eq!(send(&mut e, 7, Some(3)), gap(0), "{what}");
        assert_eq!(send(&mut e, 3, None), appended(0), "{what}");
        assert_eq!(send(&mut e, 7, None), gap(4), "{what}");
        assert_eq!(send(&mut e, 7, Some(3)), appended(1), "{what}");
        assert_eq!(send(&mut e, 7, Some(3)), duplicate(1), "{what}");
        assert_eq!(send(&mut e, 12, Some(9)), gap(8), "{what}");
        assert_eq!(send(&mut e, 9, Some(7)), appended(2), "{what}");
        assert_eq!(send(&mut e, 12, Some(9)), appended(3), "{what}");
        assert_eq!(e.counters().producer_out_of_order, 3, "{what}");

        drop(e);
        let mut e = start_with_stream(&disk, &kind);
        if ["default", "named"].contains(&kind.name) {
            assert_eq!(send(&mut e, 12, Some(9)), duplicate(3), "{what}");
            assert_eq!(send(&mut e, 30, Some(20)), gap(13), "{what}");
        } else {
            // The producer hears that the broker has forgotten it.
            assert_eq!(send(&mut e, 12, Some(9)), gap(0), "{what}");
            assert_eq!(send(&mut e, 12, None), appended(4), "{what}");
        }
        let next = e.stream_info(kind.stream).unwrap().head;
        let last = send(&mut e, 20, Some(12));
        assert!(
            matches!(last, AppendOutcome::Appended(_)),
            "{what}: {last:?}"
        );
        assert!(e.stream_info(kind.stream).unwrap().head >= next, "{what}");
    }
}

/// A message that comes after another one cannot be the first one of a stream, so it does not make one.
#[test]
fn a_new_stream_misses_the_message_before() {
    for storage_mode in [StorageMode::PerStreamLogs, StorageMode::SharedWal] {
        let config = EngineConfig {
            storage_mode,
            ..config(10, 5)
        };
        let mut e = start(&Fs::new(), &config);
        let send = |e: &mut _, after| {
            publish_after(e, "new", (b"p", 5, after), &append_at(b"message")).unwrap()
        };
        let refused = AppendOutcome::OutOfOrder { expected: 0 };
        assert_eq!(send(&mut e, Some(4)), refused, "{storage_mode:?}");
        assert!(!e.stream_info("new").unwrap().exists, "{storage_mode:?}");
        let stored = AppendOutcome::Appended(Offset::ZERO);
        assert_eq!(send(&mut e, None), stored, "{storage_mode:?}");
    }
}

/// A message with an id is stored once in every kind of stream. The same id means another message if it is from another
/// producer or for another stream, and if the first one is too long ago.
#[test]
fn every_stream_knows_message_ids() {
    for kind in kinds() {
        let mut e = start_with_stream(&Fs::new(), &kind);
        let clock = e.log.clock_clone();
        let mut send = |stream, producer_id, epoch, msg_id| {
            let to = Destination {
                stream,
                ..Destination::default()
            };
            let id = DedupRequest {
                producer_id,
                epoch,
                msg_id,
                seq: None,
                after: None,
            };
            let outcome = e.publish(&to, &part_keyed(b"key", b"message"), Some(id));
            outcome.unwrap()
        };
        let stream = kind.stream;
        let appended = |offset| AppendOutcome::Appended(Offset::new(offset));
        let duplicate = |offset| AppendOutcome::Duplicate(Offset::new(offset));
        let what = kind.name;
        assert_eq!(send(stream, b"p", 0, b"a"), appended(0), "{what}");
        assert_eq!(send(stream, b"p", 0, b"b"), appended(1), "{what}");
        assert_eq!(send(stream, b"p", 0, b"a"), duplicate(0), "{what}");
        assert_eq!(send(stream, b"p", 0, b"b"), duplicate(1), "{what}");
        assert_eq!(send(stream, b"q", 0, b"a"), appended(2), "{what}");
        assert_eq!(send(stream, b"", 0, b"a"), appended(3), "{what}");
        assert_eq!(send(stream, b"", 0, b"a"), duplicate(3), "{what}");
        assert_eq!(send("other", b"p", 0, b"a"), appended(0), "{what}");
        assert_eq!(send("other", b"p", 0, b"a"), duplicate(0), "{what}");

        assert_eq!(send(stream, b"p", 1, b"a"), appended(4), "{what}");
        let fenced = AppendOutcome::Fenced { current_epoch: 1 };
        assert_eq!(send(stream, b"p", 0, b"c"), fenced, "{what}");
        clock.advance_monotonic_nanos(ironbus_core::dedup::DEFAULT_WINDOW_NANOS);
        assert_eq!(send(stream, b"p", 1, b"a"), appended(5), "{what}");
        assert_eq!(e.dedup_hits(), 4, "{what}");
        assert_eq!(e.dedup_out_of_window(), 1, "{what}");
    }
}

/// A message that could not be stored is not known, so it is stored when it comes again.
#[test]
fn a_refused_message_is_not_remembered() {
    for (kind, seq) in (0..5).flat_map(|kind| [(kind, None), (kind, Some(3))]) {
        let kind = &kinds::<LimitedFs<Fs>>()[kind];
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let (disk, open) = limited_disk(Fs::new(), config);
        disk.set_reservation(Nothing);
        let mut e = open();
        (kind.declare)(&mut e).unwrap();
        let mut send = || {
            let to = Destination {
                stream: kind.stream,
                ..Destination::default()
            };
            let request = DedupRequest {
                producer_id: b"p",
                epoch: 0,
                msg_id: b"id",
                seq,
                after: None,
            };
            e.publish(&to, &part_keyed(b"key", b"message"), Some(request))
        };
        disk.set_free(0);
        for _ in 0..2 {
            assert!(send().is_err(), "{}", kind.name);
        }
        disk.set_free(PLENTY);
        let stored = AppendOutcome::Appended(Offset::ZERO);
        assert_eq!(send().unwrap(), stored, "{}", kind.name);
        let again = AppendOutcome::Duplicate(Offset::ZERO);
        assert_eq!(send().unwrap(), again, "{}", kind.name);
    }
}

/// A message has the same headers and the same subject for its consumers, whether it has a number or not.
#[test]
fn consumers_see_no_number_in_any_stream() {
    for stream in STREAMS {
        let mut e = start(&Fs::new(), &config(10, 5));
        let sent = Append {
            headers: b"hd",
            ..part_keyed(b"key", b"payload")
        };
        let to = Destination {
            stream,
            subject: b"orders.new",
            ..Destination::default()
        };
        let mut received = Vec::new();
        for number in [None, Some(identity(b"p", 0))] {
            e.publish(&to, &sent, number).unwrap();
            let record = message(e.poll_in_stream(stream, "w", 0).unwrap()).record;
            assert_eq!(record.subject(), &b"orders.new"[..], "{stream:?}");
            assert_eq!(record.producer.is_empty(), number.is_none(), "{stream:?}");
            received.push((record.flags, record.key, record.headers, record.payload));
        }
        assert_eq!(received[0], received[1], "{stream:?}");
    }
}

/// A dead letter has the message as its producer has sent it.
#[test]
fn a_dead_letter_shows_no_number() {
    let letters = [false, true].map(|has_number| {
        let disk = Fs::new();
        let mut e = start(&disk, &config_with_fan_out(5, &["first", "second"]));
        let sent = Append {
            headers: b"hd",
            ..part_keyed(b"key", b"payload")
        };
        if has_number {
            append(&mut e, b"p", 0, &sent);
        } else {
            e.append_no_sync(&sent).unwrap();
        }
        e.commit_batch().unwrap();
        let token = message(e.poll_now_in("w").unwrap()).token;
        assert_eq!(e.term_in("w", &token).unwrap(), AckResult::Acked);
        drop(e);
        ["first", "second"].map(|target| {
            let letters = ironbus_storage::dlq::read_dead_letter_entries(&disk, target).unwrap();
            assert_eq!(letters.len(), 1);
            assert_eq!(letters[0].headers, b"hd");
            letters
        })
    });
    assert_eq!(letters[0], letters[1]);
}

/// With encryption at rest, the number is encrypted together with the headers. The broker finds it after a crash all the
/// same, and consumers do not get it.
#[cfg(feature = "encryption")]
#[test]
fn a_number_is_encrypted_with_its_message() {
    let disk = Fs::new();
    let start = || {
        let key = ironbus_storage::crypto::AeadKey::from_bytes([3; 32]);
        let (clock, at_rest) = (Arc::new(ManualClock::new()), AtRestCrypto::with_key(7, key));
        Engine::open_with_at_rest(disk.clone(), clock, config(10, 5), at_rest).unwrap()
    };
    let sent = Append {
        headers: b"hd",
        ..append_at(b"payload")
    };
    for is_repeated in [false, true] {
        let mut e = start();
        let outcome = append(&mut e, b"billing", 0, &sent);
        let is_known =
            matches!(outcome, AppendOutcome::Duplicate(offset) if offset == Offset::ZERO);
        assert_eq!(is_known, is_repeated, "{outcome:?}");
        e.commit_batch().unwrap();
    }
    let segment = disk.open(&segment_file_name(0)).unwrap().snapshot();
    assert!(!segment.windows(7).any(|bytes| bytes == b"billing"));

    let mut e = start();
    assert_eq!(stored(&e, ""), [b"payload"]);
    let record = message(e.poll_now_in("w").unwrap()).record;
    assert_eq!(record.headers, &b"hd"[..]);
}

/// Without a number there is nothing to remember, and so no file for it.
#[test]
fn only_numbered_messages_make_files() {
    for stream in STREAMS {
        let disk = Fs::new();
        let mut e = start(&disk, &config(10, 5));
        let dir = match StreamId::named(stream) {
            Ok(id) => disk
                .subdir("streams")
                .unwrap()
                .subdir(&stream_subdir_name(id.name()))
                .unwrap(),
            Err(_) => disk.clone(),
        };
        let has_file = || {
            let files = dir.list().unwrap();
            files.iter().any(|f| f.starts_with("producer"))
        };
        e.produce_in_stream(stream, &append_at(b"without a number"))
            .unwrap();
        e.checkpoint_all_groups().unwrap();
        assert!(!has_file(), "{stream:?}");
        let send =
            |e: &mut _, seq| publish(e, stream, b"p", seq, &append_at(b"with a number")).unwrap();
        send(&mut e, 0);
        assert!(has_file(), "{stream:?}");

        // When the broker stops or closes the stream, they get what the next start needs.
        let files =
            || ["producers-0.ckpt", "producers-1.ckpt"].map(|f| dir.open(f).unwrap().snapshot());
        let before = files();
        e.checkpoint_all_groups().unwrap();
        assert_ne!(files(), before, "{stream:?}");
        if let Ok(id) = StreamId::named(stream) {
            send(&mut e, 1);
            let before = files();
            e.evict_named_stream(&id).unwrap();
            assert_ne!(files(), before);
        }
    }
}

/// A commit that was refused can be followed by a rollback. Then nothing is left of the transaction.
#[test]
fn a_rollback_after_a_refused_commit_leaves_nothing() {
    let (disk, open) = limited_disk(Fs::new(), config(10, 5));
    let mut e = open();
    prepare(&mut e, b"id", "", b"never stored");
    disk.set_free(0);
    let refused = e.txn_commit(b"id");
    assert!(refused.is_err_and(|e| e.is_at_capacity()));
    disk.set_free(PLENTY);
    e.txn_rollback(b"id").unwrap();
    assert_eq!(e.producer_seq_count(), 0);
    assert_eq!(e.log.next_offset(), Offset::ZERO);
}

/// The last message of a producer: its number, and where it is.
type Last = Option<(u64, Offset)>;

/// Five producers, and what the broker has to know of them. A message says who has sent it, and which one it is.
struct Producers<'a> {
    stream: &'static str,
    e: TestEngine<FaultFs<Fs>>,
    control: FaultControl,
    disk: Fs,
    config: EngineConfig,
    compaction: CompactionConfig,
    rng: SplitMix64,
    /// The longer the ids, the less often the broker saves the numbers.
    id_len: usize,
    last: [Last; 5],
    /// The same without the messages that the broker has not confirmed yet.
    confirmed: [Last; 5],
    /// The numbers of all messages that each producer has sent, and what it has said of the one before each.
    sent: [BTreeMap<u64, Option<u64>>; 5],
    /// Those of them that the log has or had, and where.
    stored: [BTreeMap<u64, Offset>; 5],
    /// Those of them that are on the disk.
    safe: [BTreeMap<u64, Offset>; 5],
    /// From which number on messages of a producer can have been lost in front of its last one. The broker cannot know whether one that it
    /// does not find there was lost, or left out by the producer.
    lost_from: [Option<u64>; 5],
    /// The broker cannot write anything any more, so it cannot stop as it should either.
    has_ended: bool,
    seen: &'a mut Seen,
}

/// How often the interesting things have happened.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    /// A producer had no answer before a crash, but its message was stored.
    stored: u32,
    /// It was not stored.
    lost: u32,
    /// A message came again after it had been deleted from the log.
    deleted: u32,
    /// The last message of a producer was deleted before the broker had confirmed it, and a crash came then.
    deleted_early: u32,
    /// The log had a gap, because a message was replaced by a later one with its key.
    compacted: u32,
    /// A message came again after its stream had been closed, because too many were open.
    closed: u32,
    /// A message was stored that the power failure had taken, although there was a later one.
    came_again: u32,
}

impl Producers<'_> {
    fn new<'a>(stream: &'static str, mut rng: SplitMix64, seen: &'a mut Seen) -> Producers<'a> {
        let mut either = |a, b| if rng.next_u64() % 2 == 0 { a } else { b };
        let config = EngineConfig {
            log: LogConfig {
                max_segment_bytes: either(400, 2_000),
                max_total_bytes: either(0, 6_000),
                ..LogConfig::default()
            },
            max_messages: either(0, 15),
            disk_full_policy: DiskFullPolicy::DropOldest,
            max_open_streams: 1,
            ..config(10, 5)
        };
        let is_compacted = either(0, 1) == 1;
        let id_len = if either(0, 1) == 1 { 3 } else { 250 };
        let disk = Fs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let mut producers = Producers {
            stream,
            e: start(&fs, &config),
            control,
            disk,
            config,
            compaction: CompactionConfig::default(),
            rng,
            id_len,
            last: [None; 5],
            confirmed: [None; 5],
            sent: Default::default(),
            stored: Default::default(),
            safe: Default::default(),
            lost_from: [None; 5],
            has_ended: false,
            seen,
        };
        if is_compacted {
            producers.compaction = CompactionConfig::enabled();
        }
        producers.start();
        producers
    }

    fn start(&mut self) {
        let (fs, control) = FaultFs::new(self.disk.clone());
        self.control = control;
        self.e = start(&fs, &self.config);
        self.e.set_compaction_config(self.compaction);
        if !self.stream.is_empty() {
            self.e.declare_stream(self.stream).unwrap();
        }
    }

    fn below(&mut self, limit: usize) -> usize {
        usize::try_from(self.rng.next_u64() % limit as u64).unwrap()
    }

    /// The default stream only syncs its messages with [`Producers::confirm`].
    fn send(
        &mut self,
        producer: usize,
        (seq, after): (u64, Option<u64>),
    ) -> Result<AppendOutcome, EngineError> {
        let id = u8::try_from(producer).unwrap();
        let payload = [&[id], &seq.to_le_bytes()[..]].concat();
        let message = Append {
            key: &[id, u8::try_from(seq % 3).unwrap()],
            ..append_at(&payload)
        };
        let producer_id = vec![id; self.id_len];
        if self.stream.is_empty() {
            let number = DedupRequest {
                after,
                ..identity(&producer_id, seq)
            };
            self.e.append_no_sync_dedup(&message, Some(number))
        } else {
            let number = (&producer_id[..], seq, after);
            publish_after(&mut self.e, self.stream, number, &message)
        }
    }

    /// A producer sends this one of its messages, and may say which one was before it. The broker has to store it if it has that
    /// one, or the one directly before, and only then. It also has to store it if it was lost, although there is a later one.
    fn try_send(&mut self, producer: usize, (seq, after): (u64, Option<u64>)) {
        self.leaves_out(producer, (seq, after));
        let outcome = self.send(producer, (seq, after)).unwrap();
        let end = log(&self.e, self.stream).next_offset();
        let appended = || AppendOutcome::Appended(Offset::new(end.get() - 1));
        let before = after.or(seq.checked_sub(1));
        let (sent, stored) = (&self.sent[producer], &self.stored[producer]);
        let (last, lost_from) = (self.last[producer], self.lost_from[producer]);
        let expected = match (last, outcome) {
            // It can be one of those that were lost, or one after them.
            (Some((last, _)), AppendOutcome::Appended(_))
                if seq <= last && lost_from.is_some_and(|first| first <= seq) =>
            {
                // It can also be a number that the producer had left out.
                let is_lost = sent.contains_key(&seq) && !stored.contains_key(&seq);
                self.seen.came_again += u32::from(is_lost);
                appended()
            }
            (Some((last, offset)), _) if seq <= last => {
                assert!(
                    stored.contains_key(&seq) || !sent.contains_key(&seq),
                    "message {seq} of producer {producer} is not there: {stored:?}"
                );
                AppendOutcome::Duplicate(offset)
            }
            (Some((last, _)), AppendOutcome::OutOfOrder { expected })
                if lost_from.is_some() && before > Some(last) =>
            {
                let mut earlier = sent.range(..expected);
                let are_there = earlier.all(|(seq, _)| stored.contains_key(seq));
                let is_possible = lost_from <= Some(expected) && expected <= last + 1;
                assert!(
                    are_there && is_possible,
                    "{expected}, {lost_from:?}: {stored:?}"
                );
                outcome
            }
            (Some((last, _)), _) if before > Some(last) => {
                AppendOutcome::OutOfOrder { expected: last + 1 }
            }
            (None, _) if after.is_some() => AppendOutcome::OutOfOrder { expected: 0 },
            _ => appended(),
        };
        assert_eq!(
            outcome, expected,
            "message {seq} of producer {producer} after {after:?}"
        );
        if let AppendOutcome::Appended(offset) = outcome {
            if last.map_or(true, |(last, _)| seq > last) {
                self.last[producer] = Some((seq, offset));
            }
            self.stored[producer].insert(seq, offset);
            self.sent[producer].insert(seq, after);
            if !self.stream.is_empty() {
                self.is_confirmed(producer);
            }
        }
    }

    /// If a producer says that it has none between two messages, it does not send one again that was lost there. The same goes for
    /// those before the first one that the broker knows: it can begin with any number.
    fn leaves_out(&mut self, producer: usize, (seq, after): (u64, Option<u64>)) {
        let is_known = self.last[producer].is_some();
        let before = after.or(seq.checked_sub(1)).filter(|_| is_known);
        self.sent[producer].retain(|sent, _| *sent >= seq || Some(*sent) <= before);
    }

    /// The broker has confirmed the last message of a producer.
    fn is_confirmed(&mut self, producer: usize) {
        self.confirmed[producer] = self.last[producer];
        self.safe[producer].clone_from(&self.stored[producer]);
    }

    /// Which new messages the producers send: who sends it, its number, and the one before it if some are left out. The later
    /// producers have much less to say.
    fn new_messages(&mut self) -> Vec<(usize, (u64, Option<u64>))> {
        let mut messages = Vec::new();
        for producer in 0..self.last.len() {
            if self.below(1 + 4 * producer) == 0 {
                let mut last = self.last[producer].map(|(last, _)| last);
                for _ in 0..=self.below(3) {
                    let left_out = self.below(8).saturating_sub(4) as u64;
                    let seq = last.map_or(0, |last| last + 1) + left_out;
                    messages.push((producer, (seq, last.filter(|_| left_out > 0))));
                    last = Some(seq);
                }
            }
        }
        messages
    }

    fn publish(&mut self) {
        for (producer, number) in self.new_messages() {
            self.try_send(producer, number);
        }
    }

    fn confirm(&mut self) {
        self.e.commit_batch().unwrap();
        (0..5).for_each(|producer| self.is_confirmed(producer));
    }

    /// A producer sends an old message again, or one after another that the broker does not have.
    fn send_any(&mut self) {
        let producer = self.below(self.last.len());
        if let Some((last, offset)) = self.last[producer] {
            let seq = (last + 2).saturating_sub(self.below(5) as u64);
            if seq != last + 1 {
                let id = StreamId::named(self.stream);
                let is_closed = id.is_ok_and(|id| !self.e.streams.is_open(&id));
                let says_so = self.below(2) == 0;
                self.try_send(producer, (seq, seq.checked_sub(1).filter(|_| says_so)));
                self.seen.closed += u32::from(is_closed);
                let first = log(&self.e, self.stream).earliest_offset();
                self.seen.deleted += u32::from(offset < first);
            }
        } else {
            self.try_send(producer, (3, Some(1)));
        }
    }

    /// Only one named stream can be open, so another one closes that of the producers.
    fn publish_to_another(&mut self) {
        self.e
            .produce_in_stream("another", &append_at(b"message"))
            .unwrap();
    }

    /// The broker ends while it does something for the producers. The last of them gets no answer.
    fn publish_until_it_ends(&mut self) {
        self.has_ended = true;
        // The messages for the default stream are written together. That is mostly the first change, and the sync comes after it.
        let changes = [1, self.below(6) as u64][self.below(2)];
        self.control
            .stop_after(self.control.change_count() + changes);
        let mut messages = self.new_messages();
        while self.stream.is_empty() && messages.len() < 8 {
            messages = self.new_messages();
        }
        for (producer, number) in messages {
            let outcome = self.send(producer, number);
            self.leaves_out(producer, number);
            self.last[producer] = Some((number.0, Offset::ZERO));
            self.sent[producer].insert(number.0, number.1);
            let offset = match outcome {
                Ok(AppendOutcome::Appended(offset)) => offset,
                Ok(outcome) => panic!("producer {producer}, {number:?}: {outcome:?}"),
                Err(_) => return,
            };
            self.stored[producer].insert(number.0, offset);
            if !self.stream.is_empty() {
                self.is_confirmed(producer);
            }
        }
        if self.e.commit_batch().is_ok() {
            (0..5).for_each(|producer| self.is_confirmed(producer));
        }
    }

    /// The broker ends and starts again. It only has to know what it has confirmed, what is in the log, and what it has deleted from there.
    fn restart(&mut self) {
        let has_ended = std::mem::take(&mut self.has_ended);
        match self.below(4) {
            0 if !has_ended => {
                self.confirm();
                self.e.checkpoint_all_groups().unwrap();
            }
            0 | 1 => {
                let written = self.rng.next_u64();
                self.disk.simulate_power_loss_with(written);
            }
            _ => {}
        }
        self.start();
        let number = |last: &Last| last.map(|(seq, _)| seq);
        let sent = std::mem::replace(&mut self.last, self.confirmed);
        let (messages, gaps) = self.messages();
        self.take_out_lost(&messages);
        let first = log(&self.e, self.stream).earliest_offset();
        for (last, stored) in self.last.iter_mut().zip(&self.stored) {
            let mut stored = stored.iter().rev().map(|(seq, offset)| (*seq, *offset));
            let deleted = stored.find(|(_, offset)| *offset < first);
            if number(&deleted) > number(last) {
                // Nobody has heard that it was stored, because it was deleted before that.
                *last = deleted;
                self.seen.deleted_early += 1;
            }
        }
        let mut found: [Last; 5] = [None; 5];
        for (producer, seq, offset) in messages {
            self.stored[producer].insert(seq, offset);
            // What was lost between two messages of a producer can have been from the same one.
            let before = found[producer].replace((seq, offset));
            let after = before.map(|(_, offset)| offset);
            let next = before.map_or(0, |(seq, _)| seq + 1);
            if next < seq && gaps.iter().any(|gap| *gap < offset && Some(*gap) > after) {
                let first = self.lost_from[producer].map_or(next, |first| first.min(next));
                self.lost_from[producer] = Some(first);
            }
            match self.last[producer] {
                // Only now it is known where this one is.
                Some((last, Offset::ZERO)) if last == seq => {}
                Some((last, _)) if last >= seq => continue,
                _ => {}
            }
            self.last[producer] = Some((seq, offset));
        }
        for producer in 0..sent.len() {
            let is = number(&self.last[producer]);
            self.seen.stored += u32::from(is != number(&self.confirmed[producer]));
            self.seen.lost += u32::from(is != number(&sent[producer]));
            self.is_confirmed(producer);
        }
    }

    /// After a start: takes out the messages that were lost, and looks for the others. `messages` are those that are in the log now.
    fn take_out_lost(&mut self, messages: &[(usize, u64, Offset)]) {
        let log = log(&self.e, self.stream);
        let (first, end, damaged) = (log.earliest_offset(), log.flushed_offset(), log.damaged());
        let is_lost = |offset: Offset| {
            let mut ranges = damaged.iter();
            offset >= end || ranges.any(|range| (range.from..range.to).contains(&offset.get()))
        };
        for (producer, (stored, safe)) in self.stored.iter_mut().zip(&self.safe).enumerate() {
            stored.retain(|seq, offset| {
                if is_lost(*offset) {
                    // Perhaps only the second copy is lost.
                    let Some(before) = safe.get(seq) else {
                        return false;
                    };
                    *offset = *before;
                }
                // It is there, or was deleted, or a compaction has dropped it because there is a later one with its key.
                let mut later = messages
                    .iter()
                    .filter(|m| m.0 == producer && m.2 >= *offset);
                let is_right = *offset < first || later.any(|m| m.1 % 3 == seq % 3);
                assert!(
                    is_right && !is_lost(*offset),
                    "message {seq} of producer {producer} has gone from {offset:?}"
                );
                true
            });
        }
    }

    /// The messages in the log: who has sent them, which ones they are, and where they are. And where others were lost.
    fn messages(&mut self) -> (Vec<(usize, u64, Offset)>, Vec<Offset>) {
        if let Ok(id) = StreamId::named(self.stream) {
            self.e.ensure_named_stream_open(&id).unwrap();
        }
        let (records, gaps) = read_all(log(&self.e, self.stream));
        let message = |record: &OwnedRecord| {
            let (producer, seq) = record.payload.split_first().unwrap();
            let seq = u64::from_le_bytes(seq.try_into().unwrap());
            (usize::from(*producer), seq, record.offset)
        };
        (records.iter().map(message).collect(), gaps)
    }

    /// The producers send everything again for which they had no confirmation when the broker ended.
    fn send_unconfirmed(&mut self, confirmed: &[Last; 5]) {
        for producer in 0..confirmed.len() {
            let confirmed = confirmed[producer].map(|(seq, _)| seq);
            let sent = self.sent[producer].clone().into_iter();
            for number in sent.filter(|(seq, _)| Some(*seq) > confirmed) {
                self.try_send(producer, number);
            }
        }
    }

    /// No message is there twice, and those of each producer are in their order, unless one was lost in front of a later one.
    fn check(&mut self) {
        let (messages, _) = self.messages();
        let mut before = [None; 5];
        for (producer, seq, _) in &messages {
            let last = before[*producer].replace(*seq);
            assert!(
                last < Some(*seq) || self.lost_from[*producer].is_some(),
                "producer {producer}: {last:?}, {seq}"
            );
        }
        let has_gap = messages
            .windows(2)
            .any(|w| w[0].2.checked_next() != Some(w[1].2));
        self.seen.compacted += u32::from(has_gap);
    }
}

/// The power fails while the disk writes several messages of two producers. So it can have a later one, but not the one in front of it.
/// The producers have no confirmation, and send all of them again. Then none may be missing, and the last copies are in the right order.
#[test]
fn a_repeated_message_is_stored_if_the_power_failure_has_taken_it() {
    let (mut twice, mut behind_a_gap) = (0, 0);
    for seed in seeds(0..300) {
        let mut random = SplitMix64::new(seed);
        let disk = Fs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let config = config(10, 5);
        let ids = [&b"one"[..], b"two"];
        let send = |e: &mut TestEngine<_>, numbers: Range<u64>| {
            for (seq, id) in numbers.flat_map(|seq| ids.map(|id| (seq, id))) {
                let payload = [id, &seq.to_le_bytes()].concat();
                let number = Some(identity(id, seq));
                let outcome = e.append_no_sync_dedup(&append_at(&payload), number);
                let outcome = outcome.unwrap();
                let is_known = matches!(
                    outcome,
                    AppendOutcome::Appended(_) | AppendOutcome::Duplicate(_)
                );
                assert!(is_known, "seed {seed}, {id:?}, {seq}: {outcome:?}");
            }
        };
        let mut e = start(&fs, &config);
        send(&mut e, 0..2);
        e.commit_batch().unwrap();
        send(&mut e, 2..6);
        control.stop_after(control.change_count() + 1);
        e.commit_batch().unwrap_err();
        drop(e);
        disk.simulate_power_loss_with(random.next_u64() | 1);

        for ends_well in [random.next_u64() % 2 == 0, true] {
            let (fs, _) = FaultFs::new(disk.clone());
            let mut e = start(&fs, &config);
            behind_a_gap += usize::from(ends_well && !read_all(&e.log).1.is_empty());
            if ends_well {
                send(&mut e, 2..7);
                e.commit_batch().unwrap();
            }
            e.checkpoint_all_groups().unwrap();
        }
        disk.simulate_power_loss();

        let messages = stored(&start(&disk, &config), "");
        for id in ids {
            let place = |seq: u64| {
                let payload = [id, &seq.to_le_bytes()].concat();
                messages.iter().rposition(|found| *found == payload)
            };
            let places: Vec<_> = (0..7).map(place).collect();
            let is_right = places[0].is_some() && places.windows(2).all(|pair| pair[0] < pair[1]);
            assert!(is_right, "seed {seed}, {id:?}: {places:?}");
        }
        twice += usize::from(messages.len() > 14);
    }
    println!("{twice} with a message twice, {behind_a_gap} with a gap");
    assert!(twice > 10 && behind_a_gap > 30, "{twice}, {behind_a_gap}");
}

/// Five producers number their messages. Meanwhile the broker crashes, deletes messages, compacts its log and closes the
/// stream.
#[test]
fn every_message_is_stored_once() {
    for stream in STREAMS {
        let mut seen = Seen::default();
        for seed in seeds(0..50) {
            let mut producers = Producers::new(stream, SplitMix64::new(seed), &mut seen);
            for _ in 0..150 {
                match producers.below(12) {
                    0 => producers.restart(),
                    1 | 2 => {
                        producers.publish();
                        producers.restart();
                    }
                    3 | 4 => {
                        producers.publish_until_it_ends();
                        let confirmed = producers.confirmed;
                        producers.restart();
                        if producers.below(4) > 0 {
                            producers.send_unconfirmed(&confirmed);
                        }
                    }
                    5 | 6 => producers.send_any(),
                    7 => {
                        producers.confirm();
                        producers.publish_to_another();
                        producers.send_any();
                    }
                    _ => {
                        producers.publish();
                        producers.confirm();
                    }
                }
                producers.check();
            }
        }
        let Seen {
            stored,
            lost,
            deleted,
            deleted_early: _,
            compacted,
            closed,
            came_again,
        } = seen;
        println!("{stream:?}: {seen:?}");
        let least = stored.min(lost).min(deleted).min(compacted);
        assert!(least > 50, "{stream:?}: {seen:?}");
        assert_eq!(closed > 50, !stream.is_empty(), "{stream:?}: {seen:?}");
        // The messages for a named stream are written one by one, so none can be lost in front of another one.
        assert_eq!(came_again > 0, stream.is_empty(), "{stream:?}: {seen:?}");
    }
}
