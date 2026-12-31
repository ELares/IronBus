// SPDX-License-Identifier: MIT OR Apache-2.0
//! Logs that share a limited memory ([`EphemeralFs::with_size`]). Nothing of it is left after the broker, so nothing is
//! written that only the next one could read.

use ironbus_core::clock::ManualClock;
use ironbus_core::codec::BodyChecksums;
use ironbus_core::producer_mark::ProducerMark;
use ironbus_core::producer_seq::{SeqConfig, SeqDecision};
use ironbus_core::txn::{TxnConfig, TxnOutcome, TxnState};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::bindings::Bindings;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fs::{EphemeralFs, Filesystem};
use ironbus_storage::layout::SHARED_WAL_SUBDIR;
use ironbus_storage::log::{Append, AtRestCrypto, Log, LogConfig, RetentionBounds};
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::sim::SplitMix64;
use ironbus_storage::streamset::StreamId;
use ironbus_storage::txn::TxnStore;

const MEMORY: u64 = 2_000_000;

/// What the logs keep free of it.
const KEPT: u64 = 50_000;

type TestLog = Log<EphemeralFs, ManualClock>;

fn config() -> LogConfig {
    LogConfig {
        min_free_bytes: Some(KEPT),
        ..LogConfig::default()
    }
}

fn message<'a>(key: &'a [u8], payload: &'a [u8]) -> Append<'a> {
    Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key,
        headers: b"",
        payload,
    }
}

fn free(fs: &EphemeralFs) -> u64 {
    fs.disk_space().unwrap().free
}

/// The logs know nothing of each other. Together, they never take more than there is, and each of them says so when it is full.
/// If the largest one deletes its oldest segment, all of them have room again.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn logs_share_the_memory() {
    let fs = EphemeralFs::with_size(MEMORY);
    let mut logs: Vec<TestLog> = (0..20)
        .map(|number| {
            let dir = fs.subdir(&number.to_string()).unwrap();
            Log::open(dir, ManualClock::new(), config()).unwrap()
        })
        .collect();
    let mut random = SplitMix64::new(1);
    let mut below = |n: usize| usize::try_from(random.next_u64() % n as u64).unwrap();
    let mut refused = 0;
    for _ in 0..3_000 {
        let log = &mut logs[below(20)];
        let len = below(3_000);
        match log.append(&message(b"", &vec![1; len])) {
            Ok(_) => log.sync().map(drop).unwrap(),
            Err(error) => {
                assert!(error.is_at_capacity(), "{error}");
                assert!(free(&fs) < KEPT + len as u64 + 200);
                refused += 1;
            }
        }
    }
    assert!(refused > 1_000, "{refused}");

    let largest = logs
        .iter_mut()
        .max_by_key(|log| log.durable_record_bytes())
        .unwrap();
    let (bytes, end) = (largest.durable_record_bytes(), largest.next_offset());
    let dropped = largest.drop_oldest_segment().unwrap().unwrap();
    assert_eq!((dropped.segments_reaped, dropped.bytes_reaped), (1, bytes));
    assert_eq!(largest.earliest_offset(), end);
    assert_eq!(largest.drop_oldest_segment().unwrap(), None);
    for log in &mut logs {
        log.append(&message(b"", &[1; 1_000])).unwrap();
        log.sync().unwrap();
    }
}

/// The streams of a shared log go on where they were when it has deleted messages, although no file says where that is.
#[test]
fn a_shared_log_drops_its_oldest_messages() {
    let fs = EphemeralFs::with_size(MEMORY);
    let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config()).unwrap();
    let ids = ["a", "b"].map(|name| StreamId::named(name).unwrap());
    for id in &ids {
        wal.declare(id).unwrap();
    }
    for number in 0..10 {
        let position = wal.append_to(&ids[0], &message(b"", b"a")).unwrap();
        assert_eq!(position, number);
    }
    wal.append_to(&ids[1], &message(b"", b"b")).unwrap();
    wal.sync().unwrap();
    let dropped = wal.drop_oldest_segment().unwrap().unwrap();
    assert_eq!(dropped.segments_reaped, 1);
    assert_eq!(wal.stored_bytes(&ids[0]), 0);
    assert_eq!(wal.append_to(&ids[0], &message(b"", b"a")).unwrap(), 10);
    assert_eq!(wal.append_to(&ids[1], &message(b"", b"b")).unwrap(), 1);
    let bounds = RetentionBounds {
        max_messages: 1,
        ..RetentionBounds::default()
    };
    wal.finish_active_segment(0).unwrap();
    let done = wal.housekeep(bounds, wal.next_offset());
    assert_eq!(done.reaped.segments_reaped, 1);
    assert_eq!(wal.append_to(&ids[0], &message(b"", b"a")).unwrap(), 11);

    let files = fs.subdir(SHARED_WAL_SUBDIR).unwrap().list().unwrap();
    assert!(
        !files.iter().any(|name| name.starts_with("reap")),
        "{files:?}"
    );
}

#[test]
fn bindings_have_no_file() {
    let fs = EphemeralFs::with_size(MEMORY);
    let (mut bindings, _) = Bindings::open(&fs).unwrap();
    let stream = || StreamId::named("a").unwrap();
    assert!(bindings.bind(&fs, "a.>", stream()).unwrap());
    assert!(!bindings.bind(&fs, "a.>", stream()).unwrap());
    assert_eq!(bindings.entries(), [("a.>".to_string(), stream())]);
    assert!(bindings.unbind(&fs, "a.>", &stream()).unwrap());
    assert_eq!(fs.list().unwrap(), [""; 0]);
}

/// The store has all transactions in memory, and there will be no start that could read them, so it does not write them.
#[test]
fn transactions_are_not_written() {
    let fs = EphemeralFs::with_size(MEMORY);
    let config = LogConfig::default().with_min_free_bytes(Some(KEPT));
    let mut store = TxnStore::open(
        &fs,
        ManualClock::new(),
        config,
        TxnConfig::default(),
        AtRestCrypto::default(),
    )
    .unwrap();
    let payload = [1; 1_000];
    let mut epochs = Vec::new();
    for round in 0..10 {
        for id in [b"a", b"b"] {
            let prepared = store.prepare(id, b"g", "s", &message(b"", &payload));
            prepared.unwrap();
            epochs.push(store.message(id).unwrap().prepared_at);
        }
        assert_eq!(store.message_bytes(), 2 * (1 + 1 + 1_000));
        let outcome = TxnOutcome::Committed(Offset::new(round));
        for (id, outcome) in [(b"a", outcome), (b"b", TxnOutcome::RolledBack)] {
            let ids = [id.to_vec()];
            let (ended, result) = store.end(&ids, outcome);
            assert!(ended.len() == 1 && result.is_ok());
            assert_eq!(store.table().state(id), Some(TxnState::Ended(outcome)));
            store.clean().unwrap();
        }
    }
    assert_eq!(store.message_bytes(), 0);
    assert_eq!(store.log().durable_record_count(), 0);
    // This tells several transactions with the same id from each other.
    epochs.sort_unstable();
    epochs.dedup();
    assert_eq!(epochs.len(), 20);
}

/// A log can be closed because too many are open. When it is opened again, it still knows its producers.
#[test]
fn a_log_that_is_opened_again_knows_its_producers() {
    let fs = EphemeralFs::with_size(MEMORY);
    let open = || {
        let mut log = Log::open(fs.clone(), ManualClock::new(), config()).unwrap();
        log.track_producers(SeqConfig::default(), |_| true).unwrap();
        log
    };
    let mark = |seq| ProducerMark {
        producer_id: b"billing",
        epoch: 3,
        seq,
    };
    let mut log = open();
    let mut saved = Vec::new();
    for round in 0..3 {
        for seq in round * 5..round * 5 + 5 {
            let checksums = BodyChecksums::compute(b"key", b"", b"payload");
            let headers = mark(seq).behind(b"", checksums);
            let numbered = Append {
                flags: RecordFlags::HAS_PRODUCER,
                headers: &headers,
                ..message(b"key", b"payload")
            };
            log.append(&numbered).unwrap();
        }
        log.sync().unwrap();
        // Everything can go in the meantime.
        log.seal_active_segment().unwrap();
        assert!(log.drop_oldest_segment().unwrap().is_some());
        let bounds = RetentionBounds::default();
        log.housekeep(bounds, 0, &CompactionConfig::default());
        let file = |name| fs.open(name).unwrap().snapshot();
        let files = || ["producers-0.ckpt", "producers-1.ckpt"].map(file);
        let before = files();
        log.save_producers().unwrap();
        assert_ne!(files(), before);
        saved.push(before);
        log = open();
        let producers = log.producers_mut().unwrap();
        let last = SeqDecision::Duplicate {
            offset: Offset::new(round * 5 + 4),
        };
        assert_eq!(producers.check(&mark(round * 5 + 4), None), last);
    }
}
