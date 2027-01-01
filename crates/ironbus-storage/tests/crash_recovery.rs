// SPDX-License-Identifier: MIT OR Apache-2.0
//! Crash-injection gates for the storage log (issues #21, #55).
//!
//! These make the resilience claims falsifiable: at every durability boundary, after a
//! power loss or after tail/arbitrary corruption, recovery must yield a consistent,
//! monotonic prefix with no acknowledged record lost and bounded, valid loss, and it
//! must never panic or hang. A record whose bytes were damaged after it was acknowledged is
//! lost, but only that one. They run per-PR under `cargo test`.
//!
//! Crash classes covered here, over the in-memory disk model:
//! - power loss before fsync (every unsynced write may vanish), at every op boundary;
//! - a torn tail (the file truncated mid-record);
//! - tail corruption (the last record's bytes damaged);
//! - mid-log rot and arbitrary single-byte corruption anywhere in the segment;
//! - a reordered / partial unsynced tail (a hole punched into the unsynced region), where
//!   recovery must report the records in the gap and never lose a durable record below it;
//! - a power cut with page-cache reorder/drop of the unsynced tail (#164): only fsync'd bytes
//!   are guaranteed durable, so a seeded strict prefix of the unsynced surplus survives and the
//!   rest is dropped, and recovery must still yield a consistent monotonic prefix;
//! - the rename-boundary analogue (#55): IronBus uses no `rename`, so its atomic-publish point is
//!   the `sync_dir` that makes a new segment's directory entry durable (the seal / roll publish);
//!   a crash injected immediately BEFORE and AFTER that publish must recover a consistent prefix.
//!
//! After EVERY injected crash that truncates a torn tail, the loss-bound assertion
//! ([`assert_loss_bound_equals_discarded_suffix`]) checks the structured `LossReport`'s claimed
//! byte loss equals the ACTUAL discarded suffix (the durable byte length at recovery minus the
//! bytes recovery kept), so a report that under- or over-claims its loss is caught.
//!
//! Block-layer fault injection (an fsync that returns EIO, the rename/`sync_dir` boundary, and
//! page-cache reorder/drop) is driven through the [`FaultFs`] fault layer and the
//! `simulate_power_loss_reorder` disk model.

use ironbus_core::clock::ManualClock;
use ironbus_core::format::{RECORD_HEADER_LEN, SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN};
use ironbus_core::partition::{PartitionCount, PartitionIndex};
use ironbus_core::types::{Offset, RecordFlags, Seq};
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::invariants::{
    check_longest_valid_prefix, check_no_acked_loss, check_only_damage_is_missing,
    check_pure_recovery, read_intact,
};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, DamagedSegments, Log, LogConfig};
use ironbus_storage::loss::{LossEvent, ReasonCode};
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::partitioned::{partition_count_in, PartitionedStream};
use ironbus_storage::segment::StorageError;
use ironbus_storage::sim::seeds;
use ironbus_storage::streamset::{StreamId, StreamSet};
use proptest::prelude::*;

/// A large cap so durability is driven only by `sync` (no rolling).
fn big_config() -> LogConfig {
    LogConfig {
        max_segment_bytes: 1 << 30,
        max_total_bytes: 0,
        ..LogConfig::default()
    }
}

/// A small cap so a handful of records force rolling.
fn small_config() -> LogConfig {
    LogConfig {
        max_segment_bytes: 256,
        max_total_bytes: 0,
        ..LogConfig::default()
    }
}

/// A deterministic, fixed-size payload for record `i`.
fn payload(i: u64) -> Vec<u8> {
    i.to_le_bytes().to_vec()
}

fn append_at<F: Filesystem>(log: &mut Log<F, ManualClock>, i: u64) {
    let p = payload(i);
    log.append(&Append {
        timestamp_ms: i,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: &p,
    })
    .unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Append,
    Sync,
}

/// Opens a fresh log on `fs` and applies `ops`, numbering appends from 0.
fn apply(fs: InMemoryFs, config: LogConfig, ops: &[Op]) -> Log<InMemoryFs, ManualClock> {
    let mut log = Log::open(fs, ManualClock::new(), config).unwrap();
    let mut next = 0u64;
    for op in ops {
        match op {
            Op::Append => {
                append_at(&mut log, next);
                next += 1;
            }
            Op::Sync => log.sync().unwrap(),
        }
    }
    log
}

/// Reopens the log and asserts the recovered records are exactly the durable prefix:
/// contiguous offsets and sequences from zero, correct payloads, length in
/// `[durable, appended]`. With the in-memory model power loss reverts to the durable
/// image exactly, so `recovered == durable`.
fn assert_recovers_durable_prefix(fs: InMemoryFs, config: LogConfig, durable: u64, appended: u64) {
    let log = Log::open(fs, ManualClock::new(), config).unwrap();
    let recovered = log.flushed_offset().get();
    assert!(
        recovered >= durable,
        "lost an acknowledged record: recovered {recovered} < durable {durable}"
    );
    assert!(
        recovered <= appended,
        "invented a record: recovered {recovered} > appended {appended}"
    );
    assert_eq!(recovered, durable, "in-memory power loss is exact");
    assert_prefix(&log, recovered);
}

/// Asserts the readable records are a contiguous, correctly-numbered prefix of length
/// `expected`.
fn assert_prefix<F: Filesystem>(log: &Log<F, ManualClock>, expected: u64) {
    let records = log.read_from(Offset::ZERO, usize::MAX).unwrap();
    assert_eq!(records.len() as u64, expected);
    for (i, record) in records.iter().enumerate() {
        let i = u64::try_from(i).unwrap();
        assert_eq!(record.offset, Offset::new(i));
        assert_eq!(record.seq, Seq::new(i));
        assert_eq!(record.payload, payload(i));
    }
}

/// Asserts that `log` has `n` records, of which `lost` is damaged and all others are intact.
fn assert_only_lost<F: Filesystem>(log: &Log<F, ManualClock>, lost: u64, n: u64) {
    assert_eq!(log.flushed_offset(), Offset::new(n));
    let damaged = log.damaged();
    assert_eq!(damaged.len(), 1);
    assert_eq!((damaged[0].from, damaged[0].to), (lost, lost + 1));
    let records = read_intact(log).unwrap();
    check_only_damage_is_missing(&records, &damaged, n).unwrap();
    for record in &records {
        assert_eq!(record.payload, payload(record.offset.get()));
    }
}

/// Asserts the recovered records of `log` are exactly the durable prefix of a `simulate_power_loss`
/// (no roll), then returns nothing: shared by the reorder/drop gate below.
fn assert_consistent_prefix<F: Filesystem>(log: &Log<F, ManualClock>) {
    let recovered = log.flushed_offset().get();
    let records = log.read_from(Offset::ZERO, usize::MAX).unwrap();
    assert_eq!(
        records.len() as u64,
        recovered,
        "the readable run equals the flush mark"
    );
    check_longest_valid_prefix(&records).unwrap();
    for (i, record) in records.iter().enumerate() {
        let i = u64::try_from(i).unwrap();
        assert_eq!(record.offset, Offset::new(i));
        assert_eq!(record.seq, Seq::new(i));
        assert_eq!(record.payload, payload(i));
    }
}

/// The single-segment loss-bound assertion (#55 acceptance: `loss_bound` == the discarded suffix,
/// bounded at its last non-zero byte).
///
/// `durable_image` is the active segment's DURABLE on-disk image captured just before recovery
/// (the bytes a power cut would have left). After `Log::open` recovers and truncates any torn
/// tail, the active segment file's length IS the kept `valid_end`, so the actual discarded suffix
/// is `durable_image.len() - kept_len`. What the report CLAIMS is that suffix bounded at one past
/// its last NON-ZERO byte (the zero-tail rule, `docs/PREALLOCATION.md`): the suffix's trailing
/// zeros were never plausibly-written data (on a preallocated, logically-extended segment they
/// can be a whole roll size), so the claimed `total_bytes_skipped` and the raw
/// `recovered_truncated_bytes` must equal EXACTLY the bounded suffix — computed here from the
/// image itself, so a report that under- or over-claims its loss is still mechanically falsified.
/// It also asserts every claimed loss event names the active segment and the spans sum to the
/// same bound.
fn assert_loss_bound_equals_discarded_suffix(
    fs: &InMemoryFs,
    active_id: u64,
    durable_image: &[u8],
    log: &Log<InMemoryFs, ManualClock>,
) {
    let durable_active_len = durable_image.len() as u64;
    let active_name = segment_file_name(active_id);
    let kept_len = fs.open(&active_name).unwrap().len().unwrap();
    let actual_discarded = durable_active_len.saturating_sub(kept_len);
    let reported_discarded = durable_image[usize::try_from(kept_len).unwrap()..]
        .iter()
        .rposition(|&b| b != 0)
        .map_or(0, |i| i as u64 + 1);
    assert!(
        reported_discarded <= actual_discarded,
        "the claim never exceeds the true discarded suffix"
    );
    assert_eq!(
        log.loss_report().total_bytes_skipped(),
        reported_discarded,
        "the LossReport's claimed byte loss must equal the discarded suffix bounded at its last \
         non-zero byte (durable {durable_active_len} - kept {kept_len}, of which \
         {reported_discarded} plausibly written)"
    );
    assert_eq!(
        log.recovered_truncated_bytes(),
        reported_discarded,
        "the raw recovered_truncated_bytes must equal the bounded discarded suffix"
    );
    // Every claimed loss event names the active segment and its span equals the discarded bytes.
    let claimed: u64 = log
        .loss_report()
        .events
        .iter()
        .map(|e| {
            assert_eq!(
                e.segment_id, active_id,
                "a loss event names the wrong segment"
            );
            assert_eq!(e.byte_offset_end - e.byte_offset_start, e.bytes_skipped);
            e.bytes_skipped
        })
        .sum();
    assert_eq!(
        claimed, reported_discarded,
        "the loss events sum to the bounded discarded suffix"
    );
}

/// The fixed workload replayed prefix-by-prefix in the every-boundary tests.
fn boundary_workload() -> Vec<Op> {
    use Op::{Append, Sync};
    vec![
        Append, Append, Append, Sync, Append, Append, Sync, Append, Sync, Append, Append, Append,
        Append, Sync, Append, Append,
    ]
}

#[test]
fn power_loss_at_every_boundary_no_roll() {
    let ops = boundary_workload();
    for k in 0..=ops.len() {
        let log = apply(InMemoryFs::new(), big_config(), &ops[..k]);
        let durable = log.flushed_offset().get();
        let appended = log.next_offset().get();
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();
        assert_recovers_durable_prefix(fs, big_config(), durable, appended);
    }
}

#[test]
fn power_loss_at_every_boundary_with_rolling() {
    let ops = boundary_workload();
    for k in 0..=ops.len() {
        let log = apply(InMemoryFs::new(), small_config(), &ops[..k]);
        let durable = log.flushed_offset().get();
        let appended = log.next_offset().get();
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();
        assert_recovers_durable_prefix(fs, small_config(), durable, appended);
    }
}

#[test]
fn last_record_corruption_drops_only_that_record() {
    // Append and sync N records (all durable), then damage the last record's bytes.
    // Recovery must give up exactly that record and keep the intact prefix. Its offset is not
    // used again.
    let n = 6u64;
    let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
    let log = apply(InMemoryFs::new(), big_config(), &ops);
    let fs = log.into_filesystem();

    let file = fs.open(&segment_file_name(0)).unwrap();
    let mut bytes = file.snapshot();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    file.set_len(0).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
    file.sync_data().unwrap();

    let log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
    assert_only_lost(&log, n - 1, n);
}

#[test]
fn tail_truncation_drops_the_partial_record() {
    // A torn write that left only a prefix of the last record's bytes on disk.
    let n = 6u64;
    let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
    let log = apply(InMemoryFs::new(), big_config(), &ops);
    let fs = log.into_filesystem();

    let file = fs.open(&segment_file_name(0)).unwrap();
    let len = file.len().unwrap();
    file.set_len(len - 3).unwrap(); // chop a few bytes off the last record
    file.sync_data().unwrap();

    let log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
    assert_eq!(log.flushed_offset(), Offset::new(n - 1));
    assert_prefix(&log, n - 1);
}

/// Flips the byte at `in_frame` bytes into record `k` of the `n` records of an unsealed segment,
/// then asserts recovery loses record k and no other.
fn assert_corruption_costs_only_that_record(n: u64, k: u64, in_frame: usize) {
    let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
    let log = apply(InMemoryFs::new(), big_config(), &ops);
    let fs = log.into_filesystem();

    let file = fs.open(&segment_file_name(0)).unwrap();
    let mut bytes = file.snapshot();
    let header = SEGMENT_HEADER_LEN;
    let frame = (bytes.len() - header) / usize::try_from(n).unwrap();
    let target = header + usize::try_from(k).unwrap() * frame + in_frame;
    bytes[target] ^= 0xff;
    file.set_len(0).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
    file.sync_data().unwrap();

    let log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
    assert_only_lost(&log, k, n);
}

#[test]
fn mid_log_header_corruption_costs_only_that_record() {
    // A byte in record 3's frame header, exercising the record HEADER checksum.
    assert_corruption_costs_only_that_record(8, 3, RECORD_HEADER_LEN / 2);
}

#[test]
fn mid_log_body_corruption_costs_only_that_record() {
    // A byte in record 3's payload, exercising the record BODY checksum (the header
    // checksum cannot see this byte, so it proves body-CRC verification runs).
    assert_corruption_costs_only_that_record(8, 3, RECORD_HEADER_LEN + 1);
}

#[test]
fn recovery_rejects_a_synthesized_sequence_gap() {
    // The harness must be able to falsify a broken sequence-contiguity guard itself, not
    // lean on a separate unit test: hand-build a segment whose second record skips a
    // sequence number and assert recovery rejects it.
    use ironbus_core::codec::RecordView;
    use ironbus_core::segment::SegmentHeader;
    use ironbus_storage::segment::{SegmentWriter, StorageError};

    let fs = InMemoryFs::new();
    let file = fs.create_new(&segment_file_name(0)).unwrap();
    let header = SegmentHeader {
        segment_id: 0,
        base_seq: Seq::new(0),
        base_offset: Offset::ZERO,
        created_unix_ms: 0,
        flags: 0,
        key: None,
    };
    let mut writer = SegmentWriter::create(file, header).unwrap();
    writer
        .append(&RecordView {
            seq: Seq::new(0),
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: b"a",
        })
        .unwrap();
    writer
        .append(&RecordView {
            seq: Seq::new(5), // a gap: the contiguous next sequence is 1
            timestamp_ms: 5,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: b"b",
        })
        .unwrap();
    writer.sync().unwrap();
    drop(writer);

    let err = Log::open(fs, ManualClock::new(), big_config()).unwrap_err();
    assert!(matches!(
        err,
        StorageError::RecoveredSequenceMismatch {
            index: 1,
            expected: 1,
            found: 5
        }
    ));
}

#[test]
fn fatal_fsync_freeze_loses_no_acked_record() {
    // Block-layer fault, the fsyncgate EIO mode: a fatal fdatasync while the writer is live.
    // The acked prefix must survive the crash that accompanies the failed fsync; the unsynced
    // tail (its page-cache bytes) may vanish. No acknowledged record is lost.
    for durable in [1u64, 3, 5] {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
        for i in 0..durable {
            append_at(&mut log, i);
        }
        log.sync().unwrap(); // these `durable` records are acked
        assert_eq!(log.flushed_offset(), Offset::new(durable));

        // An unsynced tail, then a fatal fsync: the sync freezes the writer read-only.
        append_at(&mut log, durable);
        append_at(&mut log, durable + 1);
        let appended = log.next_offset().get();
        control.set_fail_sync(true);
        assert!(matches!(
            log.sync(),
            Err(ironbus_storage::segment::StorageError::WriterFrozen)
        ));
        assert!(!log.is_writable(), "a fatal fsync freezes the writer");
        assert_eq!(
            log.flushed_offset(),
            Offset::new(durable),
            "the durable mark never advanced past the acked prefix"
        );

        // Model the crash: the unsynced page-cache bytes are lost. Reopen and assert the
        // acked prefix recovered exactly, monotone and intact.
        control.set_fail_sync(false);
        let faultfs = log.into_filesystem();
        faultfs.inner().simulate_power_loss();
        let log = Log::open(faultfs, ManualClock::new(), big_config()).unwrap();
        let recovered = log.flushed_offset().get();
        assert!(
            recovered >= durable,
            "lost an acknowledged record: recovered {recovered} < durable {durable}"
        );
        assert!(
            recovered <= appended,
            "invented a record beyond what was appended"
        );
        assert_eq!(
            recovered, durable,
            "the unsynced tail did not survive the crash"
        );
        assert_prefix(&log, durable);
    }
}

#[test]
fn fatal_fsync_freeze_during_a_roll_loses_no_acked_record() {
    // The freeze can also strike inside a segment roll, where the seal's sync_all (not an
    // explicit Log::sync) is the faulting fdatasync. The acked prefix written before the roll
    // must still survive the crash.
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
    // A durable prefix kept under the cap (no roll yet), each record acked.
    let durable = 4u64;
    for i in 0..durable {
        append_at(&mut log, i);
        log.sync().unwrap();
    }
    let acked = log.flushed_offset().get();
    assert_eq!(acked, durable, "the whole prefix is acked before any roll");

    // Arm the fault, then append (without syncing) until a roll fires: the seal's sync_all
    // faults and freezes the writer from inside the roll path, not an explicit sync.
    control.set_fail_sync(true);
    let mut froze = false;
    for i in durable..durable + 60 {
        match log.append(&Append {
            timestamp_ms: i,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &payload(i),
        }) {
            Ok(_) => {}
            Err(ironbus_storage::segment::StorageError::WriterFrozen) => {
                froze = true;
                break;
            }
            Err(other) => panic!("a freezing roll must be fatal, got {other:?}"),
        }
    }
    assert!(froze, "a roll's seal fsync should have frozen the writer");
    assert!(!log.is_writable());
    assert_eq!(
        log.flushed_offset().get(),
        acked,
        "the durable mark never advanced past the acked prefix during the failed roll"
    );

    // Crash and reopen: the acked prefix (everything synced before the roll) survives, and
    // the recovered records are a valid, monotone prefix.
    control.set_fail_sync(false);
    let faultfs = log.into_filesystem();
    faultfs.inner().simulate_power_loss();
    let log = Log::open(faultfs, ManualClock::new(), small_config()).unwrap();
    let recovered = log.flushed_offset().get();
    // Exactly the acked prefix: the seal faulted before segment 1 was ever created, so no
    // uncommitted record can survive (no acked record lost, none invented). This mirrors the
    // tight assertion in the non-roll gate.
    assert_eq!(
        recovered, acked,
        "the roll freeze must recover exactly the acked prefix"
    );
    assert_prefix(&log, recovered);
}

#[test]
fn a_write_eio_during_append_recovers_the_acked_prefix() {
    // Since #452 the writer batches appends in a pending buffer, so a per-record write fault
    // is unreachable: the append itself does no IO and succeeds, and the fault fires at the
    // FLUSH point (the sync's pre-fdatasync write). A flush-time write fault is promoted to
    // the fatal frozen-writer class, exactly like a failed fsync barrier: the flush covers a
    // batch whose members were already submitted, so failing one fails all, and none of them
    // was ever acked (an ack exists only after the covering sync returns). The acked-prefix
    // guarantee is STRONGER than before: the failed batch leaves NO bytes in the file at all.
    let durable = 5u64;
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let mut log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
    for i in 0..durable {
        append_at(&mut log, i);
    }
    log.sync().unwrap();

    control.set_fail_write(true);
    let p = payload(durable);
    let appended = log.append(&Append {
        timestamp_ms: durable,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: &p,
    });
    assert!(
        appended.is_ok(),
        "a buffered append does no IO, so the write fault cannot fire here"
    );
    let err = log.sync();
    assert!(
        matches!(
            err,
            Err(ironbus_storage::segment::StorageError::WriterFrozen)
        ),
        "the flush-time write fault is the fatal frozen-writer class: {err:?}"
    );
    assert!(
        !log.is_writable(),
        "a failed flush barrier freezes the writer, like a failed fsync"
    );

    control.set_fail_write(false);
    let faultfs = log.into_filesystem();
    let log = Log::open(faultfs, ManualClock::new(), big_config()).unwrap();
    assert_eq!(log.flushed_offset(), Offset::new(durable));
    assert_prefix(&log, durable);
}

#[test]
fn a_torn_write_during_append_is_truncated_by_recovery() {
    // A torn write persists a prefix of the record's bytes, then fails. The record is not
    // acked; recovery truncates the torn tail and yields exactly the intact acked prefix,
    // never reading past the torn bytes. No power loss: this exercises truncation of a real
    // torn write left in the live image, not an all-or-nothing revert.
    let durable = 5u64;
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let mut log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
    for i in 0..durable {
        append_at(&mut log, i);
    }
    log.sync().unwrap();

    // Tear the next flush a few bytes in (a partial record header on disk). Since #452 the
    // append is buffered (no IO), so the torn write fires at the sync's pre-fdatasync flush;
    // the record was never acked (no covering sync returned), and the torn bytes on disk are
    // exactly what recovery's truncation exists to clean.
    control.arm_torn_write(4);
    let p = payload(durable);
    log.append(&Append {
        timestamp_ms: durable,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: &p,
    })
    .expect("the buffered append does no IO");
    let err = log.sync();
    assert!(
        matches!(
            err,
            Err(ironbus_storage::segment::StorageError::WriterFrozen)
        ),
        "the torn flush is the fatal frozen-writer class: {err:?}"
    );

    let faultfs = log.into_filesystem();
    let log = Log::open(faultfs, ManualClock::new(), big_config()).unwrap();
    assert_eq!(log.flushed_offset(), Offset::new(durable));
    assert_prefix(&log, durable);
}

#[test]
fn recovery_is_idempotent_after_a_fault_during_recovery() {
    // Build a synced log with a torn tail on a SHARED in-memory disk. A fault during the
    // first recovery makes its truncation's sync_all fail, so the first reopen errors. Then
    // model the crash (a power loss) that accompanies that failed sync: the durable image
    // still holds the torn tail, so a second reopen must RE-RUN recovery's truncation and
    // recover the same valid prefix. Recovery is idempotent, never leaving the log unopenable.
    let disk = InMemoryFs::new();
    let n = 6u64;
    {
        let mut log = Log::open(disk.clone(), ManualClock::new(), big_config()).unwrap();
        for i in 0..n {
            append_at(&mut log, i);
        }
        log.sync().unwrap();
    }
    // Tear a few bytes off the last record so recovery must truncate it. The torn-tail
    // image must be DURABLE so it survives the power loss below and forces recovery to
    // re-truncate: a `set_len` shrink is metadata that only `sync_all` persists (#158), so
    // pair it with `sync_all`, not `sync_data` (which a power loss would revert).
    let seg = disk.open(&segment_file_name(0)).unwrap();
    let len = seg.len().unwrap();
    seg.set_len(len - 3).unwrap();
    seg.sync_all().unwrap();
    drop(seg);

    // Crash during recovery: wrap a shared handle in a FaultFs, arm a sync fault. Recovery's
    // set_len succeeds but its sync_all faults, so the first open fails cleanly (no panic).
    let (faultfs, control) = FaultFs::new(disk.clone());
    control.set_fail_sync(true);
    assert!(
        Log::open(faultfs, ManualClock::new(), big_config()).is_err(),
        "a fault during recovery surfaces as a clean error"
    );

    // Model the crash that accompanies the failed sync: the live image reverts to durable,
    // which still holds the torn tail (the first recovery's truncation never synced). Without
    // this, the shared live image would already be truncated and the retry would skip the
    // truncation branch, testing nothing.
    disk.simulate_power_loss();
    // Idempotent retry: a clean reopen RE-RUNS recovery's truncation and recovers the prefix.
    let log = Log::open(disk.clone(), ManualClock::new(), big_config()).unwrap();
    assert!(
        log.recovered_truncated_bytes() > 0,
        "the retry actually re-entered recovery's truncation branch"
    );
    assert_eq!(log.flushed_offset(), Offset::new(n - 1));
    assert_prefix(&log, n - 1);
}

#[test]
fn recovery_is_a_pure_function_of_the_durable_bytes() {
    // I4 (#120): recovering twice from IDENTICAL durable bytes yields identical records. Build
    // a log with a torn tail, capture each segment file's bytes, then recover from two
    // INDEPENDENT disks loaded with those same bytes and assert the records match via the
    // shared checker.
    let log = apply(
        InMemoryFs::new(),
        big_config(),
        &(0..7)
            .map(|_| Op::Append)
            .chain([Op::Sync])
            .collect::<Vec<_>>(),
    );
    let src = log.into_filesystem();
    // Tear a few bytes off the active segment so recovery must truncate (a non-clean image).
    let last = src.list().unwrap().into_iter().last().unwrap();
    let f = src.open(&last).unwrap();
    let torn = f.len().unwrap() - 3;
    f.set_len(torn).unwrap();
    f.sync_data().unwrap();

    // Snapshot every segment file's bytes.
    let images: Vec<(String, Vec<u8>)> = src
        .list()
        .unwrap()
        .into_iter()
        .map(|n| {
            let bytes = src.open(&n).unwrap().snapshot();
            (n, bytes)
        })
        .collect();
    let build = || {
        let disk = InMemoryFs::new();
        for (name, bytes) in &images {
            let file = disk.create_new(name).unwrap();
            file.write_all_at(bytes, 0).unwrap();
            file.sync_all().unwrap();
        }
        disk.sync_dir().unwrap();
        disk
    };

    let first = Log::open(build(), ManualClock::new(), big_config())
        .unwrap()
        .read_from(Offset::ZERO, usize::MAX)
        .unwrap();
    let second = Log::open(build(), ManualClock::new(), big_config())
        .unwrap()
        .read_from(Offset::ZERO, usize::MAX)
        .unwrap();
    assert!(!first.is_empty(), "the recovery is non-trivial");
    check_pure_recovery(&first, &second).unwrap();
}

#[test]
fn recovery_recovers_the_full_prefix_under_persistent_short_reads() {
    // Cap every read to a single byte: recovery's read_exact_at must loop over the short reads
    // and still recover the whole durable prefix, so no acked record is lost to a partial read
    // (#151). This exercises the storage IO layer's short-read handling end to end.
    let n = 6u64;
    let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
    let log = apply(InMemoryFs::new(), big_config(), &ops);
    let disk = log.into_filesystem();

    let (faultfs, control) = FaultFs::new(disk);
    control.set_short_read(1);
    let log = Log::open(faultfs, ManualClock::new(), big_config()).unwrap();
    assert_eq!(
        log.flushed_offset(),
        Offset::new(n),
        "every durable record recovered"
    );
    assert_prefix(&log, n);
}

#[test]
fn recovery_fails_cleanly_under_an_injected_read_error() {
    // An injected read error during recovery surfaces as a clean StorageError, never a panic or
    // silent partial recovery (#151).
    let n = 6u64;
    let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
    let log = apply(InMemoryFs::new(), big_config(), &ops);
    let disk = log.into_filesystem();

    let (faultfs, control) = FaultFs::new(disk);
    control.set_fail_read(true);
    let err = Log::open(faultfs, ManualClock::new(), big_config()).unwrap_err();
    assert!(
        matches!(err, ironbus_storage::segment::StorageError::Io(_)),
        "an injected read error must surface as a clean IO error, got {err:?}"
    );
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => Just(Op::Append),
        1 => Just(Op::Sync),
    ]
}

proptest! {
    /// Power loss after an arbitrary workload, under either config, recovers exactly
    /// the durable prefix.
    #[test]
    fn power_loss_recovers_the_durable_prefix(
        ops in prop::collection::vec(op_strategy(), 0..40),
        roll in any::<bool>(),
    ) {
        let config = if roll { small_config() } else { big_config() };
        let log = apply(InMemoryFs::new(), config, &ops);
        let durable = log.flushed_offset().get();
        let appended = log.next_offset().get();
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();

        let log = Log::open(fs, ManualClock::new(), config).unwrap();
        let recovered = log.flushed_offset().get();
        prop_assert_eq!(recovered, durable);
        prop_assert!(recovered <= appended);
        let records = log.read_from(Offset::ZERO, usize::MAX).unwrap();
        prop_assert_eq!(records.len() as u64, recovered);
        // Assert the resilience invariants through the shared checkers (#120): the recovered
        // run is the longest valid prefix (I2) and every durable (acked) offset survived (I1).
        let i2 = check_longest_valid_prefix(&records);
        prop_assert!(i2.is_ok(), "{i2:?}");
        let acked: Vec<u64> = (0..durable).collect();
        let i1 = check_no_acked_loss(&records, &acked);
        prop_assert!(i1.is_ok(), "{i1:?}");
        for (i, record) in records.iter().enumerate() {
            let i = u64::try_from(i).unwrap();
            prop_assert_eq!(record.offset, Offset::new(i));
            prop_assert_eq!(record.seq, Seq::new(i));
            let expected = payload(i);
            prop_assert_eq!(record.payload.as_ref(), expected.as_slice());
        }
    }

    /// A single corrupted byte anywhere in the segment never panics or hangs: recovery
    /// loses the record with that byte and no other. In the segment header it costs nothing.
    #[test]
    fn arbitrary_byte_corruption_loses_one_record_at_most(
        n in 1u64..12,
        idx in any::<prop::sample::Index>(),
        xor in 1u8..=255,
    ) {
        let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
        let log = apply(InMemoryFs::new(), big_config(), &ops);
        let fs = log.into_filesystem();

        let file = fs.open(&segment_file_name(0)).unwrap();
        let mut bytes = file.snapshot();
        let pos = idx.index(bytes.len());
        bytes[pos] ^= xor;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();

        let log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
        let Some(in_records) = pos.checked_sub(SEGMENT_HEADER_LEN) else {
            assert_prefix(&log, n);
            return Ok(());
        };
        let frame = (bytes.len() - SEGMENT_HEADER_LEN) / usize::try_from(n).unwrap();
        let hit = (in_records / frame) as u64;
        if bytes.ends_with(&[0; 4]) {
            // This was the only byte that is not zero in the length at the end of the last record. Without
            // one, the record is no different from a write that a crash has cut off.
            prop_assert_eq!(hit, n - 1);
            prop_assert!(log.recovered_truncated_bytes() > 0);
            assert_prefix(&log, hit);
        } else {
            assert_only_lost(&log, hit, n);
        }
    }

    /// Power cut with a reordered / partial unsynced tail (#21 crash class): a real power
    /// loss may persist only SOME of the unsynced tail bytes, leaving a hole (a later append
    /// landed while an earlier one did not). Model it by zeroing an arbitrary span strictly
    /// inside the unsynced region, with the durable prefix left intact. Recovery must lose no
    /// acked record (I1: it recovers at least the durable prefix), every record that is missing
    /// must be reported as damaged (I2), and every survived record's payload is intact. The
    /// stronger guarantee over the all-or-nothing power-loss gate above: a partial tail is not
    /// just dropped wholesale, the hole costs only the records in it.
    #[test]
    fn power_cut_with_a_holed_unsynced_tail_loses_no_acked_record(
        durable in 1u64..10,
        unsynced in 1u64..10,
        at in any::<prop::sample::Index>(),
        hole_len in 1usize..8,
    ) {
        // Durable prefix: append `durable` records and sync them.
        let durable_ops: Vec<Op> = (0..durable).map(|_| Op::Append).chain([Op::Sync]).collect();
        let mut log = apply(InMemoryFs::new(), big_config(), &durable_ops);
        prop_assert_eq!(log.flushed_offset().get(), durable);
        let durable_len = log
            .filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .len()
            .unwrap();
        // The unsynced tail: append more WITHOUT syncing, then raise the visible head so the
        // tail bytes are IN the file but not durable (since #452 a buffered append alone leaves
        // nothing in the file; `flush_no_sync` is the relaxed-durability path that writes the
        // tail without an fdatasync, exactly the unsynced-but-written state this gate models).
        for i in durable..(durable + unsynced) {
            append_at(&mut log, i);
        }
        log.flush_no_sync().unwrap();
        let current_len = log
            .filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .len()
            .unwrap();
        prop_assert!(current_len > durable_len);
        let fs = log.into_filesystem();

        // Punch a zeroed hole strictly inside the unsynced region [durable_len, current_len),
        // so the durable prefix is untouched.
        let region = usize::try_from(current_len - durable_len).unwrap();
        let start = durable_len + u64::try_from(at.index(region)).unwrap();
        let end = (start + u64::try_from(hole_len).unwrap()).min(current_len);
        let file = fs.open(&segment_file_name(0)).unwrap();
        let mut bytes = file.snapshot();
        let (s_idx, e_idx) = (usize::try_from(start).unwrap(), usize::try_from(end).unwrap());
        for b in &mut bytes[s_idx..e_idx] {
            *b = 0;
        }
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();

        // Recover: the durable prefix survives, and so does what is behind the hole. If the hole
        // took the end of the last record, nothing tells whether that one was ever written to its
        // end, and it is cut off.
        let log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
        let recovered = log.flushed_offset().get();
        let appended = durable + unsynced;
        prop_assert!(recovered == appended || (recovered == appended - 1 && end + 8 >= current_len));
        let damaged = log.damaged();
        let frame = (current_len - SEGMENT_HEADER_LEN as u64) / appended;
        let record_at = |byte: u64| (byte - SEGMENT_HEADER_LEN as u64) / frame;
        for range in &damaged {
            prop_assert!(record_at(start) <= range.from && range.to <= record_at(end - 1) + 1);
        }
        let records = read_intact(&log).unwrap();
        check_only_damage_is_missing(&records, &damaged, recovered)
            .map_err(|v| TestCaseError::fail(v.to_string()))?;
        let acked: Vec<u64> = (0..durable).collect();
        check_no_acked_loss(&records, &acked).map_err(|v| TestCaseError::fail(v.to_string()))?;
        for record in &records {
            let expected = payload(record.offset.get());
            prop_assert_eq!(record.payload.as_ref(), expected.as_slice());
        }
    }
}

proptest! {
    /// A fatal fsync forced after an arbitrary clean prefix of an arbitrary workload (and
    /// asserted to actually freeze the writer, so the case is never vacuous), then a power
    /// loss, recovers exactly the prefix that was durable at the fault: no acknowledged
    /// record is lost, none is invented, and the recovered records are a valid monotone run.
    /// This sweeps the fsync-EIO crash class over many workloads and freeze points (the
    /// seeded sim lane), where the point gates above pin specific cases.
    #[test]
    fn a_sync_fault_at_any_point_loses_no_acked_record(
        ops in prop::collection::vec(op_strategy(), 0..40),
        roll in any::<bool>(),
        fault_after in 0usize..40,
    ) {
        let config = if roll { small_config() } else { big_config() };
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), config).unwrap();
        let mut next = 0u64;
        let k = fault_after.min(ops.len());

        // Phase 1: apply a clean prefix of the workload, establishing the durable mark.
        for op in &ops[..k] {
            match op {
                Op::Append => {
                    append_at(&mut log, next);
                    next += 1;
                }
                Op::Sync => log.sync().unwrap(),
            }
        }
        let durable_at_fault = log.flushed_offset().get();

        // Phase 2: arm a fatal fsync and FORCE it to fire with an explicit sync, so every
        // generated case actually exercises the freeze and the property never passes
        // vacuously (and a shrunk failure still exercises it). The freezing sync surfaces
        // WriterFrozen and the writer stays frozen for the rest.
        control.set_fail_sync(true);
        prop_assert!(
            matches!(
                log.sync(),
                Err(ironbus_storage::segment::StorageError::WriterFrozen)
            ),
            "the armed fsync must freeze the writer"
        );
        prop_assert!(!log.is_writable(), "the writer is frozen after the fatal fsync");
        // Any further ops on the frozen writer fail and cannot advance durability.
        for op in &ops[k..] {
            match op {
                Op::Append => {
                    let _ = log.append(&Append {
                        timestamp_ms: next,
                        flags: RecordFlags::EMPTY,
                        key: b"",
                        headers: b"",
                        payload: &payload(next),
                    });
                }
                Op::Sync => {
                    let _ = log.sync();
                }
            }
        }
        prop_assert_eq!(
            log.flushed_offset().get(),
            durable_at_fault,
            "a frozen writer makes no durable progress"
        );
        control.set_fail_sync(false);
        let appended = log.next_offset().get();

        // The crash drops every unsynced byte; reopen and check the invariant.
        let faultfs = log.into_filesystem();
        faultfs.inner().simulate_power_loss();
        let log = Log::open(faultfs, ManualClock::new(), config).unwrap();
        let recovered = log.flushed_offset().get();
        prop_assert!(
            recovered >= durable_at_fault,
            "lost an acked record: recovered {} < durable {}",
            recovered,
            durable_at_fault
        );
        prop_assert!(recovered <= appended, "invented a record beyond what was appended");
        prop_assert_eq!(recovered, durable_at_fault, "recovered exactly the durable prefix");
        let records = log.read_from(Offset::ZERO, usize::MAX).unwrap();
        prop_assert_eq!(records.len() as u64, recovered);
        for (i, record) in records.iter().enumerate() {
            let i = u64::try_from(i).unwrap();
            prop_assert_eq!(record.offset, Offset::new(i));
            prop_assert_eq!(record.seq, Seq::new(i));
            let expected = payload(i);
            prop_assert_eq!(record.payload.as_ref(), expected.as_slice());
        }
    }
}

/// One injected storage fault, chosen from the proptest seed so a failure replays exactly.
#[derive(Clone, Debug)]
enum Fault {
    /// Every `sync_data` / `sync_all` returns an injected error.
    FailSync,
    /// Every `write_all_at` fails cleanly without writing.
    FailWrite,
    /// Every `read_at` returns an injected error.
    FailRead,
    /// Every `read_at` returns at most this many bytes (a partial read), 1 or more.
    ShortRead(u64),
    /// The next `write_all_at` persists this many bytes then errors (a torn write).
    TornWrite(u64),
}

fn fault_strategy() -> impl Strategy<Value = Fault> {
    prop_oneof![
        Just(Fault::FailSync),
        Just(Fault::FailWrite),
        Just(Fault::FailRead),
        (1u64..8).prop_map(Fault::ShortRead),
        (0u64..16).prop_map(Fault::TornWrite),
    ]
}

fn arm_fault(control: &FaultControl, fault: &Fault) {
    match *fault {
        Fault::FailSync => control.set_fail_sync(true),
        Fault::FailWrite => control.set_fail_write(true),
        Fault::FailRead => control.set_fail_read(true),
        Fault::ShortRead(n) => control.set_short_read(n),
        Fault::TornWrite(n) => control.arm_torn_write(n),
    }
}

fn disarm_all(control: &FaultControl) {
    control.set_fail_sync(false);
    control.set_fail_write(false);
    control.set_fail_read(false);
    control.set_short_read(0);
}

proptest! {
    /// The seed-driven half of the fault-injection contract (#151): for an arbitrary workload
    /// and an arbitrary one of the five injected faults (fsync EIO, clean write failure, read
    /// error, short read, torn write), recovery under that fault must hold the resilience
    /// invariants. It must NEVER panic; it either recovers a valid prefix (I2) that preserves
    /// every durably acked record (I1), or fails closed with a typed error. A buggy recovery
    /// that lost an acked record, read past a torn tail, or panicked on an IO fault fails here.
    ///
    /// Coverage note: recovering a CLEAN image always READS, so the read faults (`FailRead`,
    /// `ShortRead`) fire on every case. The write and sync faults fire only when recovery itself
    /// writes or syncs, which a clean image seldom triggers (a truncation `sync_all` needs a torn
    /// tail; a roll-forward header write needs a sealed highest segment). Forcing those write
    /// paths under the write/sync/torn faults is the targeted follow-up #231; here those arms
    /// assert the invariant holds whether or not the fault triggers.
    #[test]
    fn recovery_under_an_arbitrary_seeded_fault_holds_the_invariants(
        ops in prop::collection::vec(op_strategy(), 0..30),
        roll in any::<bool>(),
        fault in fault_strategy(),
    ) {
        let config = if roll { small_config() } else { big_config() };
        let log = apply(InMemoryFs::new(), config, &ops);
        let durable = log.flushed_offset().get();
        let disk = log.into_filesystem();

        let (faultfs, control) = FaultFs::new(disk);
        arm_fault(&control, &fault);

        // Recover under the fault. Reaching past this call at all (no unwind) already proves
        // the no-panic invariant; an `Err` is the fail-closed outcome (a clean typed error),
        // which is acceptable. Only a successful recovery is held to the I1/I2 invariants.
        if let Ok(log) = Log::open(faultfs, ManualClock::new(), config) {
            // Recovery succeeded despite the fault. Disarm so the invariant check inspects the
            // recovered STATE, not reads taken under a still-armed fault.
            disarm_all(&control);
            let records = log.read_from(Offset::ZERO, usize::MAX).unwrap();
            // I2: the recovered run is a contiguous valid prefix from offset 0.
            check_longest_valid_prefix(&records).map_err(|v| TestCaseError::fail(v.to_string()))?;
            // I1: every durably acked offset survived (recovery may keep more, never less).
            let acked: Vec<u64> = (0..durable).collect();
            check_no_acked_loss(&records, &acked).map_err(|v| TestCaseError::fail(v.to_string()))?;
        }
    }
}

/// Seals the highest segment of `disk` and leaves no successor, modelling a crash between a
/// roll's seal and the creation of the next segment: the highest segment gains a footer and
/// recovery must roll forward (create, write, and sync a fresh segment header).
fn seal_highest_segment_with_no_successor(disk: &InMemoryFs, id: u64) {
    use ironbus_storage::segment::{SegmentReader, SegmentWriter};
    let name = segment_file_name(id);
    let scan = SegmentReader::open(disk.open(&name).unwrap())
        .unwrap()
        .scan_recovery()
        .unwrap();
    let file = disk.open(&name).unwrap();
    let writer = SegmentWriter::resume(
        file,
        scan.header,
        scan.valid_end,
        u32::try_from(scan.record_count).unwrap(),
        scan.last_seq,
        scan.max_timestamp_ms,
    );
    writer.seal().unwrap();
    disk.sync_dir().unwrap();
}

#[test]
fn recovery_fails_closed_when_a_fault_strikes_the_roll_forward() {
    use ironbus_storage::segment::StorageError;
    // A sealed highest segment with no successor forces recovery to roll forward, which creates,
    // writes, and syncs a fresh segment header. Each write-side fault on that path (a clean write
    // failure, a torn header write, a failed header fsync) must fail the recovery CLOSED with a
    // clean typed error, never a panic or a silent partial recovery (#231). The acked records in
    // the sealed segment are untouched on disk, so the broker simply refuses to start.
    // Anti-vacuity: the same construction WITHOUT a fault genuinely rolls forward (the highest
    // segment is sealed, so recovery creates segment 1), proving the faulted cases below really
    // exercise the roll-forward write path and do not error for an unrelated reason.
    {
        let log = apply(
            InMemoryFs::new(),
            big_config(),
            &[Op::Append, Op::Append, Op::Sync],
        );
        let disk = log.into_filesystem();
        seal_highest_segment_with_no_successor(&disk, 0);
        let log = Log::open(disk, ManualClock::new(), big_config()).unwrap();
        assert_eq!(
            log.active_segment_id(),
            1,
            "the sealed-highest state rolls forward to a fresh segment 1"
        );
        assert_eq!(
            log.next_offset(),
            Offset::new(2),
            "both records carried forward"
        );
    }

    for fault in [Fault::FailWrite, Fault::TornWrite(8), Fault::FailSync] {
        let log = apply(
            InMemoryFs::new(),
            big_config(),
            &[Op::Append, Op::Append, Op::Sync],
        );
        let disk = log.into_filesystem();
        seal_highest_segment_with_no_successor(&disk, 0);

        let (faultfs, control) = FaultFs::new(disk);
        arm_fault(&control, &fault);
        let err = Log::open(faultfs, ManualClock::new(), big_config()).unwrap_err();
        assert!(
            matches!(err, StorageError::Io(_)),
            "fault {fault:?} during roll-forward must fail closed cleanly, got {err:?}"
        );
    }
}

// --- Gap 3: the loss_bound assertion on the existing torn-tail / corruption boundaries ---------

#[test]
fn loss_bound_equals_the_discarded_suffix_after_a_torn_tail() {
    // The loss-bound contract (#55): after a torn tail is truncated, the LossReport's claimed
    // byte loss must equal the ACTUAL discarded suffix (durable length at recovery minus the bytes
    // recovery kept), not merely "some loss". Sweep the chop size so the claimed bound is checked
    // against several true discarded-suffix lengths, never a coincidental match.
    let n = 6u64;
    for chop in 1u64..=5 {
        let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
        let log = apply(InMemoryFs::new(), big_config(), &ops);
        let fs = log.into_filesystem();

        // Tear `chop` bytes off the last record and make the torn image DURABLE (a set_len shrink
        // is metadata that only sync_all persists), so the durable length at recovery is the torn
        // length and the discarded suffix is well defined.
        let file = fs.open(&segment_file_name(0)).unwrap();
        let full_len = file.len().unwrap();
        let torn_len = full_len - chop;
        file.set_len(torn_len).unwrap();
        file.sync_all().unwrap();
        let durable_image = fs.open(&segment_file_name(0)).unwrap().snapshot();
        assert_eq!(
            durable_image.len() as u64,
            torn_len,
            "the torn image is the durable image"
        );

        let log = Log::open(fs.clone(), ManualClock::new(), big_config()).unwrap();
        // The whole last record is dropped (its frame is no longer parseable), so the prefix is n-1.
        assert_eq!(log.flushed_offset(), Offset::new(n - 1));
        assert_prefix(&log, n - 1);
        // The claimed loss bound equals the discarded suffix (bounded at its last non-zero byte).
        assert_loss_bound_equals_discarded_suffix(&fs, 0, &durable_image, &log);
        assert!(
            log.loss_report().total_bytes_skipped() > 0,
            "a discarded torn frame head reports a non-empty claim"
        );
    }
}

#[test]
fn loss_bound_equals_the_damaged_record_after_body_corruption() {
    // The loss bound of a CORRUPT (not torn) record: the last record's body byte is flipped, so
    // recovery gives that record up, and the claimed loss must equal its frame. Nothing is cut off:
    // its bytes stay where they are, and the segment is finished behind them.
    let n = 6u64;
    let ops: Vec<Op> = (0..n).map(|_| Op::Append).chain([Op::Sync]).collect();
    let log = apply(InMemoryFs::new(), big_config(), &ops);
    let fs = log.into_filesystem();

    let file = fs.open(&segment_file_name(0)).unwrap();
    let mut bytes = file.snapshot();
    let frame = (bytes.len() - SEGMENT_HEADER_LEN) / usize::try_from(n).unwrap();
    // A byte in the LAST record's body (after its header), so the body CRC, not the header CRC,
    // rejects it: the corruption is durably written so the discarded suffix is well defined.
    let target =
        SEGMENT_HEADER_LEN + usize::try_from(n - 1).unwrap() * frame + RECORD_HEADER_LEN + 1;
    bytes[target] ^= 0xff;
    file.set_len(0).unwrap();
    file.write_all_at(&bytes, 0).unwrap();
    file.sync_all().unwrap();

    let log = Log::open(fs.clone(), ManualClock::new(), big_config()).unwrap();
    assert_only_lost(&log, n - 1, n);
    assert_eq!(log.recovered_truncated_bytes(), 0);
    let end = bytes.len() as u64;
    // The corruption fell in the record body, so the body-CRC reason is reported (not torn-tail).
    let reason = ReasonCode::CorruptRecordBody;
    let loss = LossEvent::span(0, end - frame as u64, end, 1, reason);
    assert_eq!(log.loss_report().events, [loss]);
    let kept = file.snapshot();
    assert_eq!(kept.len(), bytes.len() + SEGMENT_FOOTER_LEN);
    assert_eq!(kept[..bytes.len()], bytes);
}

// --- Gap 2: page-cache reorder/drop of the unsynced tail (only fsync'd bytes are durable) -------

#[test]
fn power_cut_with_reordered_unsynced_tail_recovers_a_consistent_prefix() {
    // The page-cache reorder/drop power-loss model (#164, #55): a real power cut guarantees only
    // that fsync'd bytes survive, so the unsynced tail may persist only as a STRICT prefix (the
    // rest dropped/reordered away). Across many seeds, recovery must still yield a consistent
    // monotonic prefix that loses no acked record, and the claimed loss bound must equal the actual
    // discarded suffix. The seed makes each case replay exactly.
    for seed in seeds(0..64) {
        let durable = 5u64;
        let unsynced = 4u64;
        // A durable, acked prefix...
        let durable_ops: Vec<Op> = (0..durable).map(|_| Op::Append).chain([Op::Sync]).collect();
        let mut log = apply(InMemoryFs::new(), big_config(), &durable_ops);
        assert_eq!(log.flushed_offset().get(), durable);
        let durable_active_len = log
            .filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .len()
            .unwrap();
        // ...then an UNSYNCED tail (more appends, no sync): these page-cache bytes are not durable.
        for i in durable..(durable + unsynced) {
            append_at(&mut log, i);
        }
        let appended = log.next_offset().get();
        let fs = log.into_filesystem();

        // The power cut keeps a seeded strict prefix of the unsynced surplus and drops the rest.
        let kept = fs.simulate_power_loss_reorder(&segment_file_name(0), seed);
        // Byte-state assertion (no false pass): the cut genuinely truncated the unsynced surplus,
        // never resurrected a durable byte and never kept the whole surplus.
        let after_len = fs.open(&segment_file_name(0)).unwrap().len().unwrap();
        assert_eq!(
            after_len,
            durable_active_len + kept,
            "the cut kept exactly the durable prefix + a strict unsynced prefix"
        );
        assert!(
            after_len >= durable_active_len,
            "the durable (acked) bytes always survive the cut"
        );
        // The post-cut durable image, for the loss-bound gate below (recovery truncates the file,
        // so the discarded suffix's bytes must be captured before the open).
        let after_image = fs.open(&segment_file_name(0)).unwrap().snapshot();

        // Recovery: the acked prefix survives, the reordered/dropped tail truncates at the first
        // incomplete record, and no acked record is lost.
        let log = Log::open(fs.clone(), ManualClock::new(), big_config()).unwrap();
        let recovered = log.flushed_offset().get();
        assert!(
            recovered >= durable,
            "seed {seed}: a reordered unsynced tail lost an acked record: recovered {recovered} < durable {durable}"
        );
        assert!(recovered <= appended, "seed {seed}: invented a record");
        assert_consistent_prefix(&log);
        // The acked prefix is intact through the shared invariant checker.
        let records = log.read_from(Offset::ZERO, usize::MAX).unwrap();
        let acked: Vec<u64> = (0..durable).collect();
        check_no_acked_loss(&records, &acked).unwrap();
        // The loss bound equals the discarded suffix of the active segment after the cut
        // (bounded at the suffix's last non-zero byte).
        assert_loss_bound_equals_discarded_suffix(&fs, 0, &after_image, &log);
    }
}

#[test]
fn power_cut_reorder_is_deterministic_across_two_independent_disks() {
    // Determinism is paramount (#55): the same seed and the same write history must produce a
    // byte-identical post-cut image and therefore byte-identical recovery on two independent disks.
    let build = || {
        let durable = 4u64;
        let durable_ops: Vec<Op> = (0..durable).map(|_| Op::Append).chain([Op::Sync]).collect();
        let mut log = apply(InMemoryFs::new(), big_config(), &durable_ops);
        for i in durable..(durable + 5) {
            append_at(&mut log, i);
        }
        log.into_filesystem()
    };
    let seed = 0x1234_5678_9abc_def0u64;
    let fs_a = build();
    let fs_b = build();
    let kept_a = fs_a.simulate_power_loss_reorder(&segment_file_name(0), seed);
    let kept_b = fs_b.simulate_power_loss_reorder(&segment_file_name(0), seed);
    assert_eq!(
        kept_a, kept_b,
        "the reorder cut keeps the same length for the same seed"
    );
    assert_eq!(
        fs_a.open(&segment_file_name(0)).unwrap().snapshot(),
        fs_b.open(&segment_file_name(0)).unwrap().snapshot(),
        "the post-cut byte image is identical for the same seed"
    );
    let recs_a = Log::open(fs_a, ManualClock::new(), big_config())
        .unwrap()
        .read_from(Offset::ZERO, usize::MAX)
        .unwrap();
    let recs_b = Log::open(fs_b, ManualClock::new(), big_config())
        .unwrap()
        .read_from(Offset::ZERO, usize::MAX)
        .unwrap();
    check_pure_recovery(&recs_a, &recs_b).unwrap();
}

// --- Gap 1: the rename-boundary analogue (the sync_dir directory-publish of a seal / roll) ------

#[test]
fn crash_before_the_directory_publish_of_a_fresh_segment_recovers_an_empty_log() {
    // The first segment's directory entry is published by the `sync_dir` at the end of the fresh
    // `Log::open`. A crash injected BEFORE that publish (the create's `sync_dir` faults) leaves the
    // segment file un-published, so a power loss drops it and recovery starts a clean empty log
    // (no acked record existed yet). This is the create-side rename-boundary, BEFORE the publish.
    let disk = InMemoryFs::new();
    let (faultfs, control) = FaultFs::new(disk.clone());
    control.set_fail_sync_dir(true);
    // The fresh open creates segment 0, syncs its header, then `sync_dir`s its entry: the publish
    // faults, so open fails closed (a clean error, no panic).
    let err = Log::open(faultfs, ManualClock::new(), big_config());
    assert!(
        err.is_err(),
        "a faulted directory publish fails the open closed"
    );
    assert_eq!(
        control.sync_dir_count(),
        1,
        "the directory-publish boundary was actually reached"
    );
    // Byte-state assertion (no false pass): segment 0's file was created in the live image but its
    // directory entry was never published, so it is NOT durable.
    assert!(
        disk.exists(&segment_file_name(0)).unwrap(),
        "the create reached the live image"
    );

    // Model the crash that accompanies the failed publish: the un-published entry vanishes.
    disk.simulate_power_loss();
    assert!(
        !disk.exists(&segment_file_name(0)).unwrap(),
        "the un-published segment was dropped by the power loss"
    );

    // A clean reopen on the post-crash disk yields a fresh empty log (offset 0, no records), and it
    // republishes segment 0 cleanly.
    let log = Log::open(disk, ManualClock::new(), big_config()).unwrap();
    assert_eq!(log.flushed_offset(), Offset::new(0));
    assert_prefix(&log, 0);
}

/// Kills a broker at every step of creating its data directory and a stream in it. `crash` is what happens to
/// the disk then. The next start must always get over it.
fn check_interrupted_creation<F: Filesystem + Clone>(
    disk: impl Fn() -> F,
    crash: impl Fn(&F, u64),
) {
    let config = LogConfig {
        max_segment_bytes: 10_000,
        ..LogConfig::default()
    };
    let orders = StreamId::named("orders").unwrap();
    for step in 0..100 {
        let fs = disk();
        let (faulty, control) = FaultFs::new(fs.clone());
        control.stop_after(step);
        let created = StreamSet::open(&faulty, ManualClock::new(), config)
            .and_then(|(mut streams, _)| streams.declare(&orders));
        crash(&fs, step);

        for restart in 0..2 {
            let (mut streams, _) = StreamSet::open(&fs, ManualClock::new(), config)
                .unwrap_or_else(|e| panic!("killed at step {step}: {e}"));
            streams.declare(&orders).unwrap();
            for stream in [&StreamId::default_stream(), &orders] {
                let log = streams.get_mut(stream).unwrap();
                assert_prefix(log, restart);
                append_at(log, restart);
                log.sync().unwrap();
            }
        }
        if created.is_ok() {
            assert!(step > 10, "{step} steps are too few");
            return;
        }
    }
    panic!("creating a stream takes too many steps");
}

/// The same with a stream of several partitions. Only the names of their directories tell how many it has.
fn check_interrupted_partitions<F: Filesystem + Clone>(disk: impl Fn() -> F, crash: impl Fn(&F)) {
    let config = LogConfig {
        max_segment_bytes: 10_000,
        ..LogConfig::default()
    };
    let count = PartitionCount::new(3).unwrap();
    for step in 0..100 {
        let fs = disk();
        let (faulty, control) = FaultFs::new(fs.clone());
        control.stop_after(step);
        let created = PartitionedStream::open(&faulty, ManualClock::new(), config, count);
        crash(&fs);

        // Either there is nothing yet, or it has all of them.
        let found = partition_count_in(&fs).unwrap();
        let is_right = [None, Some(count)].contains(&found);
        assert!(is_right, "killed at step {step}: {found:?}");
        for _restart in 0..2 {
            let (stream, _) = PartitionedStream::open(&fs, ManualClock::new(), config, count)
                .unwrap_or_else(|e| panic!("killed at step {step}: {e}"));
            assert_eq!(stream.count(), count);
            assert_eq!(partition_count_in(&fs).unwrap(), Some(count));
        }
        if created.is_ok() {
            assert!(step > 10, "{step} steps are too few");
            return;
        }
    }
    panic!("creating a stream takes too many steps");
}

/// If one partition cannot be created, the others must not stay. Otherwise, the next start would find a stream with
/// all of them, even if it was created with another number of partitions in the meantime.
fn check_failed_partitions<F: Filesystem + Clone>(
    disk: impl Fn() -> F,
    crash: impl Fn(&F),
    count: u32,
) {
    let config = LogConfig::default();
    let [count, later] = [count, 2].map(|count| PartitionCount::new(count).unwrap());
    let mut failures = 0;
    for step in 1..200 {
        let fs = disk();
        // The index is too high for a partition, so this does not count, and it must stay.
        let other = fs.subdir("p-00001000").unwrap();
        other.create_new("file").unwrap();
        other.sync_dir().unwrap();

        let (faulty, control) = FaultFs::new(fs.clone());
        control.fail_change_on(step);
        let created = PartitionedStream::open(&faulty, ManualClock::new(), config, count);
        if control.is_failure_pending() {
            assert!(created.is_ok());
            assert!(
                failures > 3 * count.get(),
                "{failures} failures are too few"
            );
            return;
        }
        if created.is_ok() {
            continue; // It gets along without this step.
        }
        failures += 1;
        crash(&fs);
        assert_eq!(partition_count_in(&fs).unwrap(), None, "step {step}");
        assert_eq!(fs.list_subdirs().unwrap(), ["p-00001000"]);
        assert_eq!(other.list().unwrap(), ["file"]);
        let (stream, _) = PartitionedStream::open(&fs, ManualClock::new(), config, later).unwrap();
        assert_eq!(stream.count(), later);
        assert_eq!(partition_count_in(&fs).unwrap(), Some(later));
    }
    panic!("creating a stream takes too many steps");
}

/// The operator must learn about all damaged partitions at once, so the first one does not end the search.
#[test]
fn partitions_are_tried_although_one_is_damaged() {
    let fs = InMemoryFs::new();
    let config = LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap();
    let count = PartitionCount::new(64).unwrap();
    let (mut stream, _) = PartitionedStream::open(&fs, ManualClock::new(), config, count).unwrap();
    let log = stream.partition_mut(PartitionIndex::new(0)).unwrap();
    for i in 0..6 {
        append_at(log, i);
    }
    log.sync().unwrap();
    assert!(log.active_segment_id() > 0);
    drop(stream);
    let partition = fs.subdir("p-00000000").unwrap();
    let finished = partition.open(&segment_file_name(0)).unwrap();
    let first_record = SEGMENT_HEADER_LEN as u64;
    finished.write_all_at(b"damage", first_record).unwrap();

    let (faulty, control) = FaultFs::new(fs);
    match PartitionedStream::open(&faulty, ManualClock::new(), config, count) {
        Ok(_) => panic!("the damage was not found"),
        Err(error) => assert!(error.is_damage(), "{error}"),
    }
    // Each of them has at least one file.
    let opened = control.open_count();
    assert!(opened >= u64::from(count.get()), "{opened} files");
}

/// Removing the partitions can fail, or a crash can interrupt it. Then what is left must tell the right number.
#[test]
fn partitions_that_cannot_be_removed_tell_their_number() {
    let config = LogConfig::default();
    let count = PartitionCount::new(4).unwrap();
    let mut were_left = 0;
    for step in 1..60 {
        for later in 0..60 {
            for is_power_loss in [false, true] {
                let fs = InMemoryFs::new();
                let (faulty, control) = FaultFs::new(fs.clone());
                control.fail_change_on(step);
                control.stop_after(step + later);
                let created = PartitionedStream::open(&faulty, ManualClock::new(), config, count);
                if is_power_loss {
                    fs.simulate_power_loss();
                }
                let found = partition_count_in(&fs).unwrap();
                let is_right = [None, Some(count)].contains(&found);
                assert!(is_right, "stopped {later} steps after {step}: {found:?}");
                if created.is_err() && found.is_some() {
                    were_left += 1;
                }
                let (stream, _) =
                    PartitionedStream::open(&fs, ManualClock::new(), config, count).unwrap();
                assert_eq!(stream.count(), count);
            }
        }
    }
    assert!(were_left > 100, "{were_left} are too few");
}

/// What a failed creation leaves behind is removed. A stream that exists must stay, whatever keeps it from being
/// opened.
#[test]
fn a_failure_to_open_partitions_removes_nothing() {
    let config = LogConfig::default();
    let count = PartitionCount::new(3).unwrap();
    let kinds: [fn(&FaultControl, u64); 3] = [
        FaultControl::fail_open_on,
        FaultControl::fail_read_on,
        FaultControl::fail_change_on,
    ];
    let mut failures = 0;
    for fail_on in kinds {
        for step in 1..100 {
            let fs = InMemoryFs::new();
            let (mut stream, _) =
                PartitionedStream::open(&fs, ManualClock::new(), config, count).unwrap();
            for index in 0..count.get() {
                let log = stream.partition_mut(PartitionIndex::new(index)).unwrap();
                append_at(log, 0);
                log.sync().unwrap();
            }
            drop(stream);

            let (faulty, control) = FaultFs::new(fs.clone());
            fail_on(&control, step);
            let opened = PartitionedStream::open(&faulty, ManualClock::new(), config, count);
            failures += u32::from(opened.is_err());
            drop(opened);
            let (stream, _) =
                PartitionedStream::open(&fs, ManualClock::new(), config, count).unwrap();
            for index in 0..count.get() {
                assert_prefix(stream.partition(PartitionIndex::new(index)).unwrap(), 1);
            }
            if control.is_failure_pending() {
                break;
            }
        }
    }
    assert!(failures > 5, "{failures} failures are too few");
}

#[test]
fn a_crash_while_partitions_are_created_does_not_change_their_number() {
    check_interrupted_partitions(InMemoryFs::new, |_| ());
    check_interrupted_partitions(InMemoryFs::new, InMemoryFs::simulate_power_loss);
}

#[test]
fn a_failed_creation_of_partitions_leaves_nothing_behind() {
    // More than are created at the same time.
    check_failed_partitions(InMemoryFs::new, |_| (), 12);
    check_failed_partitions(InMemoryFs::new, InMemoryFs::simulate_power_loss, 12);
}

#[test]
fn a_crash_while_a_log_is_created_does_not_keep_the_broker_from_starting() {
    let first = segment_file_name(0);
    check_interrupted_creation(InMemoryFs::new, |fs, step| {
        // If space were reserved before the header is on the disk, a power loss could leave nothing but zeros.
        if let Ok(file) = fs.open(&first) {
            let is_safe = file.preallocated_to() == 0 || file.durable_snapshot().len() == 64;
            assert!(is_safe, "killed at step {step}");
        }
    });
    check_interrupted_creation(InMemoryFs::new, |fs, _| fs.simulate_power_loss());
    check_interrupted_creation(InMemoryFs::new, |fs, step| {
        let _ = fs.simulate_power_loss_reorder(&first, step);
    });
}

/// The same with real files, which get their full length long before there is something in them.
#[cfg(unix)]
#[test]
#[cfg_attr(miri, ignore = "opens real files")]
fn a_crash_while_real_files_are_created_does_not_keep_the_broker_from_starting() {
    use ironbus_storage::fs::StdFs;
    use ironbus_storage::substrate::ResolvedIoMode;
    use std::cell::RefCell;

    for io_mode in [ResolvedIoMode::Buffered, ResolvedIoMode::Direct] {
        let dirs = RefCell::new(Vec::new());
        let disk = || {
            let dir = tempfile::tempdir().unwrap();
            let fs = StdFs::with_io_mode(dir.path().to_path_buf(), io_mode);
            dirs.borrow_mut().push(dir);
            fs
        };
        check_interrupted_creation(disk, |_, _| ());
        check_interrupted_partitions(disk, |_| ());
        check_failed_partitions(disk, |_| (), 3);
    }
}

/// Earlier versions reserved the space before they wrote the header. What they left behind after a crash looks
/// like a segment that was wiped, so somebody has to say that nothing was in it.
#[test]
fn a_first_segment_of_zeros_is_replaced_only_on_request() {
    let first = segment_file_name(0);
    let accept = LogConfig::default().with_damaged_segments(DamagedSegments::Accept);
    for (id, len, is_replaced, is_replaced_on_request) in [
        (0, 0, true, true),
        (0, 40, true, true),
        (0, 64, true, true),
        (0, 65, false, true),
        (0, 5_000, false, true),
        // The segments before it are missing.
        (1, 0, false, false),
        (1, 5_000, false, false),
    ] {
        for (config, is_replaced) in [
            (LogConfig::default(), is_replaced),
            (accept, is_replaced_on_request),
        ] {
            let fs = InMemoryFs::new();
            let file = fs.create_new(&segment_file_name(id)).unwrap();
            file.set_len(len).unwrap();
            let log = Log::open(fs.clone(), ManualClock::new(), config);
            assert_eq!(log.is_ok(), is_replaced, "segment {id} with {len} bytes");
            match log {
                Ok(log) => {
                    assert_prefix(&log, 0);
                    assert_eq!(log.loss_report().data_loss_bytes(), 0);
                }
                Err(error) => {
                    let is_blank = matches!(error, StorageError::BlankLog);
                    assert_eq!(is_blank, id == 0, "{error}");
                    assert_eq!(file.len().unwrap(), len);
                }
            }
        }
    }

    // A single byte that is not zero may be left of a record.
    let fs = InMemoryFs::new();
    let file = fs.create_new(&first).unwrap();
    file.set_len(5_000).unwrap();
    file.write_all_at(&[1], 4_000).unwrap();
    let error = Log::open(fs, ManualClock::new(), accept).unwrap_err();
    let is_header = matches!(error, StorageError::SegmentHeader { segment_id: 0, .. });
    assert!(is_header, "{error}");
}

#[test]
fn crash_before_and_after_the_roll_directory_publish_recovers_a_consistent_prefix() {
    // A roll's publish boundary (#55 rename analogue): `roll` seals the old segment (durable
    // footer) and then creates + header-syncs + `sync_dir`-publishes the NEW segment. We stop the
    // process immediately BEFORE that publish (the `sync_dir` faults, freezing the writer) and,
    // separately, immediately AFTER it (a clean roll, then a power loss), and assert recovery
    // yields the same consistent acked prefix at BOTH points.
    let durable = 4u64;

    // --- BEFORE the publish: the roll's sync_dir faults. ---
    {
        let (faultfs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(faultfs, ManualClock::new(), small_config()).unwrap();
        for i in 0..durable {
            append_at(&mut log, i);
            log.sync().unwrap();
        }
        let acked = log.flushed_offset().get();
        assert_eq!(acked, durable);
        let publishes_before = control.sync_dir_count();

        // Arm the directory-publish fault, then append until a roll fires: the roll seals the old
        // segment, creates the new one, and its `sync_dir` publish faults, freezing the writer.
        control.set_fail_sync_dir(true);
        let mut froze = false;
        for i in durable..durable + 80 {
            match log.append(&Append {
                timestamp_ms: i,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &payload(i),
            }) {
                Ok(_) => {}
                Err(ironbus_storage::segment::StorageError::WriterFrozen) => {
                    froze = true;
                    break;
                }
                Err(other) => panic!("a roll whose publish faults must be fatal, got {other:?}"),
            }
        }
        assert!(
            froze,
            "the roll's directory publish should have frozen the writer"
        );
        assert!(
            control.sync_dir_count() > publishes_before,
            "the directory-publish boundary was genuinely reached during the roll"
        );
        assert_eq!(
            log.flushed_offset().get(),
            acked,
            "the durable mark never advanced past the acked prefix when the publish faulted"
        );

        // Crash: the new segment's directory entry was never published, so it vanishes; the sealed
        // old segment survives and recovery rolls forward from it. The acked prefix is intact.
        control.set_fail_sync_dir(false);
        let faultfs = log.into_filesystem();
        faultfs.inner().simulate_power_loss();
        let log = Log::open(faultfs, ManualClock::new(), small_config()).unwrap();
        assert!(
            log.flushed_offset().get() >= acked,
            "the before-publish crash lost an acked record"
        );
        assert_consistent_prefix(&log);
    }

    // --- AFTER the publish: a clean roll, then a power loss. ---
    {
        let mut log = apply(
            InMemoryFs::new(),
            small_config(),
            &(0..durable)
                .flat_map(|_| [Op::Append, Op::Sync])
                .collect::<Vec<_>>(),
        );
        let acked = log.flushed_offset().get();
        assert_eq!(acked, durable);
        // Drive enough appends to roll at least once (the publish of the new segment succeeds), then
        // sync so the rolled state is fully durable.
        let before_segments = log.segment_count();
        for i in durable..durable + 80 {
            append_at(&mut log, i);
            if log.segment_count() > before_segments {
                break;
            }
        }
        assert!(
            log.segment_count() > before_segments,
            "a roll actually happened"
        );
        log.sync().unwrap();
        let acked_after_roll = log.flushed_offset().get();
        // A power loss AFTER the publish: every durable byte (including the published new segment
        // entry) survives, so recovery recovers the full synced prefix, monotone and intact.
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();
        let log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(
            log.flushed_offset().get(),
            acked_after_roll,
            "the after-publish crash recovers exactly the synced prefix"
        );
        assert_consistent_prefix(&log);
    }
}

#[test]
fn a_power_loss_checksum_flip_corrupts_a_record_and_recovery_reports_it() {
    // The arming CHECKSUM-FLIP injector (#118) drives a power-loss test that the prior STATIC
    // bit-flip corpus could only model offline: we arm a one-shot flip at a byte inside the LAST
    // record's body, write+sync that record (so the corrupt-but-COMPLETE frame is durable on disk),
    // then crash and reopen. Recovery must DETECT the body-checksum mismatch, give up the
    // corrupt record, and REPORT it as a `CorruptRecordBody` loss event. This proves the
    // injector genuinely corrupts and that recovery surfaces the loss rather than silently serving a
    // bad record.
    let durable = 5u64;
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let mut log = Log::open(fs, ManualClock::new(), big_config()).unwrap();
    // A clean, durable prefix of `durable` records.
    for i in 0..durable {
        append_at(&mut log, i);
    }
    log.sync().unwrap();
    let clean_prefix = log.flushed_offset().get();
    assert_eq!(clean_prefix, durable, "the clean prefix is fully durable");

    // The active segment's write position is where the NEXT record's frame begins. With a single
    // segment and no roll (big_config), the durable record bytes are exactly `write_pos minus the
    // segment header`, so the next frame starts at `SEGMENT_HEADER_LEN + durable_record_bytes`. A
    // byte inside its BODY is `frame_start + RECORD_HEADER_LEN` (just past the record header), so the
    // flip corrupts the body/trailer checksum (a `CorruptRecordBody`), not the header.
    let frame_start = SEGMENT_HEADER_LEN as u64 + log.durable_record_bytes();
    let body_byte = frame_start + RECORD_HEADER_LEN as u64;
    control.arm_checksum_flip(body_byte);

    // Append the to-be-corrupted record: the covering write persists a bit-flipped byte and SUCCEEDS,
    // so a complete-but-corrupt frame lands; the sync makes it durable on disk.
    append_at(&mut log, durable);
    log.sync().unwrap();
    assert_eq!(
        control.checksum_flip_count(),
        1,
        "the flip fired on the corrupting record's write (no false pass)"
    );

    // Crash and reopen: recovery walks the segment, decodes records, and finds the corrupt frame.
    let faultfs = log.into_filesystem();
    faultfs.inner().simulate_power_loss();
    let recovered = Log::open(faultfs, ManualClock::new(), big_config()).unwrap();

    // The clean records are there; the corrupt record is not, and keeps its offset.
    assert_only_lost(&recovered, clean_prefix, clean_prefix + 1);

    // Recovery REPORTS the corruption as a CorruptRecordBody loss event (a real data-loss reason, not
    // a torn tail), so the loss is never silent.
    let report = recovered.loss_report();
    assert_eq!(
        report.records_lost_for(ReasonCode::CorruptRecordBody),
        1,
        "recovery must report the CorruptRecordBody record, got report {report:?}"
    );
    assert!(
        report.bytes_skipped_for(ReasonCode::CorruptRecordBody) > 0,
        "the corrupt-body loss must carry a non-zero byte span"
    );
    // A flipped body is REAL data loss (not an excluded torn tail), so the data-loss total is non-zero.
    assert!(
        report.data_loss_bytes() > 0,
        "a checksum-flipped record is real data loss, not an excluded torn tail"
    );
}
