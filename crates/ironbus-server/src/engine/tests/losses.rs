// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what the counters say about messages that were lost when logs were opened.

use super::consumer::damage_first_message;
use super::*;
use ironbus_storage::loss::{LossAggregate, LossEvent, LossReport, ReasonCode};
use ironbus_storage::naming::segment_ids;

type Fs = InMemoryFs;

fn start(fs: &Fs, config: &EngineConfig) -> TestEngine<Fs> {
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config.clone()).unwrap()
}

/// The records and bytes that were lost since the data directory was created.
fn lost(e: &TestEngine<Fs>) -> (u64, u64) {
    let counters = e.counters();
    (counters.records_skipped, counters.bytes_skipped)
}

fn repairs(e: &TestEngine<Fs>, artifact: RecoveryArtifact) -> u64 {
    e.counters().recovery.corruption_repairs_by_artifact[artifact.index()]
}

fn runs(e: &TestEngine<Fs>, outcome: RecoveryOutcome) -> u64 {
    e.counters().recovery.runs_by_outcome[outcome.index()]
}

/// Every start adds what it has found, whichever log it is in, and saves it at once. So a broker that is killed right after its
/// start does not forget it, and none finds it again.
#[test]
fn losses_in_every_log_add_up() {
    for kind in kinds::<Fs>() {
        let name = kind.name;
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(64, 5)
        };
        let fs = Fs::new();
        let mut e = start(&fs, &config);
        (kind.declare)(&mut e).unwrap();
        let mut expected = (0, 0);
        for round in 1..=4 {
            for number in 0..4 {
                kind.publish(&mut e, number).unwrap();
            }
            let (_, start_of_last) = newest_segment(&kind, &e);
            kind.publish(&mut e, 4).unwrap();
            let (segment, end) = newest_segment(&kind, &e);
            let offset = kind.log(&e).next_offset();
            drop(e);
            let is_damaged = round % 2 == 0;
            if is_damaged {
                // The payload of the message before the last one.
                segment
                    .write_all_at(&[0xff; 4], start_of_last - 12)
                    .unwrap();
            } else {
                segment.set_len(end - 3).unwrap();
            }
            segment.sync_all().unwrap();

            e = start(&fs, &config);
            let found = *e.recovery_loss();
            let report = kind.log(&e).loss_report();
            assert_eq!(found, report.aggregate(), "{name}, {round}");
            assert_eq!(report.events.len(), 1, "{name}, {round}: {report:?}");
            // The shared log ends where it is damaged, because nobody knows the position of a later message in its stream.
            let is_shared = kind.storage_mode == StorageMode::SharedWal;
            let records = if is_damaged && is_shared { 2 } else { 1 };
            assert_eq!(
                found.total_records_lost_estimate, records,
                "{name}, {round}"
            );
            assert!(found.total_bytes_skipped > 0, "{name}, {round}");
            assert_eq!(found.data_loss_bytes > 0, is_damaged, "{name}, {round}");
            expected.0 += found.total_records_lost_estimate;
            expected.1 += found.total_bytes_skipped;
            assert_eq!(lost(&e), expected, "{name}, {round}");
            let is_default = kind.stream.is_empty();
            let last = if is_default { offset.get() - 1 } else { 0 };
            assert_eq!(e.counters().last_skip_offset, last, "{name}, {round}");

            drop(e);
            fs.simulate_power_loss();
            e = start(&fs, &config);
            let nothing = LossAggregate::default();
            assert_eq!(*e.recovery_loss(), nothing, "{name}, {round}");
            assert_eq!(lost(&e), expected, "{name}, {round}");
            let counters = e.counters();
            let found = (
                counters.recovery.torn_tail_repairs,
                repairs(&e, RecoveryArtifact::Segment),
                counters.counter_checkpoint_repairs,
            );
            let damaged = round / 2;
            assert_eq!(found, (round - damaged, damaged, round), "{name}, {round}");
        }
        assert_eq!(runs(&e, RecoveryOutcome::TornTailTruncated), 2, "{name}");
        assert_eq!(runs(&e, RecoveryOutcome::Quarantined), 2, "{name}");
    }
}

/// A stream that was closed to make room for others can have been damaged when it is opened again.
#[test]
fn losses_in_a_stream_that_is_opened_again_are_counted() {
    let fs = Fs::new();
    let config = EngineConfig {
        max_open_streams: 1,
        // The second delivery is one too many.
        ..config(25, 1)
    };
    let mut e = start(&fs, &config);
    let dir = |name| {
        let streams = fs.subdir(STREAMS_SUBDIR).unwrap();
        streams.subdir(&stream_subdir_name(name)).unwrap()
    };
    let bury = |e: &mut TestEngine<Fs>| {
        assert!(matches!(poll_a(e), Poll::Message(_)));
        e.log.clock_clone().advance_monotonic_nanos(1_000);
        assert!(matches!(poll_a(e), Poll::Parked { .. }));
    };
    for _ in 0..3 {
        publish_to(&mut e, "a", b"");
    }
    bury(&mut e);
    close_a(&mut e);
    assert_eq!(*e.recovery_loss(), LossAggregate::default());

    let log = dir("a");
    let newest = *segment_ids(&log).unwrap().last().unwrap();
    let segment = log.open(&segment_file_name(newest)).unwrap();
    segment.set_len(segment.len().unwrap() - 3).unwrap();
    damage_first_message(&log.subdir(DLQ_SUBDIR).unwrap());
    publish_to(&mut e, "a", b"");
    let found = *e.recovery_loss();
    assert_eq!(found.total_records_lost_estimate, 1);
    assert_eq!(found.data_loss_bytes, 0);
    assert_eq!(e.counters().recovery.torn_tail_repairs, 1);

    // The dead letters are opened when the next one comes.
    assert_eq!(repairs(&e, RecoveryArtifact::Dlq), 0);
    bury(&mut e);
    let found = *e.recovery_loss();
    assert_eq!(found.total_records_lost_estimate, 2);
    assert!(found.data_loss_bytes > 0);
    assert_eq!(repairs(&e, RecoveryArtifact::Dlq), 1);
    let expected = (2, found.total_bytes_skipped);
    assert_eq!(lost(&e), expected);
    drop(e);
    fs.simulate_power_loss();
    let e = start(&fs, &config);
    assert_eq!(lost(&e), expected);
    assert_eq!(*e.recovery_loss(), LossAggregate::default());
}

#[test]
fn losses_in_dead_letters_and_transactions_are_counted() {
    let fs = Fs::new();
    let config = config(25, 1);
    let mut e = start(&fs, &config);
    publish_to(&mut e, "", b"");
    assert!(matches!(e.poll(0).unwrap(), Poll::Message(_)));
    assert!(matches!(e.poll(1_000).unwrap(), Poll::Parked { .. }));
    let message = txn_half(b"half");
    e.txn_prepare(b"id", "", &message, b"group").unwrap();
    drop(e);
    damage_first_message(&fs.subdir(DLQ_SUBDIR).unwrap());
    let segment = fs.subdir("txn").unwrap().open(&segment_file_name(0));
    let segment = segment.unwrap();
    segment.set_len(segment.len().unwrap() - 3).unwrap();

    let e = start(&fs, &config);
    assert_eq!(e.recovery_loss().total_records_lost_estimate, 2);
    assert_eq!(repairs(&e, RecoveryArtifact::Dlq), 1);
    assert_eq!(repairs(&e, RecoveryArtifact::Segment), 0);
    assert_eq!(e.counters().recovery.torn_tail_repairs, 1);
    assert_eq!(runs(&e, RecoveryOutcome::Quarantined), 1);
}

fn report(events: &[LossEvent]) -> LossReport {
    LossReport {
        events: events.to_vec(),
        ..LossReport::new()
    }
}

/// The outcome of a start is the worst thing that it has found.
#[test]
fn a_start_is_counted_by_its_worst_loss() {
    let outcome = |losses: &[&LossReport], undecodable| {
        let losses = losses
            .iter()
            .map(|&report| (RecoveryArtifact::Segment, report));
        let mut counters = Counters::default();
        counters.count_start(&losses.collect::<Vec<_>>(), None, undecodable);
        let runs = counters.recovery.runs_by_outcome;
        assert_eq!(runs.iter().sum::<u64>(), 1);
        RecoveryOutcome::ALL[runs.iter().position(|&runs| runs == 1).unwrap()]
    };
    let nothing = report(&[]);
    let torn = report(&[LossEvent::span(0, 16, 64, 1, ReasonCode::TornTail)]);
    let damaged = report(&[LossEvent::span(1, 0, 99, 2, ReasonCode::CorruptRecordBody)]);
    // A file that was cut off: no byte in it was skipped, but its records are gone.
    let cut = report(&[LossEvent::span(1, 64, 64, 3, ReasonCode::CorruptRecordBody)]);
    assert_eq!(outcome(&[&nothing, &nothing], 0), RecoveryOutcome::Clean);
    let only_torn = outcome(&[&nothing, &torn], 0);
    assert_eq!(only_torn, RecoveryOutcome::TornTailTruncated);
    let both = outcome(&[&damaged, &torn], 0);
    assert_eq!(both, RecoveryOutcome::Quarantined);
    assert_eq!(outcome(&[&cut], 0), RecoveryOutcome::Quarantined);
    assert_eq!(outcome(&[&damaged], 3), RecoveryOutcome::DataLoss);
    assert_eq!(outcome(&[&nothing], 3), RecoveryOutcome::DataLoss);
}

#[test]
fn a_start_adds_to_what_was_lost_before() {
    let mut counters = Counters {
        records_skipped: 100,
        bytes_skipped: 10,
        last_skip_offset: 7,
        ..Counters::default()
    };
    // An empty segment with a damaged header was created again: nothing is lost, but it is worth saving.
    let header = LossEvent::span(1, 0, 0, 0, ReasonCode::CorruptSegmentHeader);
    let torn = LossEvent::span(0, 16, 64, 1, ReasonCode::TornTail);
    let damaged = LossEvent::span(1, 0, 99, 2, ReasonCode::CorruptRecordBody);
    // What was found and where the last loss ends; then all records, all bytes, the end, and the starts with a loss.
    for (events, end, expected) in [
        (&[][..], None, (100, 10, 7, 0)),
        (&[torn], Some(6), (101, 58, 7, 1)),
        (&[damaged, torn], Some(9), (104, 205, 9, 2)),
        (&[header], None, (104, 205, 9, 2)),
    ] {
        let losses = [(RecoveryArtifact::Segment, &report(events))];
        let has_lost = counters.count_start(&losses, end.map(Offset::new), 0);
        assert_eq!(has_lost, !events.is_empty());
        let found = (
            counters.records_skipped,
            counters.bytes_skipped,
            counters.last_skip_offset,
            counters.counter_checkpoint_repairs,
        );
        assert_eq!(found, expected);
    }
}

/// The counters are only for observation, so the broker starts without them if their file is damaged.
#[test]
fn damaged_counters_do_not_keep_the_broker_from_starting() {
    let fs = Fs::new();
    let mut e = start(&fs, &config(10, 5));
    publish_to(&mut e, "", b"");
    e.checkpoint_all_groups().unwrap();
    assert_eq!(e.counters().produced, 1);
    drop(e);
    let file = fs.open(COUNTERS_CHECKPOINT).unwrap();
    for byte in 0..file.len().unwrap() {
        file.write_all_at(&[0xff], byte).unwrap();
    }
    let e = start(&fs, &config(10, 5));
    assert_eq!(e.counters().produced, 0);
    assert_eq!(lost(&e), (0, 0));
}
