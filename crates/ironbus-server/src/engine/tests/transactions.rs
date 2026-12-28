// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for transactions. Those about commits that a crash has interrupted are in the module `numbered`.

use super::*;
use ironbus_core::delay::{encode_delay_headers, Delay, DUE_HEADER_MAGIC};
use ironbus_core::txn::{TxnConfig, TxnError, TxnOutcome, DEFAULT_TXN_TIMEOUT_MS};
use ironbus_proto::message::TxnCheckDecision::{Commit, Rollback, Unknown};

type Fs = InMemoryFs;

/// The producers that are asked about a transaction.
const GROUP: &[u8] = b"group";

/// The first question comes after this time, the others each after half of that.
const FIRST_QUESTION_MS: u64 = 30_000;

fn start<F: Filesystem + Clone>(fs: &F, config: &EngineConfig) -> TestEngine<F> {
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config.clone()).unwrap()
}

/// Prepares a transaction with a message that a [`Kind`] of stream can read.
fn prepare<F: Filesystem + Clone>(
    e: &mut TestEngine<F>,
    txn_id: &[u8],
    stream: &str,
    number: u32,
) -> Result<(), EngineError> {
    e.txn_prepare(txn_id, stream, &numbered(number), GROUP)
}

fn numbered(number: u32) -> Append<'static> {
    append_at(Box::leak(Box::new(number.to_le_bytes())))
}

fn wait(e: &TestEngine<impl Filesystem>, millis: u64) {
    e.log.clock_clone().advance_millis(millis);
}

fn questions(e: &mut TestEngine<impl Filesystem>, group: &[u8]) -> Vec<Vec<u8>> {
    e.txn_questions(group)
}

/// Why a request about a transaction was refused.
fn refusal<T: std::fmt::Debug>(result: Result<T, EngineError>) -> TxnError {
    match result {
        Err(EngineError::Txn(refusal)) => refusal,
        other => panic!("expected a refusal, not {other:?}"),
    }
}

#[test]
fn nobody_gets_a_message_before_its_transaction_is_committed() {
    for kind in kinds() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        (kind.declare)(&mut e).unwrap();
        kind.publish(&mut e, 0).unwrap();
        for (id, number) in [(b"commit", 1), (b"cancel", 9)] {
            let message = part_keyed(b"key", Box::leak(Box::new(u32::to_le_bytes(number))));
            e.txn_prepare(id, kind.stream, &message, b"").unwrap();
        }
        kind.reads(&mut e, "g", 0..1);
        assert_eq!(e.open_transactions(), 2);

        // A restart changes nothing.
        drop(e);
        let mut e = start(&disk, &config);
        kind.reads(&mut e, "h", 0..1);
        assert_eq!(e.txn_commit(b"commit").unwrap(), Offset::new(1));
        e.txn_rollback(b"cancel").unwrap();
        assert_eq!(e.open_transactions(), 0);
        kind.publish(&mut e, 2).unwrap();
        kind.reads(&mut e, "h", 1..3);
        drop(e);
        kind.reads(&mut start(&disk, &config), "i", 0..3);
    }
}

/// If only the commit was refused, it would be too late: the producer has done its own part already.
#[test]
fn what_a_commit_cannot_store_is_refused_before() {
    let config = |kind: &Kind<Fs>, max_delay_ms| EngineConfig {
        storage_mode: kind.storage_mode,
        max_delay_ms,
        ..config(10, 5)
    };
    for kind in kinds() {
        let disk = Fs::new();
        let mut e = start(&disk, &config(&kind, 1_000));
        (kind.declare)(&mut e).unwrap();
        let mut prepare = |headers: &[u8]| {
            let message = part_keyed(b"key", &[0; 4]);
            let message = Append { headers, ..message };
            e.txn_prepare(b"id", kind.stream, &message, b"")
        };
        let delay = |millis| encode_delay_headers(Delay::from_millis(millis), b"");
        let own_time = [&DUE_HEADER_MAGIC[..], &[0; 8]].concat();
        let refused = prepare(&own_time).unwrap_err();
        let is_own_time = matches!(refused, EngineError::DueTimeInjected { .. });
        assert!(is_own_time, "{}: {refused:?}", kind.name);
        let refused = prepare(&delay(1_001)).unwrap_err();
        let is_too_long = matches!(refused, EngineError::DelayTooLong { .. });
        assert!(is_too_long, "{}: {refused:?}", kind.name);
        prepare(&delay(1_000)).unwrap();
        assert_eq!(e.open_transactions(), 1);

        // This one was allowed. That counts, also if the limit is lower now. The delay begins with the commit.
        drop(e);
        let mut e = start(&disk, &config(&kind, 1));
        let message = part_keyed(b"key", &[0; 4]);
        let headers = &delay(1_000);
        let message = Append { headers, ..message };
        e.txn_prepare(b"id", kind.stream, &message, b"").unwrap();
        let refused = e.txn_prepare(b"other", kind.stream, &message, b"");
        assert!(refused.is_err(), "{}", kind.name);
        wait(&e, 5_000);
        e.txn_commit(b"id").unwrap();
        wait(&e, 999);
        assert_eq!(kind.read(&mut e, "g"), None, "{}", kind.name);
        wait(&e, 1);
        kind.reads(&mut e, "g", 0..1);
    }

    let mut e = start(&Fs::new(), &super::config(10, 5));
    e.set_mirror_read_only_streams(["copy".to_string()]);
    let refused = prepare(&mut e, b"id", "copy", 0).unwrap_err();
    assert!(
        matches!(refused, EngineError::MirrorReadOnly { .. }),
        "{refused:?}"
    );
}

#[test]
fn what_became_of_a_transaction_does_not_change() {
    let (disk, config) = (Fs::new(), config(10, 5));
    let mut e = start(&disk, &config);
    prepare(&mut e, b"committed", "", 0).unwrap();
    prepare(&mut e, b"cancelled", "", 1).unwrap();
    e.txn_commit(b"committed").unwrap();
    e.txn_rollback(b"cancelled").unwrap();
    for _ in 0..2 {
        // A producer that has got no answer asks again.
        assert_eq!(e.txn_commit(b"committed").unwrap(), Offset::ZERO);
        e.txn_answer(b"committed", Commit, b"").unwrap();
        e.txn_rollback(b"cancelled").unwrap();
        e.txn_answer(b"cancelled", Rollback, b"").unwrap();

        let outcome = TxnOutcome::Committed(Offset::ZERO);
        let resolved = TxnError::AlreadyResolved { outcome };
        assert_eq!(refusal(e.txn_rollback(b"committed")), resolved);
        let answer = e.txn_answer(b"committed", Rollback, GROUP);
        assert_eq!(refusal(answer), resolved);
        let spent = TxnError::TxnIdSpent { outcome };
        assert_eq!(refusal(prepare(&mut e, b"committed", "", 0)), spent);

        let outcome = TxnOutcome::RolledBack;
        let resolved = TxnError::AlreadyResolved { outcome };
        assert_eq!(refusal(e.txn_commit(b"cancelled")), resolved);
        let answer = e.txn_answer(b"cancelled", Commit, GROUP);
        assert_eq!(refusal(answer), resolved);
        let spent = TxnError::TxnIdSpent { outcome };
        assert_eq!(refusal(prepare(&mut e, b"cancelled", "", 1)), spent);

        for refused in [
            e.txn_commit(b"unknown").map(|_| ()),
            e.txn_rollback(b"unknown"),
            e.txn_answer(b"unknown", Commit, GROUP),
        ] {
            assert_eq!(refusal(refused), TxnError::UnknownTxn);
        }
        assert_eq!(e.flushed_offset(), Offset::new(1));
        drop(e);
        e = start(&disk, &config);
    }
}

#[test]
fn an_id_in_use_is_refused_for_another_message() {
    let message = Append {
        timestamp_ms: 7,
        flags: RecordFlags::EMPTY,
        key: b"key",
        headers: b"headers",
        payload: b"payload",
    };
    let compressed = Append {
        flags: RecordFlags::COMPRESSED,
        ..message
    };
    let no_key = Append {
        key: b"",
        ..message
    };
    let other_headers = Append {
        headers: b"header",
        ..message
    };
    let other_payload = Append {
        payload: b"payloads",
        ..message
    };
    let others = [
        ("events", message),
        ("", compressed),
        ("", no_key),
        ("", other_headers),
        ("", other_payload),
    ];
    let (disk, config) = (Fs::new(), config(10, 5));
    let mut e = start(&disk, &config);
    e.txn_prepare(b"id", "", &message, b"").unwrap();
    for _ in 0..2 {
        for (stream, other) in &others {
            let refused = e.txn_prepare(b"id", stream, other, b"");
            assert_eq!(refusal(refused), TxnError::TxnIdInUse, "{other:?}");
        }
        // The producer sends its message once more, because it has got no answer.
        let again = Append {
            timestamp_ms: 8,
            ..message
        };
        e.txn_prepare(b"id", "", &again, b"").unwrap();
        assert_eq!(e.open_transactions(), 1);
        drop(e);
        e = start(&disk, &config);
    }
    assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO);
    assert_eq!(e.flushed_offset(), Offset::new(1));
}

/// The estimate for `--ram-ceiling-bytes` counts on these limits. They can be set before there is a transaction, and later.
#[test]
fn the_limits_of_transactions_count() {
    let few = TxnConfig {
        max_prepared: 1,
        ..TxnConfig::default()
    };
    // Each transaction of this test takes 10 bytes: 1 for its name, 5 for its stream and 4 for its message.
    let small = TxnConfig {
        max_prepared_bytes: 19,
        ..TxnConfig::default()
    };
    let too_many = TxnError::TooManyPrepared { cap: 1 };
    let too_large = TxnError::TooManyPreparedBytes { budget: 19 };
    for (limits, expected) in [(few, too_many), (small, too_large)] {
        for is_set_first in [true, false] {
            let mut e = start(&Fs::new(), &config(10, 5));
            if is_set_first {
                e.set_txn_config(limits);
            }
            prepare(&mut e, b"a", "other", 0).unwrap();
            e.set_txn_config(limits);
            assert_eq!(e.txn_config(), limits);
            let lines = logged(|| {
                assert_eq!(refusal(prepare(&mut e, b"b", "other", 1)), expected);
            });
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(lines[0].contains(&expected.to_string()), "{lines:?}");
            assert_eq!(e.open_transactions(), 1);
            // A repeated request needs no room.
            prepare(&mut e, b"a", "other", 0).unwrap();
            // One that ends makes room. That can also be one that nobody ends.
            if is_set_first {
                e.txn_rollback(b"a").unwrap();
            } else {
                wait(&e, DEFAULT_TXN_TIMEOUT_MS);
            }
            prepare(&mut e, b"b", "other", 1).unwrap();
            assert_eq!(e.open_transactions(), 1);
        }
    }
}

/// A stream can be full although the disk is not.
#[test]
fn a_commit_to_a_full_stream_can_come_again() {
    let mut e = open(config_with_total_cap(2 * one_record_bytes()));
    let message = txn_half(&[0xcd; 16]);
    e.txn_prepare(b"id", "", &message, b"").unwrap();
    for _ in 0..2 {
        produce(&mut e, &[0xab; 16]);
    }
    for _ in 0..2 {
        let refused = e.txn_commit(b"id").unwrap_err();
        assert!(refused.is_at_capacity() && !refused.is_fatal(), "{refused}");
        assert_eq!(e.open_transactions(), 1);
        assert_eq!(e.flushed_offset(), Offset::new(2));
    }
    // It is not committed, so it can still be rolled back.
    e.txn_rollback(b"id").unwrap();
    assert_eq!(e.open_transactions(), 0);
}

#[test]
fn a_transaction_on_a_full_disk_waits_for_space() {
    fn refused<T: std::fmt::Debug>(result: Result<T, EngineError>) {
        let error = result.unwrap_err();
        assert!(error.is_at_capacity(), "{error}");
    }
    let (disk, open) = limited_disk(Fs::new(), config(10, 5));
    disk.set_reservation(Nothing);
    let mut e = open();
    // The first time, there is no log for transactions yet.
    for id in [b"commit", b"cancel"] {
        disk.set_free(0);
        refused(prepare(&mut e, id, "s", 7));
        disk.set_free(PLENTY);
        prepare(&mut e, id, "s", 7).unwrap();
    }
    disk.set_free(0);
    for _ in 0..2 {
        refused(e.txn_commit(b"commit"));
        refused(e.txn_rollback(b"cancel"));
        assert_eq!(e.open_transactions(), 2);
    }
    drop(e);

    let mut e = open();
    assert_eq!(e.open_transactions(), 2);
    refused(e.txn_commit(b"commit"));
    refused(e.txn_rollback(b"cancel"));
    disk.set_free(PLENTY);
    assert_eq!(e.txn_commit(b"commit").unwrap(), Offset::ZERO);
    e.txn_rollback(b"cancel").unwrap();
    drop(e);

    let mut e = open();
    assert_eq!(e.open_transactions(), 0);
    let [_, named, ..] = kinds();
    named.reads(&mut e, "g", 7..8);
}

/// If the disk is full, the policy decides as for a message that is published.
#[test]
fn a_prepared_message_needs_space_like_any_other() {
    for (kind, policy) in kinds().iter().flat_map(|kind| {
        [DiskFullPolicy::DropNew, DiskFullPolicy::DropOldest].map(|policy| (kind, policy))
    }) {
        let name = kind.name;
        let mut config = EngineConfig {
            storage_mode: kind.storage_mode,
            disk_full_policy: policy,
            ..config(1_000, 5)
        };
        // Only the results of transactions can take some of this. Each message makes room so that it is free again.
        config.log.min_free_bytes = Some(2_000);
        let (disk, open) = limited_disk(Fs::new(), config);
        let mut e = open();
        (kind.declare)(&mut e).unwrap();
        for number in 0..1_000 {
            kind.publish(&mut e, number).unwrap();
        }
        let message = part_keyed(b"key", b"message");
        let prepare =
            |e: &mut TestEngine<_>, id: &[u8]| e.txn_prepare(id, kind.stream, &message, GROUP);
        prepare(&mut e, b"0").unwrap();
        disk.set_free(3_000);
        let ids = (1..=50_u8).map(|id| [id]);
        let refused = ids
            .clone()
            .find_map(|id| prepare(&mut e, &id).err().map(|error| (id, error)));
        let counters = e.counters();
        if policy == DiskFullPolicy::DropOldest {
            assert!(refused.is_none(), "{name}: {refused:?}");
            assert_eq!(counters.produce_rejected, 0, "{name}");
            assert!(counters.segments_force_reaped > 0, "{name}");
            for id in ids {
                e.txn_commit(&id).unwrap();
            }
            continue;
        }
        let (id, error) = refused.unwrap();
        assert!(error.is_at_capacity(), "{name}: {error}");
        assert_eq!(counters.produce_rejected, 1, "{name}");
        assert_eq!(counters.segments_force_reaped, 0, "{name}");
        assert!(e.refused_for_space_at().is_some(), "{name}");
        disk.set_free(PLENTY);
        prepare(&mut e, &id).unwrap();
        assert_eq!(e.refused_for_space_at(), None, "{name}");
    }
}

/// This also works if the stream is closed, because there are too many others.
#[test]
fn a_closed_stream_makes_room_for_a_prepared_message() {
    let config = EngineConfig {
        max_open_streams: 1,
        disk_full_policy: DiskFullPolicy::DropOldest,
        ..config(10, 5)
    };
    let (disk, open) = limited_disk(Fs::new(), config);
    let mut e = open();
    for _ in 0..200 {
        publish_to(&mut e, "a", b"");
    }
    prepare(&mut e, b"0", "a", 0).unwrap();
    publish_to(&mut e, "b", b"");
    assert!(!e.is_named_stream_resident("a"));
    disk.set_free(1_000);
    for id in 1..=50_u8 {
        prepare(&mut e, &[id], "a", 0).unwrap();
    }
    assert!(e.counters().segments_force_reaped > 0);
    assert_eq!(e.counters().produce_rejected, 0);
}

/// Its message is stored twice, first with the transactions and then in the stream.
#[test]
fn a_transaction_leaves_some_of_the_disk_free() {
    let mut config = config(10, 5);
    config.log.min_free_bytes = Some(200_000);
    let (disk, open) = limited_disk(Fs::new(), config);
    let mut e = open();
    disk.set_free(200_000);
    let error = prepare(&mut e, b"a", "s", 0).unwrap_err();
    assert!(error.is_at_capacity(), "{error}");
    disk.set_free(PLENTY);
    prepare(&mut e, b"a", "s", 0).unwrap();
    prepare(&mut e, b"b", "s", 0).unwrap();

    disk.set_free(200_000);
    let error = e.txn_commit(b"a").unwrap_err();
    assert!(error.is_at_capacity(), "{error}");
    // This only needs a little space, and gives more back later.
    e.txn_rollback(b"b").unwrap();
    disk.set_free(PLENTY);
    assert_eq!(e.txn_commit(b"a").unwrap(), Offset::ZERO);
}

#[test]
fn a_broker_without_transactions_has_no_files_for_them() {
    let has_files = |disk: &Fs| TxnStore::<Fs, ManualClock>::dir_exists(disk).unwrap();
    let (disk, config) = (Fs::new(), config(10, 5));
    let mut e = start(&disk, &config);
    e.produce(&append_at(b"message")).unwrap();
    e.end_overdue_transactions();
    assert!(questions(&mut e, GROUP).is_empty());
    assert_eq!(e.open_transactions(), 0);
    assert_eq!(refusal(e.txn_commit(b"id")), TxnError::UnknownTxn);
    drop(e);
    let mut e = start(&disk, &config);
    assert!(!has_files(&disk));
    prepare(&mut e, b"id", "", 0).unwrap();
    assert!(has_files(&disk));
}

/// A producer can end between the two steps of a transaction. If it comes back, or another one of its group does, the broker
/// asks it what became of the transaction.
#[test]
fn the_producers_of_the_group_are_asked() {
    let (disk, config) = (Fs::new(), config(10, 5));
    let mut e = start(&disk, &config);
    prepare(&mut e, b"id", "", 0).unwrap();
    e.txn_prepare(b"no group", "", &numbered(1), b"").unwrap();
    wait(&e, FIRST_QUESTION_MS - 1);
    assert!(questions(&mut e, GROUP).is_empty());
    wait(&e, 1);
    for group in [&b""[..], b"other"] {
        assert!(questions(&mut e, group).is_empty());
    }
    assert_eq!(questions(&mut e, GROUP), [b"id"]);
    // It gets some time for the answer.
    wait(&e, FIRST_QUESTION_MS / 2 - 1);
    assert!(questions(&mut e, GROUP).is_empty());
    wait(&e, 1);
    assert_eq!(questions(&mut e, GROUP), [b"id"]);
    // Maybe another one knows more.
    e.txn_answer(b"id", Unknown, GROUP).unwrap();
    assert_eq!(e.open_transactions(), 2);
    wait(&e, FIRST_QUESTION_MS / 2);
    assert_eq!(questions(&mut e, GROUP), [b"id"]);

    // The broker still knows after a restart whom it has to ask.
    drop(e);
    let mut e = start(&disk, &config);
    wait(&e, FIRST_QUESTION_MS);
    assert_eq!(questions(&mut e, GROUP), [b"id"]);
    e.txn_answer(b"id", Commit, GROUP).unwrap();
    assert_eq!(e.flushed_offset(), Offset::new(1));
    wait(&e, FIRST_QUESTION_MS);
    assert!(questions(&mut e, GROUP).is_empty());

    // The producer is in another group now, and prepares the transaction once more.
    let mut e = start(&disk, &config);
    prepare(&mut e, b"moves", "", 2).unwrap();
    let again = e.txn_prepare(b"moves", "", &numbered(2), b"new");
    again.unwrap();
    wait(&e, FIRST_QUESTION_MS);
    assert!(questions(&mut e, GROUP).is_empty());
    assert_eq!(questions(&mut e, b"new"), [b"moves"]);
    e.txn_answer(b"moves", Rollback, b"new").unwrap();
    assert_eq!(e.open_transactions(), 1);
    assert_eq!(e.flushed_offset(), Offset::new(1));
}

/// Everybody who may publish can send an answer.
#[test]
fn only_the_group_can_answer() {
    let mut e = start(&Fs::new(), &config(10, 5));
    prepare(&mut e, b"id", "", 0).unwrap();
    e.txn_prepare(b"no group", "", &numbered(1), b"").unwrap();
    for (id, group) in [
        (&b"id"[..], &b"other"[..]),
        (b"id", b""),
        (b"no group", GROUP),
    ] {
        for decision in [Commit, Rollback, Unknown] {
            let refused = e.txn_answer(id, decision, group);
            assert!(matches!(refused, Err(EngineError::TxnCheckUnauthorized)));
        }
    }
    assert_eq!(e.open_transactions(), 2);
    assert_eq!(e.flushed_offset(), Offset::ZERO);
    e.txn_answer(b"id", Commit, GROUP).unwrap();
    assert_eq!(e.flushed_offset(), Offset::new(1));
}

/// Otherwise, it would take memory and space for ever.
#[test]
fn a_transaction_that_nobody_ends_is_rolled_back() {
    let (disk, config) = (Fs::new(), config(10, 5));
    let events = logged(|| {
        let mut e = start(&disk, &config);
        for id in 0..600_u32 {
            prepare(&mut e, &id.to_le_bytes(), "", id).unwrap();
        }
        // The time begins anew with the broker, because no producer could reach it before.
        wait(&e, DEFAULT_TXN_TIMEOUT_MS - 1);
        e.end_overdue_transactions();
        assert_eq!(e.open_transactions(), 600);
        drop(e);
        let mut e = start(&disk, &config);
        wait(&e, DEFAULT_TXN_TIMEOUT_MS - 1);
        e.end_overdue_transactions();
        assert_eq!(e.open_transactions(), 600);
        // The broker does not end all of them at once, because others are waiting.
        wait(&e, 1);
        for open in [344, 88, 0, 0] {
            e.end_overdue_transactions();
            assert_eq!(e.open_transactions(), open);
            assert_eq!(e.counters().transactions_timed_out, 600 - open as u64);
        }
        for _ in 0..2 {
            let id = 7_u32.to_le_bytes();
            let outcome = TxnOutcome::RolledBack;
            let resolved = TxnError::AlreadyResolved { outcome };
            assert_eq!(refusal(e.txn_commit(&id)), resolved);
            e.txn_answer(&id, Unknown, GROUP).unwrap();
            assert_eq!(e.flushed_offset(), Offset::ZERO);
            drop(e);
            e = start(&disk, &config);
        }
    });
    let [event] = &events[..] else {
        panic!("expected one event: {events:?}");
    };
    for part in [
        "nobody has ended them in time",
        r#""transactions":256"#,
        r#""timeout_ms":900000"#,
    ] {
        assert!(event.contains(part), "{part}: {event}");
    }
}

/// A commit can fail for a long time, for example until the disk has space. The producer has decided by then, so the broker must
/// not decide something else while it tries again.
#[test]
fn a_producer_that_tries_again_has_more_time() {
    for is_commit in [true, false] {
        let (disk, open) = limited_disk(Fs::new(), config(10, 5));
        disk.set_reservation(Nothing);
        let mut e = open();
        prepare(&mut e, b"id", "s", 0).unwrap();
        for _ in 0..3 {
            wait(&e, DEFAULT_TXN_TIMEOUT_MS - 1);
            disk.set_free(0);
            if is_commit {
                assert!(e.txn_commit(b"id").is_err());
            } else {
                prepare(&mut e, b"id", "s", 0).unwrap();
            }
            disk.set_free(PLENTY);
            wait(&e, FIRST_QUESTION_MS - 1);
            assert!(questions(&mut e, GROUP).is_empty());
            e.end_overdue_transactions();
            assert_eq!(e.open_transactions(), 1);
        }
        wait(&e, DEFAULT_TXN_TIMEOUT_MS);
        e.end_overdue_transactions();
        assert_eq!(e.open_transactions(), 0);
        assert_eq!(e.stream_head("s"), Offset::ZERO);
    }
}

/// What nobody needs any more of the transactions is deleted. If that fails, the broker counts it, and tries it again later.
#[test]
fn the_log_of_the_transactions_does_not_grow_for_good() {
    let (mut e, control, clock) = open_faulty(config(10, 5));
    let size = |e: &TestEngine<_>| e.txn.as_ref().unwrap().log().durable_record_bytes();
    let large = vec![b'x'; 1 << 20];
    e.look_after_transactions();
    prepare(&mut e, b"open", "", 1).unwrap();
    for id in 0..5_u8 {
        e.txn_prepare(&[id], "", &append_at(&large), GROUP).unwrap();
        e.txn_rollback(&[id]).unwrap();
        e.look_after_transactions();
    }
    assert!(size(&e) > 5 << 20);
    control.fail_remove_on(1);
    for _ in 0..5 {
        e.look_after_transactions();
        assert!(size(&e) > 5 << 20);
    }
    assert_eq!(e.housekeeping_failures().transactions, 1);
    clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
    e.look_after_transactions();
    assert!(size(&e) < 1_000);
    assert_eq!(e.housekeeping_failures().transactions, 1);
    assert_eq!(e.txn_commit(b"open").unwrap(), Offset::ZERO);
}

#[test]
fn transactions_can_stay_open_for_good() {
    let mut e = start(&Fs::new(), &config(10, 5));
    e.set_txn_config(TxnConfig {
        timeout_ms: 0,
        ..TxnConfig::default()
    });
    prepare(&mut e, b"id", "", 0).unwrap();
    for _ in 0..3 {
        wait(&e, 365 * 24 * 60 * 60 * 1000);
        e.end_overdue_transactions();
        assert_eq!(questions(&mut e, GROUP), [b"id"]);
    }
    assert_eq!(e.open_transactions(), 1);
}

/// If the disk is full, a commit can stop between its two steps. Consumers have the message then. So when the time is over, the
/// broker does not roll the transaction back, but finishes the commit.
#[test]
fn a_transaction_whose_message_is_stored_is_not_rolled_back() {
    let mut counts = [0; 3];
    for free in (0..1_500).step_by(20) {
        let (disk, open) = limited_disk(Fs::new(), config(10, 5));
        disk.set_reservation(Nothing);
        let mut e = open();
        prepare(&mut e, b"first", "", 0).unwrap();
        e.txn_commit(b"first").unwrap();
        prepare(&mut e, b"id", "", 1).unwrap();
        disk.set_free(free);
        let is_committed = e.txn_commit(b"id").is_ok();
        let is_stored = e.flushed_offset() == Offset::new(2);
        let events = logged(|| {
            wait(&e, DEFAULT_TXN_TIMEOUT_MS);
            e.end_overdue_transactions();
        });
        if is_committed {
            assert!(events.is_empty(), "{free}: {events:?}");
        } else if e.open_transactions() > 0 {
            // There is not even space for the result.
            assert_eq!(events.len(), 1, "{free}: {events:?}");
            assert!(events[0].contains("transactions stay open for now"));
        }
        disk.set_free(PLENTY);
        // The broker does not try it all the time.
        wait(&e, FIRST_QUESTION_MS);
        e.end_overdue_transactions();
        assert_eq!(e.open_transactions(), 0, "{free}");
        let timed_out = e.counters().transactions_timed_out;
        assert_eq!(timed_out, u64::from(!is_stored), "{free}");
        for _ in 0..2 {
            let commit = e.txn_commit(b"id");
            let rollback = e.txn_rollback(b"id");
            if is_stored {
                assert_eq!(commit.unwrap(), Offset::new(1), "{free}");
                assert!(rollback.is_err(), "{free}");
            } else {
                assert!(commit.is_err(), "{free}");
                rollback.unwrap();
            }
            let messages = 1 + u64::from(is_stored);
            assert_eq!(e.flushed_offset(), Offset::new(messages), "{free}");
            drop(e);
            e = open();
        }
        counts[usize::from(is_stored) + usize::from(is_committed)] += 1;
    }
    // The commit did nothing, only its first step, or everything.
    assert!(counts.iter().all(|count| *count > 1), "{counts:?}");
}

/// After a failed sync, nobody knows what the disk has. So the start after that could find that the transaction is rolled back,
/// or not find it at all. The producers keep their connections, because everything else goes on, and the broker says that
/// something is wrong.
#[test]
fn a_commit_needs_to_know_what_is_on_the_disk() {
    type Request = fn(&mut TestEngine<FaultFs<Fs>>) -> Result<(), EngineError>;
    let requests: [Request; 2] = [|e| e.txn_rollback(b"id"), |e| prepare(e, b"other", "", 1)];
    for request in requests {
        let disk = Fs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let mut e = start(&fs, &config(10, 5));
        prepare(&mut e, b"id", "", 0).unwrap();
        control.set_fail_sync(true);
        assert_eq!(e.unavailable_streams(), 0);
        assert!(request(&mut e).is_err_and(|error| !error.is_fatal()));
        control.set_fail_sync(false);
        for _ in 0..2 {
            for refused in [
                e.txn_commit(b"id").map(|_| ()),
                e.txn_rollback(b"id"),
                e.txn_answer(b"id", Commit, GROUP),
                prepare(&mut e, b"new", "", 2),
            ] {
                let error = refused.unwrap_err();
                assert!(!error.is_fatal(), "{error}");
                assert_eq!(error.code().as_str(), "ERR_STORAGE");
                let text = error.to_string();
                let is_clear = text
                    .starts_with("transactions are not available until the broker is restarted (");
                assert!(is_clear, "{text}");
            }
        }
        assert_eq!(e.unavailable_streams(), 1);
        assert!(e.is_healthy());
        assert_eq!(e.flushed_offset(), Offset::ZERO);
        publish_to(&mut e, "orders", b"");
        drop(e);

        disk.simulate_power_loss();
        let mut e = start(&disk, &config(10, 5));
        assert_eq!((e.open_transactions(), e.unavailable_streams()), (1, 0));
        assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO);
    }
}
