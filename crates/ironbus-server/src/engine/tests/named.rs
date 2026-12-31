// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for messages that are appended first and committed together later.

use super::consumer::{Fs, GROUP};
use super::*;
use crate::flusher::Synced;

/// The kinds of streams that this is for, and a broker with one of each.
fn brokers() -> impl Iterator<Item = (Kind<Fs>, TestEngine<Fs>)> {
    let kinds = kinds::<Fs>()
        .into_iter()
        .filter(|kind| kind.name != "default");
    kinds.map(|kind| {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let mut e = Engine::open(Fs::new(), Arc::new(ManualClock::new()), config).unwrap();
        (kind.declare)(&mut e).unwrap();
        (kind, e)
    })
}

/// Appends a message with the payload `number`, without a commit.
fn append(kind: &Kind<Fs>, e: &mut TestEngine<Fs>, number: u32) -> Appended {
    let payload = number.to_le_bytes();
    let message = part_keyed(b"key", &payload);
    let to = Destination {
        stream: kind.stream,
        ..Destination::default()
    };
    e.append_to_named(&to, &message, None).unwrap()
}

/// It is only refused, or takes the place of older messages, if all partitions are full.
#[test]
fn a_message_without_a_key_goes_to_a_partition_with_room() {
    type Broker = Engine<InMemoryFs, ManualClock>;
    // For each partition, whether it is full, and its oldest message.
    let logs = |e: &Broker| -> Vec<(bool, u64)> {
        let id = StreamId::named("parts").unwrap();
        let logs = e.partitioned[&id].logs();
        logs.map(|log| (log.is_at_capacity(), log.earliest_offset().get()))
            .collect()
    };
    let publish = |e: &mut Broker, key: &[u8]| {
        let message = part_keyed(key, &[7; 16]);
        e.produce_in_stream("parts", &message).is_ok()
    };
    for policy in [DiskFullPolicy::DropNew, DiskFullPolicy::DropOldest] {
        let mut e = open(config_disk_full(500, policy));
        e.declare_partitioned_stream("parts", 3).unwrap();
        let key = key_for_partition(1, PartitionCount::new(3).unwrap());
        while !logs(&e)[1].0 {
            assert!(publish(&mut e, &key));
        }
        let mut others = 0;
        while logs(&e).iter().any(|(is_full, _)| !is_full) {
            assert!(publish(&mut e, b""), "{policy:?}");
            assert_eq!(logs(&e)[1], (true, 0), "{policy:?}");
            others += 1;
        }
        assert!(others > 10, "{others}");

        // Now a message has to go for each new one, or the new ones are refused.
        let accepted = (0..others).filter(|_| publish(&mut e, b"")).count();
        let logs = logs(&e);
        let shortened = logs.iter().filter(|(_, oldest)| *oldest > 0).count();
        let expected = match policy {
            DiskFullPolicy::DropNew => (0, 0),
            DiskFullPolicy::DropOldest => (others, 3),
        };
        assert_eq!((accepted, shortened), expected, "{policy:?}");
    }
}

#[test]
fn nobody_gets_a_message_before_the_commit() {
    for (kind, mut e) in brokers() {
        let name = kind.name;
        kind.publish(&mut e, 0).unwrap();
        let first = append(&kind, &mut e, 1);
        let second = append(&kind, &mut e, 2);
        assert_eq!(kind.read(&mut e, GROUP), Some(0), "{name}");
        assert_eq!(kind.read(&mut e, GROUP), None, "{name}");
        assert_eq!(kind.log(&e).flushed_offset().get(), 1, "{name}");
        e.commit_named();
        for (offset, appended) in [(1, first), (2, second)] {
            let outcome = e.final_outcome(&appended).unwrap();
            assert_eq!(
                outcome,
                AppendOutcome::Appended(Offset::new(offset)),
                "{name}"
            );
        }
        assert_eq!(kind.log(&e).flushed_offset().get(), 3, "{name}");
        kind.reads(&mut e, GROUP, 1..3);
    }
}

/// If a stream is closed while the disk syncs, that has synced its log, too. The results for the other logs still count for these.
#[test]
fn a_stream_can_be_closed_during_a_commit() {
    let mut e = Engine::open(Fs::new(), Arc::new(ManualClock::new()), config(10, 5)).unwrap();
    let appended = ["a", "b", "c"].map(|stream| {
        let to = Destination {
            stream,
            ..Destination::default()
        };
        e.append_to_named(&to, &append_at(b"x"), None).unwrap()
    });
    let (commit, files) = e.begin_named_commit();
    assert_eq!(files.len(), 3);
    e.evict_named_stream(&sid("a")).unwrap();
    let failure = std::io::Error::other("the disk has failed");
    let synced = Synced {
        results: vec![Ok(()), Err(failure), Ok(())],
        nanos: 3,
        rounds: 3,
    };
    e.complete_named_commit(commit, synced);
    let is_stored = appended.map(|appended| e.final_outcome(&appended).is_ok());
    assert_eq!(is_stored, [true, false, true]);
}

/// A transaction does not wait for other messages. Its commit makes those durable, too, that were appended before.
#[test]
fn a_transaction_can_end_while_messages_wait() {
    for (kind, mut e) in brokers() {
        let name = kind.name;
        let payload = 1u32.to_le_bytes();
        let message = part_keyed(b"key", &payload);
        e.txn_prepare(b"txn", kind.stream, &message, b"group")
            .unwrap();
        let first = append(&kind, &mut e, 0);
        let committed = e.txn_commit(b"txn").unwrap();
        let last = append(&kind, &mut e, 2);
        // The first one is on the disk already, the last one is not.
        let disk = e.log.filesystem().clone();
        disk.simulate_power_loss();
        assert_eq!(
            kind.log(&e).flushed_offset().get(),
            2,
            "{name}: {committed:?}"
        );
        let outcome = e.final_outcome(&first).unwrap();
        assert_eq!(outcome, AppendOutcome::Appended(Offset::ZERO), "{name}");
        drop((e, last));
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let mut e = Engine::open(disk, Arc::new(ManualClock::new()), config).unwrap();
        kind.reads(&mut e, GROUP, 0..2);
        assert_eq!(kind.read(&mut e, GROUP), None, "{name}");
    }
}
