// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for producers that wait until a consumer of a certain group has confirmed their message (#497).

use super::consumer::{with_targets, Fs, Rig, CONSUMER, GROUP};
use super::poll::kinds_with_subjects;
use super::*;
use ironbus_core::ttl::encode_ttl_headers;
use ironbus_proto::message::AckOp;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::sim::{seeds, SplitMix64};
use std::collections::BTreeMap;

const PRODUCER: MemberId = MemberId::new(42);

/// What the producer hears: which message it is about, and what became of it.
fn told<F: Filesystem, C: Clock + Clone>(e: &mut Engine<F, C>) -> Vec<(u64, ConfirmStatus)> {
    let answers = e.drain_l2_confirms(PRODUCER);
    answers.iter().map(|a| (a.offset, a.status)).collect()
}

/// The default stream, whose messages the producer publishes with level 2, and the group that it waits for.
fn start(config: EngineConfig) -> (Rig<Fs>, Fs) {
    let kind = kinds_with_subjects().next().unwrap();
    assert_eq!(kind.name, "default");
    let fs = Fs::new();
    let mut rig = Rig::open(kind, fs.clone(), config);
    rig.e.set_confirm_group(GROUP);
    (rig, fs)
}

fn publish(rig: &mut Rig<Fs>, number: u32, key: &[u8], subject: &str, headers: &[u8]) {
    let offset = rig.e.flushed_offset();
    rig.e.register_l2_confirm(offset, PRODUCER);
    rig.publish(number, key, subject, headers);
}

/// Damages the message `number` on the disk, so that it cannot be read any more.
fn damage(fs: &Fs, number: u32) {
    let segment = fs.open(&segment_file_name(0)).unwrap();
    let content = segment.snapshot();
    let found = content.windows(4).position(|b| b == number.to_le_bytes());
    let at = found.unwrap() as u64;
    segment.write_all_at(b"xxxx", at).unwrap();
}

/// A number that is nowhere else in a segment.
const LOST: u32 = 0x1dea_dbee;

/// If a group is moved past a message without a consumer, nobody will ever confirm it. Its producer hears that at once. It
/// does not hear that the message was consumed, as soon as a consumer confirms a later one.
#[test]
fn a_producer_hears_that_the_group_does_not_get_its_message() {
    for cause in ["expired", "unwanted", "damaged"] {
        let (mut rig, fs) = start(config(10, 5));
        let headers = encode_ttl_headers(Ttl::from_millis(1), b"");
        publish(&mut rig, 0, b"", "orders", b"");
        match cause {
            "expired" => publish(&mut rig, LOST, b"", "orders", &headers),
            "unwanted" => publish(&mut rig, LOST, b"", "bills", b""),
            _ => publish(&mut rig, LOST, b"", "orders", b""),
        }
        publish(&mut rig, 2, b"", "orders", b"");
        let first = rig.take(0, 1);
        match cause {
            "expired" => rig.clock.set_unix_millis(5),
            "unwanted" => rig.wants("orders"),
            _ => damage(&fs, LOST),
        }
        let mut newest = None;
        for _ in 0..2 {
            if let Poll::Message(delivery) = rig.poll() {
                newest = Some(delivery.token);
                break;
            }
        }
        let newest = newest.unwrap();
        assert_eq!(newest.offset.get(), 2, "{cause}");
        let lost = vec![(1, ConfirmStatus::DeadLettered)];
        assert_eq!(told(&mut rig.e), lost, "{cause}");
        // The first message is still being worked on. This does not hold up the news about the others.
        rig.settles(&newest, AckOp::Ack);
        let consumed = |offset| vec![(offset, ConfirmStatus::Consumed)];
        assert_eq!(told(&mut rig.e), consumed(2), "{cause}");
        rig.settles(&first, AckOp::Ack);
        assert_eq!(told(&mut rig.e), consumed(0), "{cause}");
    }
}

/// The producer does not wait for other groups, nor for one with the same name that belongs to another stream.
#[test]
fn only_one_group_counts() {
    let (mut rig, _fs) = start(config(10, 5));
    rig.e.declare_stream("s").unwrap();
    for (number, headers) in [
        (0, encode_ttl_headers(Ttl::from_millis(1), b"")),
        (1, vec![]),
    ] {
        publish(&mut rig, number, b"", "", &headers);
        let message = Append {
            headers: &headers,
            ..append_at(b"another message")
        };
        rig.e.produce_in_stream("s", &message).unwrap();
    }
    rig.clock.set_unix_millis(5);
    for (stream, group) in [("s", GROUP), ("", "another"), ("", GROUP)] {
        // Each of them passes the first message, which is too old.
        let next = message(rig.e.poll_in_stream(stream, group, 0).unwrap());
        assert_eq!(next.token.offset.get(), 1);
        let passed = told(&mut rig.e);
        assert!(matches!(
            rig.e.ack_in_stream(stream, group, &next.token),
            AckResult::Acked
        ));
        let heard = (passed, told(&mut rig.e));
        if (stream, group) == ("", GROUP) {
            let passed = vec![(0, ConfirmStatus::DeadLettered)];
            assert_eq!(heard, (passed, vec![(1, ConfirmStatus::Consumed)]));
        } else {
            assert_eq!(heard, (vec![], vec![]), "{stream} {group}");
        }
    }
}

/// A consumer that reads whole batches says up to where it has read. But a damaged message was not in any batch.
#[test]
fn a_producer_hears_that_a_streaming_consumer_does_not_get_its_message() {
    let (mut rig, fs) = start(config(10, 5));
    rig.e.set_streaming_in_stream("", GROUP, true).unwrap();
    for number in [0, LOST, 2] {
        publish(&mut rig, number, b"", "", b"");
    }
    damage(&fs, LOST);
    let mut next = Offset::ZERO;
    let mut read = Vec::new();
    for _ in 0..2 {
        let batch = rig.e.stream_fetch_in(GROUP, CONSUMER, next, 10, None);
        let batch = batch.unwrap();
        read.extend(batch.records.iter().map(|record| record.offset.get()));
        next = batch.next_offset;
    }
    assert_eq!((read, next.get()), (vec![0, 2], 3));
    let lost = vec![(1, ConfirmStatus::DeadLettered)];
    assert_eq!(told(&mut rig.e), lost);
    rig.e.stream_commit_in(GROUP, next).unwrap();
    let consumed = [0, 2].map(|offset| (offset, ConfirmStatus::Consumed));
    assert_eq!(told(&mut rig.e), consumed);
}

/// Nobody can confirm a message that is not there any more, whatever was the reason to delete it.
#[test]
fn a_producer_hears_that_its_message_was_deleted() {
    let has_limit = EngineConfig {
        max_messages: 4,
        ..config_disk_full(0, DiskFullPolicy::DropNew)
    };
    let makes_room = config_disk_full(4 * one_record_bytes(), DiskFullPolicy::DropOldest);
    for config in [has_limit, makes_room] {
        let (mut rig, _fs) = start(config);
        for number in 0..20 {
            publish(&mut rig, number, b"", "", b"");
        }
        let kept = rig.e.earliest_retained_offset().get();
        assert!(kept > 2, "{kept}");
        let deleted = (0..kept).map(|offset| (offset, ConfirmStatus::DeadLettered));
        assert_eq!(told(&mut rig.e), deleted.collect::<Vec<_>>());
    }
}

/// Whatever happens to its messages, a producer hears about each of them exactly once, and only hears that one was consumed
/// if a consumer of the group has confirmed it.
#[test]
fn a_producer_hears_the_truth_about_each_message() {
    let mut counts = BTreeMap::new();
    let mut causes = [0; 4];
    for seed in seeds(0..60) {
        let mut random = SplitMix64::new(seed);
        let mut below = |n: u32| u32::try_from(random.next_u64() % u64::from(n)).unwrap();
        let is_bounded = below(2) == 0;
        let config = EngineConfig {
            // The limit for the messages that are kept.
            max_messages: if is_bounded { 30 } else { 0 },
            ..config_disk_full(0, DiskFullPolicy::DropNew)
        };
        // With a target for them, dead letters are stored before a message counts as settled.
        let (mut rig, _fs) = start(if seed % 2 == 0 {
            with_targets(config)
        } else {
            config
        });
        if below(2) == 0 {
            rig.e.set_compaction_config(CompactionConfig::enabled());
        }
        let mut held: Vec<LeaseToken> = Vec::new();
        let mut confirmed = std::collections::BTreeSet::new();
        let mut answers: BTreeMap<u64, ConfirmStatus> = BTreeMap::new();
        let mut published = 0;
        for step in 0..600 {
            match below(10) {
                0..=3 if step < 300 => {
                    let key = [u8::try_from(below(4)).unwrap()];
                    let subject = ["orders", "orders", "bills"][below(3) as usize];
                    let ttl = Ttl::from_millis(1 + u64::from(below(30)));
                    let headers = match below(3) {
                        0 => encode_ttl_headers(ttl, b""),
                        _ => Vec::new(),
                    };
                    publish(&mut rig, step, &key, subject, &headers);
                    published += 1;
                }
                4 if step == 150 => rig.wants("orders"),
                5 => rig.clock.advance_monotonic_nanos(u64::from(below(20))),
                6 => rig.clock.set_unix_millis(u64::from(step) / 4),
                7 | 8 if !held.is_empty() => {
                    let token =
                        held.swap_remove(below(u32::try_from(held.len()).unwrap()) as usize);
                    let op = [AckOp::Ack, AckOp::Ack, AckOp::Ack, AckOp::Nack, AckOp::Term]
                        [below(5) as usize];
                    let settled = rig.settle_as(CONSUMER, &token, op, 0);
                    if settled == Settled::Done && op == AckOp::Ack {
                        confirmed.insert(token.offset.get());
                    }
                }
                _ => match rig.poll() {
                    Poll::Message(delivery) => held.push(delivery.token),
                    Poll::Compacted { .. } => causes[0] += 1,
                    _ => {}
                },
            }
            for (offset, status) in told(&mut rig.e) {
                let is_consumed = status == ConfirmStatus::Consumed;
                let context = format!("{seed}, {step}: {offset} {status:?}");
                assert_eq!(confirmed.contains(&offset), is_consumed, "{context}");
                assert_eq!(answers.insert(offset, status), None, "{context}");
                *counts.entry(format!("{status:?}")).or_insert(0) += 1;
            }
            let missing = confirmed.iter().find(|o| !answers.contains_key(o));
            assert_eq!(missing, None, "{seed}, {step}");
        }
        // Now everything is over.
        for _ in 0..1000 {
            rig.clock.advance_monotonic_nanos(100);
            match rig.poll() {
                Poll::Message(delivery) => rig.settles(&delivery.token, AckOp::Ack),
                Poll::Idle => break,
                _ => {}
            }
        }
        answers.extend(told(&mut rig.e));
        assert_eq!(answers.len(), published, "{seed}");
        let seen = rig.e.counters();
        causes[1] += seen.expired;
        causes[2] += seen.filtered;
        causes[3] += seen.dead_lettered;
    }
    assert!(causes.iter().all(|&count| count > 50), "{causes:?}");
    assert!(counts.values().all(|&count| count > 100), "{counts:?}");
    assert_eq!(counts.len(), 2, "{counts:?}");
}
