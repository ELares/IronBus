// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what the metrics say about the consumer groups.

use super::consumer::{Fs, CONSUMER, GROUP};
use super::*;
use crate::registry::OTHER_STREAM_LABEL;

/// After this time, a group is idle.
const IDLE_MS: u64 = 10;

fn start(kind: &Kind<Fs>, fs: &Fs) -> TestEngine<Fs> {
    let config = EngineConfig {
        group_idle_evict_ms: IDLE_MS,
        storage_mode: kind.storage_mode,
        ..config(10, 5)
    };
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config).unwrap()
}

/// A broker with five messages, of which `group` has confirmed the first two.
fn with_group(kind: &Kind<Fs>, fs: &Fs, group: &str) -> TestEngine<Fs> {
    let mut e = start(kind, fs);
    (kind.declare)(&mut e).unwrap();
    for number in 0..5 {
        kind.publish(&mut e, number).unwrap();
    }
    for number in 0..2 {
        assert_eq!(kind.read(&mut e, group), Some(number), "{}", kind.name);
    }
    e
}

fn stat(stream: &str, group: &str, numbers: [u64; 4]) -> GroupConsumerStat {
    let [committed, lag, in_flight, consumed] = numbers;
    GroupConsumerStat {
        stream: stream.to_owned(),
        group: group.to_owned(),
        committed,
        lag,
        in_flight,
        consumed,
    }
}

/// This is the same for every kind of stream. The group without a name is only there if somebody uses it.
#[test]
fn the_list_says_how_far_a_group_is() {
    for (kind, group) in kinds_and_groups() {
        let mut e = with_group(&kind, &Fs::new(), group);
        let check = |e: &TestEngine<Fs>, numbers| {
            let expected = [stat(kind.stream, group, numbers)];
            assert_eq!(e.group_consumer_stats(), expected, "{}", kind.name);
        };
        check(&e, [2, 3, 0, 2]);
        let next = message((kind.poll)(&mut e, group, 0).unwrap());
        check(&e, [2, 3, 1, 2]);
        assert_eq!((kind.ack)(&mut e, group, &next.token), AckResult::Acked);
        check(&e, [3, 2, 0, 3]);
        // The broker does not count the same confirmation twice.
        assert_eq!((kind.ack)(&mut e, group, &next.token), AckResult::Fenced);
        check(&e, [3, 2, 0, 3]);
        kind.publish(&mut e, 5).unwrap();
        check(&e, [3, 3, 0, 3]);
    }
}

/// Nobody has a backlog in a stream that nobody reads.
#[test]
fn a_stream_without_consumers_has_no_group() {
    for kind in kinds() {
        let mut e = start(&kind, &Fs::new());
        (kind.declare)(&mut e).unwrap();
        kind.publish(&mut e, 0).unwrap();
        assert_eq!(e.group_consumer_stats(), [], "{}", kind.name);
    }
}

/// Its consumers can be gone, and even the broker can have been started again. What they have not read still waits for them.
#[test]
fn a_group_that_is_only_on_the_disk_is_listed() {
    for (kind, group) in kinds_and_groups() {
        let fs = Fs::new();
        let mut e = with_group(&kind, &fs, group);
        let check = |e: &TestEngine<Fs>, numbers| {
            let expected = [stat(kind.stream, group, numbers)];
            assert_eq!(e.group_consumer_stats(), expected, "{}", kind.name);
        };
        kind.reads(&mut e, group, 2..5);
        e.sweep_idle_groups(2 * IDLE_MS * 1_000_000);
        for number in 5..8 {
            kind.publish(&mut e, number).unwrap();
        }
        let is_in_memory = e.group_at(&kind.log_id(), group).is_some();
        // Only a group of the default stream that has a name leaves the memory.
        assert_eq!(is_in_memory, !kind.stream.is_empty() || group.is_empty());
        check(&e, [5, 3, 0, if is_in_memory { 5 } else { 0 }]);
        e.checkpoint_all_groups().unwrap();
        drop(e);
        let mut e = start(&kind, &fs);
        check(&e, [5, 3, 0, 0]);
        // Somebody comes back.
        assert_eq!(kind.read(&mut e, group), Some(5), "{}", kind.name);
        check(&e, [6, 2, 0, 1]);
    }
}

/// A streaming consumer and that of a broadcast group confirm many messages at once.
#[test]
fn messages_that_are_confirmed_together_count_one_by_one() {
    let [default, named, ..] = kinds::<Fs>();
    for (kind, is_broadcast) in [(&default, false), (&named, false), (&default, true)] {
        let name = format!("{} {is_broadcast}", kind.name);
        let mut e = start(kind, &Fs::new());
        (kind.declare)(&mut e).unwrap();
        for number in 0..5 {
            kind.publish(&mut e, number).unwrap();
        }
        if is_broadcast {
            e.set_broadcast_in(GROUP, true).unwrap();
        } else {
            let to = Subscription {
                streaming: Streaming::Only,
                ..Subscription::to(kind.stream, GROUP)
            };
            e.subscribe(&to, CONSUMER).unwrap();
        }
        for (up_to, expected) in [(3, [3, 2, 0, 3]), (3, [3, 2, 0, 3]), (4, [4, 1, 0, 4])] {
            let up_to = Offset::new(up_to);
            let confirmed = if is_broadcast {
                e.cumulative_ack_in(GROUP, up_to)
            } else {
                e.stream_commit_in_stream(kind.stream, GROUP, up_to)
            };
            confirmed.unwrap();
            let expected = [stat(kind.stream, GROUP, expected)];
            assert_eq!(e.group_consumer_stats(), expected, "{name}");
        }
        assert_eq!(e.counters().acks, 4, "{name}");
        let of_stream = stream_metric_counts(&e).get(kind.stream).copied();
        let of_stream = of_stream.map(|counts| counts.1);
        assert_eq!(of_stream, (!kind.stream.is_empty()).then_some(4), "{name}");
    }
}

/// A group reads all partitions of its stream, so it is only one.
#[test]
fn the_numbers_of_a_group_are_sums_for_all_partitions() {
    let [_, _, _, kind, _] = kinds::<Fs>();
    let mut e = with_group(&kind, &Fs::new(), GROUP);
    let two = PartitionCount::new(2).unwrap();
    let is_in_first = |key: &[u8; 1]| {
        let partition = ironbus_core::partition::partition_for_key(key, two);
        partition.get() == 0
    };
    let key = (0..=255).map(|byte| [byte]).find(is_in_first).unwrap();
    for _ in 0..4 {
        publish_to(&mut e, kind.stream, &key);
    }
    let of_second = [stat(kind.stream, GROUP, [2, 3, 0, 2])];
    assert_eq!(e.group_consumer_stats(), of_second);
    let poll = |e: &mut TestEngine<Fs>| message(e.poll_partition("s", 0, GROUP, 0).unwrap());
    let first = poll(&mut e);
    let acked = e.ack_partition("s", 0, GROUP, &first.token);
    assert_eq!(acked, AckResult::Acked);
    poll(&mut e);
    let of_both = [stat(kind.stream, GROUP, [2 + 1, 3 + 3, 1, 2 + 1])];
    assert_eq!(e.group_consumer_stats(), of_both);

    // The list goes by the names of the streams, whatever kind they are of.
    for stream in ["", "a", "t"] {
        e.declare_stream(stream).unwrap();
        e.subscribe(&Subscription::to(stream, GROUP), CONSUMER)
            .unwrap();
    }
    let list = e.group_consumer_stats().into_iter();
    let streams: Vec<String> = list.map(|stat| stat.stream).collect();
    assert_eq!(streams, ["", "a", "s", "t"]);
}

/// Two streams can have groups with the same name. Those of the default stream come first.
#[test]
fn only_so_many_groups_are_listed_on_their_own() {
    const EACH: usize = MAX_LISTED_GROUPS / 2 + 2;
    let [kind, ..] = kinds::<Fs>();
    let mut e = start(&kind, &Fs::new());
    let streams = ["", "a", "b"];
    for (messages, stream) in streams.into_iter().enumerate() {
        e.declare_stream(stream).unwrap();
        for _ in 0..=messages {
            publish_to(&mut e, stream, b"");
        }
        for number in 0..EACH {
            let group = format!("{number:04}");
            e.subscribe(&Subscription::to(stream, &group), CONSUMER)
                .unwrap();
        }
    }
    let list = e.group_consumer_stats();
    let expected = streams.into_iter().zip(1..).flat_map(|(stream, lag)| {
        (0..EACH).map(move |number| stat(stream, &format!("{number:04}"), [0, lag, 0, 0]))
    });
    let expected: Vec<GroupConsumerStat> = expected.take(MAX_LISTED_GROUPS).collect();
    assert_eq!(list[..MAX_LISTED_GROUPS], expected);
    let other = OTHER_STREAM_LABEL;
    let rest = &list[MAX_LISTED_GROUPS..];
    assert_eq!(rest, [stat(other, other, [0, 3, 0, 0])]);

    // The entry for the rest shows if one of these groups falls behind, and what all of them do.
    let numbers = [EACH - 1, EACH - 2, EACH - 3];
    for (number, is_confirmed) in numbers.into_iter().zip([true, true, false]) {
        let group = format!("{number:04}");
        let poll = e.poll_in_stream_member("b", &group, CONSUMER, 0).unwrap();
        if is_confirmed {
            let acked = e.ack_in_stream("b", &group, &message(poll).token);
            assert_eq!(acked, AckResult::Acked);
        }
    }
    let rest = &e.group_consumer_stats()[MAX_LISTED_GROUPS..];
    assert_eq!(rest, [stat(other, other, [0, 3, 1, 2])]);
}
