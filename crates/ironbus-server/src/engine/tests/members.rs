// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for who reads a group, and how: its consumers and its modes. Neither is on the disk.

use super::consumer::{Fs, CONSUMER, GROUP, OTHER};
use super::*;

/// After this time, a group is idle.
const IDLE_MS: u64 = 10;
const LATER: u64 = 2 * IDLE_MS * 1_000_000;

fn start(mode: StorageMode) -> TestEngine<Fs> {
    let config = EngineConfig {
        group_idle_evict_ms: IDLE_MS,
        storage_mode: mode,
        ..config(10, 5)
    };
    Engine::open(Fs::new(), Arc::new(ManualClock::new()), config).unwrap()
}

/// Brokers with a stream of each kind, and one message in it.
fn brokers() -> Vec<(Kind<Fs>, TestEngine<Fs>)> {
    let with_message = |kind: Kind<Fs>| {
        let mut e = start(kind.storage_mode);
        (kind.declare)(&mut e).unwrap();
        kind.publish(&mut e, 0).unwrap();
        (kind, e)
    };
    kinds().into_iter().map(with_message).collect()
}

/// The brokers with a stream that has one log, and what an ordinary consumer of [`GROUP`] asks for there.
fn brokers_with_one_log() -> Vec<(&'static str, Subscription<'static>, TestEngine<Fs>)> {
    let brokers = brokers().into_iter().take(3);
    brokers
        .map(|(kind, e)| (kind.name, Subscription::to(kind.stream, GROUP), e))
        .collect()
}

fn filtered<'a>(to: &Subscription<'a>, filter: &'a str) -> Subscription<'a> {
    Subscription {
        filter: Some(filter),
        ..*to
    }
}

fn streaming<'a>(to: &Subscription<'a>) -> Subscription<'a> {
    Subscription {
        streaming: Streaming::IfPossible,
        ..*to
    }
}

fn only_streaming<'a>(to: &Subscription<'a>) -> Subscription<'a> {
    Subscription {
        streaming: Streaming::Only,
        ..*to
    }
}

/// What a consumer of `group` asks for that only wants new messages.
fn only_new<'a, F: Filesystem + Clone>(kind: &Kind<F>, group: &'a str) -> Subscription<'a> {
    let partition = match kind.group(group).part {
        StreamPart::Partition(partition) => Some(partition),
        _ => None,
    };
    Subscription {
        partition,
        only_new: true,
        ..Subscription::to(kind.stream, group)
    }
}

/// How many consumers the group has, or `None` if there is no such group.
fn consumers(e: &TestEngine<Fs>, to: &Subscription<'_>) -> Option<usize> {
    let log = LogId::whole(to.stream).unwrap();
    e.group_at(&log, to.group).map(|g| g.subscribers.len())
}

/// The first message that retention keeps for the groups of the stream. There is one message, so 1 means none.
fn first_kept(e: &TestEngine<Fs>, to: &Subscription<'_>) -> u64 {
    e.first_needed(&LogId::whole(to.stream).unwrap(), 1)
}

/// A new group knows its first consumer, too. The messages are kept for them, and if they leave without having read
/// anything, there is no such group.
#[test]
fn the_group_is_there_as_soon_as_it_has_a_consumer() {
    for (name, to, mut e) in brokers_with_one_log() {
        for to in [to, ephemeral(to.stream, to.group)] {
            assert_eq!(
                (consumers(&e, &to), first_kept(&e, &to)),
                (None, 1),
                "{name}"
            );
            for (member, count) in [(CONSUMER, 1), (OTHER, 2), (CONSUMER, 2)] {
                assert_eq!(e.subscribe(&to, member).unwrap(), StreamPart::Whole);
                assert_eq!(consumers(&e, &to), Some(count), "{name}");
                assert_eq!(first_kept(&e, &to), 0, "{name}");
            }
            e.unsubscribe(to.stream, to.group, CONSUMER);
            e.unsubscribe(to.stream, to.group, CONSUMER);
            assert_eq!(
                (consumers(&e, &to), first_kept(&e, &to)),
                (Some(1), 0),
                "{name}"
            );
            e.unsubscribe(to.stream, to.group, OTHER);
            assert_eq!(
                (consumers(&e, &to), first_kept(&e, &to)),
                (None, 1),
                "{name}"
            );
        }
    }
}

/// A group that somebody has read keeps its position and its messages. An ephemeral one ends.
#[test]
fn a_group_that_has_been_read_stays_unless_it_is_ephemeral() {
    for (name, to, mut e) in brokers_with_one_log() {
        for (to, is_kept) in [(ephemeral(to.stream, to.group), false), (to, true)] {
            e.subscribe(&to, CONSUMER).unwrap();
            let poll = e.poll_in_stream_member(to.stream, GROUP, CONSUMER, 0);
            assert!(matches!(poll.unwrap(), Poll::Message(_)), "{name}");
            e.unsubscribe(to.stream, GROUP, CONSUMER);
            assert_eq!(consumers(&e, &to), is_kept.then_some(0), "{name}");
            assert_eq!(first_kept(&e, &to), u64::from(!is_kept), "{name}");
        }
    }
}

/// Reads one message in an ephemeral group and confirms it.
fn confirm_one(e: &mut TestEngine<Fs>, stream: &str) {
    e.subscribe(&ephemeral(stream, GROUP), CONSUMER).unwrap();
    let poll = e.poll_in_stream_member(stream, GROUP, CONSUMER, 0);
    let ack = e.ack_in_stream(stream, GROUP, &message(poll.unwrap()).token);
    assert_eq!(ack, AckResult::Acked, "{stream:?}");
}

/// How far [`GROUP`] lags behind, and how many messages it has confirmed, if the metrics have it.
pub(super) fn in_metrics(e: &TestEngine<Fs>) -> (Option<u64>, Option<u64>) {
    let (mut lag, mut confirmed) = (None, None);
    let lags = e.registry.consumer_lag();
    lags.for_each_series(|group, messages| {
        lag = (group == GROUP).then_some(messages).or(lag);
    });
    let counts = e.registry.throughput();
    counts.for_each_series(|group, _, messages| {
        confirmed = (group == GROUP).then_some(messages).or(confirmed);
    });
    (lag, confirmed)
}

/// Otherwise, its lag would grow for good, and once there have been many such groups, there would be no room for others.
#[test]
fn an_ephemeral_group_that_is_gone_is_not_in_the_metrics() {
    for (name, to, mut e) in brokers_with_one_log() {
        for round in 1..4 {
            confirm_one(&mut e, to.stream);
            publish_to(&mut e, to.stream, b"");
            // Only the default stream has a metric for the lag of each group.
            let lag = to.stream.is_empty().then_some(round);
            assert_eq!(in_metrics(&e), (lag, Some(1)), "{name}");
            e.unsubscribe(to.stream, GROUP, CONSUMER);
            assert_eq!(in_metrics(&e), (None, None), "{name}");
        }
    }
}

/// Groups with the same name in different streams count together. They do so until the last one is gone.
#[test]
fn the_metrics_know_a_group_as_long_as_a_stream_has_it() {
    let mut e = start(StorageMode::PerStreamLogs);
    for stream in ["", "a", "b"] {
        publish_to(&mut e, stream, b"");
        confirm_one(&mut e, stream);
    }
    assert_eq!(in_metrics(&e), (Some(0), Some(3)));
    e.unsubscribe("a", GROUP, CONSUMER);
    assert_eq!(in_metrics(&e), (Some(0), Some(3)));
    e.unsubscribe("", GROUP, CONSUMER);
    assert_eq!(in_metrics(&e), (None, Some(3)));
    e.unsubscribe("b", GROUP, CONSUMER);
    assert_eq!(in_metrics(&e), (None, None));
}

/// The group is on the disk only. If a consumer comes and leaves without having read anything, that is so again, and
/// retention still keeps its messages. An `Unsub` can give them up then.
#[test]
fn a_consumer_that_reads_nothing_leaves_everything_as_it_was() {
    let mut e = start(StorageMode::PerStreamLogs);
    e.produce(&append_at(b"done")).unwrap();
    let done = message(e.poll_in(GROUP, 0).unwrap());
    assert_eq!(e.ack_in(GROUP, &done.token), AckResult::Acked);
    let files = e.log.filesystem().clone();
    let is_on_disk = |e: &TestEngine<Fs>| !e.has_group(GROUP) && e.min_committed_offset() == 1;
    e.sweep_idle_groups(LATER);
    e.produce(&append_at(b"new")).unwrap();
    assert!(is_on_disk(&e));

    let saved = files.list().unwrap();
    let to = Subscription::to("", GROUP);
    for member in [CONSUMER, OTHER] {
        e.subscribe(&to, member).unwrap();
        assert_eq!(e.committed_offset_in(GROUP), Offset::new(1));
        assert_eq!(e.min_committed_offset(), 1);
        e.unsubscribe("", GROUP, member);
        assert!(is_on_disk(&e));
    }
    // It keeps its position, so it cannot become an ephemeral one.
    let refused = e.subscribe(&ephemeral("", GROUP), CONSUMER);
    let is_conflict = |e: &_| matches!(e, EngineError::EphemeralGroupConflict { .. });
    assert!(refused.is_err_and(|e| is_conflict(&e)));
    assert!(is_on_disk(&e));
    assert_eq!(files.list().unwrap(), saved);

    assert!(!e.evict_group_if_idle(GROUP));
    assert_eq!(e.min_committed_offset(), 2);
    e.subscribe(&to, CONSUMER).unwrap();
    assert_eq!(
        &message(e.poll_in(GROUP, 0).unwrap()).record.payload[..],
        b"new"
    );
}

/// One of its consumers cannot give up the position of the others. Retention would delete messages that they have not read.
#[test]
fn a_group_stays_as_long_as_it_has_consumers() {
    let mut e = start(StorageMode::PerStreamLogs);
    for member in [CONSUMER, OTHER] {
        e.subscribe(&Subscription::to("", GROUP), member).unwrap();
    }
    assert!(matches!(e.poll_in(GROUP, 0).unwrap(), Poll::Idle));
    for member in [CONSUMER, OTHER] {
        assert!(!e.evict_group_if_idle(GROUP));
        e.sweep_idle_groups(LATER);
        assert!(e.has_group(GROUP));
        e.unsubscribe("", GROUP, member);
    }
    assert!(e.evict_group_if_idle(GROUP));
}

/// A new filter counts for all, and whoever says nothing about it takes over that of the others. It ends with the last one.
#[test]
fn the_consumers_share_a_filter() {
    for (name, to, mut e) in brokers_with_one_log().into_iter().take(2) {
        let other = filtered(&to, "b.*");
        let mut filter_after = |to: &Subscription<'_>, member| {
            e.subscribe(to, member).unwrap();
            let filter = e.subject_filter_in_stream(to.stream, GROUP);
            filter.map(str::to_string)
        };
        assert_eq!(filter_after(&to, CONSUMER), None, "{name}");
        assert_eq!(filter_after(&filtered(&to, "a.*"), OTHER).unwrap(), "a.*");
        assert_eq!(filter_after(&to, CONSUMER).unwrap(), "a.*", "{name}");
        assert_eq!(filter_after(&other, CONSUMER).unwrap(), "b.*", "{name}");
        assert_eq!(filter_after(&to, OTHER).unwrap(), "b.*", "{name}");
        e.unsubscribe(to.stream, GROUP, OTHER);
        assert_eq!(e.subject_filter_in_stream(to.stream, GROUP), Some("b.*"));
        // The only consumer wants everything now.
        e.subscribe(&to, CONSUMER).unwrap();
        assert_eq!(e.subject_filter_in_stream(to.stream, GROUP), None, "{name}");
    }
}

/// Otherwise, the next consumer would silently get only some of the messages, and a group with a mode could never go.
#[test]
fn the_wishes_of_consumers_end_with_the_last_one() {
    let mut e = start(StorageMode::PerStreamLogs);
    let to = Subscription::to("", GROUP);
    let is_granted = |e: &TestEngine<Fs>, wish| match wish {
        "filter" => e.subject_filter_in_stream("", GROUP).is_some(),
        _ => e.is_streaming_in_stream("", GROUP),
    };
    for (name, wish) in [
        ("filter", filtered(&to, "a.*")),
        ("streaming", streaming(&to)),
    ] {
        e.subscribe(&wish, CONSUMER).unwrap();
        e.subscribe(&to, OTHER).unwrap();
        assert!(matches!(e.poll_in(GROUP, 0).unwrap(), Poll::Idle));
        e.unsubscribe("", GROUP, CONSUMER);
        assert!(
            is_granted(&e, name),
            "{name}: others can have the same wish"
        );
        e.unsubscribe("", GROUP, OTHER);
        assert!(e.has_group(GROUP) && !is_granted(&e, name), "{name}");
        e.sweep_idle_groups(LATER);
        assert!(!e.has_group(GROUP), "{name}");
    }
}

/// These come from the operator, so the disk does not know them, and no consumer says them again.
#[test]
fn a_mode_that_the_operator_wants_stays() {
    let mut e = start(StorageMode::PerStreamLogs);
    e.set_configured_key_shared_groups(["keys".to_string()]);
    e.set_broadcast_in("single", true).unwrap();
    for group in ["keys", "single"] {
        e.subscribe(&Subscription::to("", group), CONSUMER).unwrap();
        assert!(matches!(e.poll_in(group, 0).unwrap(), Poll::Idle));
        e.unsubscribe("", group, CONSUMER);
        e.sweep_idle_groups(LATER);
        assert!(!e.evict_group_if_idle(group), "{group}");
    }
    assert_eq!(e.key_ordering_in_stream("", "keys"), KeyOrdering::KeyShared);
    assert!(e.is_broadcast_in("single"));
}

/// Such a fetch does not look at the filter, so it would also give out the messages that the group must not get.
#[test]
fn nobody_reads_many_messages_at_once_past_a_filter() {
    let window = Window::new(Offset::ZERO, 10, None);
    for (name, to, mut e) in brokers_with_one_log().into_iter().take(2) {
        let both = streaming(&filtered(&to, "a.*"));
        for (first, second) in [(streaming(&to), filtered(&to, "a.*")), (both, both)] {
            for (to, member) in [(first, CONSUMER), (second, OTHER)] {
                e.subscribe(&to, member).unwrap();
            }
            let mut read = || e.stream_fetch_in_stream(to.stream, GROUP, CONSUMER, window);
            let is_refused = |e| matches!(e, EngineError::NotStreaming);
            assert!(read().is_err_and(is_refused), "{name}");
            assert!(!e.is_streaming_in_stream(to.stream, GROUP), "{name}");
            for member in [OTHER, CONSUMER] {
                e.unsubscribe(to.stream, GROUP, member);
            }
        }
        e.subscribe(&streaming(&to), CONSUMER).unwrap();
        let read = e.stream_fetch_in_stream(to.stream, GROUP, CONSUMER, window);
        assert_eq!(read.unwrap().records.len(), 1, "{name}");
    }
}

/// In the log that all named streams share, the messages of one of them are not next to each other. The consumer gets them
/// one by one there.
#[test]
fn a_group_in_the_shared_log_is_no_streaming_one() {
    let (name, to, mut e) = brokers_with_one_log().pop().unwrap();
    assert_eq!(name, "shared");
    e.subscribe(&streaming(&to), CONSUMER).unwrap();
    assert!(!e.is_streaming_in_stream(to.stream, GROUP));
    let poll = e.poll_in_stream_member(to.stream, GROUP, CONSUMER, 0);
    assert!(matches!(poll.unwrap(), Poll::Message(_)));
    let refused = e.subscribe(&filtered(&to, "a.*"), CONSUMER);
    assert!(matches!(refused, Err(EngineError::Storage(_))));
}

/// Whether a group is ephemeral is up to its first consumer. It can change its mind as long as nobody has read or paused the
/// group.
#[test]
fn a_group_is_ephemeral_or_not() {
    let is_conflict = |e: EngineError| matches!(e, EngineError::EphemeralGroupConflict { .. });
    for (name, to, mut e) in brokers_with_one_log() {
        let to = [to, ephemeral(to.stream, GROUP)];
        for (one, another) in [(to[0], to[1]), (to[1], to[0])] {
            let stream = one.stream;
            for wish in [another, one] {
                e.subscribe(&wish, CONSUMER).unwrap();
                assert_eq!(e.is_ephemeral_in_stream(stream, GROUP), wish.is_ephemeral);
            }
            assert!(
                e.subscribe(&another, OTHER).is_err_and(is_conflict),
                "{name}"
            );
            assert!(e.poll_in_stream_member(stream, GROUP, CONSUMER, 0).is_ok());
            assert!(
                e.subscribe(&another, CONSUMER).is_err_and(is_conflict),
                "{name}"
            );
            assert_eq!(consumers(&e, &one), Some(1), "{name}");
            assert_eq!(e.is_ephemeral_in_stream(stream, GROUP), one.is_ephemeral);
            e.unsubscribe(stream, GROUP, CONSUMER);
            if !one.is_ephemeral {
                assert!(
                    e.subscribe(&another, OTHER).is_err_and(is_conflict),
                    "{name}"
                );
                // The next round needs a new group.
                e.forget_group(&LogId::whole(stream).unwrap(), GROUP);
            }
        }
        // The pause is for a group that stays, and would end with the last consumer.
        e.pause_group_in_stream(to[0].stream, "paused", 5).unwrap();
        let refused = e.subscribe(&ephemeral(to[0].stream, "paused"), CONSUMER);
        assert!(refused.is_err_and(is_conflict), "{name}");
    }
}

/// Partitions and priority levels have groups of their own, which have no modes. A consumer hears at once if it asks for
/// something that is not there.
#[test]
fn a_consumer_hears_what_it_cannot_subscribe_to() {
    use StreamPart::{Levels, Partition, Whole};
    for (kind, mut e) in brokers() {
        let to = Subscription::to(kind.stream, GROUP);
        let of = |partition| Subscription {
            partition: Some(partition),
            ..to
        };
        let expected = match kind.name {
            "partitioned" => [None, Some(Partition(1)), None],
            "priority" => [Some(Levels), None, None],
            _ => [Some(Whole), None, None],
        };
        for (to, expected) in [to, of(1), of(2)].into_iter().zip(expected) {
            match (e.subscribe(&to, CONSUMER), expected) {
                (Ok(part), Some(expected)) => assert_eq!(part, expected, "{}", kind.name),
                (Err(EngineError::UnsupportedSubscription { .. }), None) => {}
                (other, _) => panic!("{}: {other:?}, not {expected:?}", kind.name),
            }
            let Some(part) = expected.filter(|part| *part != Whole) else {
                continue;
            };
            let is_unsupported =
                |e: EngineError| matches!(e, EngineError::UnsupportedSubscription { .. });
            let for_a_while = Subscription {
                is_ephemeral: true,
                ..to
            };
            for to in [for_a_while, filtered(&to, "a.*")] {
                assert!(
                    e.subscribe(&to, CONSUMER).is_err_and(is_unsupported),
                    "{part:?}"
                );
            }
            let bad_name = Subscription { group: "", ..to };
            let refused = e.subscribe(&bad_name, CONSUMER);
            assert!(matches!(refused, Err(EngineError::InvalidGroupName)));
        }
    }
}

/// There is no new group then, and no new consumer in one that is there.
#[test]
fn a_subscription_that_is_refused_changes_nothing() {
    for (name, to, mut e) in brokers_with_one_log() {
        // In the default stream, the group without a name is always there.
        e.max_groups = 1 + usize::from(to.stream.is_empty());
        e.subscribe(&to, CONSUMER).unwrap();
        let with = |group| Subscription { group, ..to };
        let refused = [
            e.subscribe(&with("another"), OTHER),
            e.subscribe(&with("has space"), OTHER),
            e.subscribe(&ephemeral(to.stream, ""), OTHER),
            e.subscribe(&filtered(&to, "a..b"), OTHER),
            e.subscribe(
                &Subscription {
                    stream: "none",
                    ..to
                },
                OTHER,
            ),
            e.subscribe(
                &Subscription {
                    stream: "has space",
                    ..to
                },
                OTHER,
            ),
        ];
        let codes = refused.map(|result| result.unwrap_err().code().as_str());
        let expected = [
            "ERR_TOO_MANY_GROUPS",
            "ERR_INVALID_GROUP_NAME",
            "ERR_INVALID_GROUP_NAME",
            "ERR_INVALID_SUBJECT",
            "ERR_UNKNOWN_STREAM",
            "ERR_INVALID_STREAM_NAME",
        ];
        assert_eq!(codes, expected, "{name}");
        assert_eq!(consumers(&e, &to), Some(1), "{name}");
        assert_eq!(e.subject_filter_in_stream(to.stream, GROUP), None, "{name}");
        assert!(!e.stream_exists("none"));
    }
}

/// When nobody uses a group for a while, only the disk still knows it. A pause brings it back into memory, although nobody reads
/// it yet. Its messages must stay all the time.
#[test]
fn a_pause_does_not_give_up_the_messages_of_a_group() {
    let mut e = open(config_with_idle_evict_ms(10));
    produce(&mut e, b"message");
    drain_named(&mut e, "g", 0);
    drain_named(&mut e, "other", 11 * MS);
    assert!(!e.has_group("g"));
    produce(&mut e, b"message");
    drain_named(&mut e, "other", 11 * MS);
    assert_eq!(e.min_committed_offset(), 1);
    e.pause_group_in("g", 1_000).unwrap();
    assert!(e.has_group("g"));
    assert_eq!(e.min_committed_offset(), 1);
}

/// Whoever only wants to stream does not become a consumer of a group that cannot do it.
#[test]
fn a_consumer_that_only_wants_to_stream_is_refused_where_that_does_not_work() {
    for (kind, mut e) in brokers() {
        let partition = (kind.name == "partitioned").then_some(1);
        for partition in [None, partition] {
            let to = Subscription {
                partition,
                ..Subscription::to(kind.stream, GROUP)
            };
            let can_stream = ["default", "named"].contains(&kind.name);
            let case = format!("{}, {partition:?}", kind.name);
            match e.subscribe(&only_streaming(&to), CONSUMER) {
                Ok(_) => assert!(can_stream, "{case}"),
                Err(EngineError::UnsupportedSubscription { reason, .. }) => {
                    assert!(!can_stream, "{case}: {reason}");
                    assert!(
                        reason.starts_with("groups cannot stream"),
                        "{case}: {reason}"
                    );
                    assert_eq!(consumers(&e, &to), None, "{case}");
                }
                Err(error) => panic!("{case}: {error}"),
            }
        }
    }
}

/// A group with a filter cannot stream, because its consumers would also get messages that the filter does not match.
#[test]
fn a_consumer_that_only_wants_to_stream_does_not_join_a_group_with_a_filter() {
    for (name, to, mut e) in brokers_with_one_log().into_iter().take(2) {
        let refused = |result| {
            let filter = "groups cannot stream if they have a filter";
            matches!(result, Err(EngineError::UnsupportedSubscription { reason, .. }) if reason == filter)
        };
        let both = only_streaming(&filtered(&to, "a.*"));
        assert!(refused(e.subscribe(&both, CONSUMER)), "{name}");
        assert_eq!(consumers(&e, &to), None, "{name}");

        e.subscribe(&filtered(&to, "a.*"), OTHER).unwrap();
        assert!(
            refused(e.subscribe(&only_streaming(&to), CONSUMER)),
            "{name}"
        );
        assert_eq!(consumers(&e, &to), Some(1), "{name}");
        // The other one can change its mind, and the filter goes with the last one that wants it.
        e.subscribe(&only_streaming(&to), OTHER).unwrap();
        assert!(e.is_streaming_in_stream(to.stream, GROUP), "{name}");
        e.subscribe(&only_streaming(&to), CONSUMER).unwrap();
        assert_eq!(consumers(&e, &to), Some(2), "{name}");
    }
}

/// Such a group is there from then on. If the broker crashes before anybody has read anything, it still knows where the group
/// has started.
#[test]
fn a_new_group_can_start_with_the_new_messages() {
    for (kind, group) in kinds_and_groups::<Fs>() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let clock = Arc::new(ManualClock::new());
        // An empty stream has no old messages, but it also has an end.
        for end in 0..3 {
            let fs = Fs::new();
            let open = || Engine::open(fs.clone(), Arc::clone(&clock), config.clone()).unwrap();
            let mut e = open();
            (kind.declare)(&mut e).unwrap();
            for number in 0..end {
                kind.publish(&mut e, number).unwrap();
            }
            e.subscribe(&only_new(&kind, group), CONSUMER).unwrap();
            kind.publish(&mut e, end).unwrap();
            drop(e);
            fs.simulate_power_loss();

            let mut e = open();
            kind.publish(&mut e, end + 1).unwrap();
            e.subscribe(&only_new(&kind, group), CONSUMER).unwrap();
            kind.reads(&mut e, group, end..end + 2);
            kind.reads(&mut e, "another", 0..end + 2);
        }
    }
}

/// It goes on where it is, also if only the disk knows it, or if its other consumer has not read anything yet.
#[test]
fn a_group_that_is_there_does_not_skip_messages() {
    for (kind, mut e) in brokers() {
        assert_eq!(kind.read(&mut e, GROUP), Some(0), "{}", kind.name);
        e.save_group(&kind.group(GROUP)).unwrap();
        e.sweep_idle_groups(LATER);
        if kind.name == "named" {
            e.evict_named_stream(&kind.log_id().stream).unwrap();
        }
        let is_in_memory = e.group_at(&kind.log_id(), GROUP).is_some();
        let stays = !matches!(kind.name, "default" | "named");
        assert_eq!(is_in_memory, stays, "{}", kind.name);
        kind.publish(&mut e, 1).unwrap();
        e.subscribe(&only_new(&kind, GROUP), CONSUMER).unwrap();
        kind.reads(&mut e, GROUP, 1..2);
    }
    for (name, to, mut e) in brokers_with_one_log() {
        e.subscribe(&to, CONSUMER).unwrap();
        let new = Subscription {
            only_new: true,
            ..to
        };
        e.subscribe(&new, OTHER).unwrap();
        let poll = e.poll_in_stream_member(to.stream, GROUP, OTHER, 0);
        assert_eq!(message(poll.unwrap()).offset, Offset::ZERO, "{name}");
    }
}

/// It is one group in all priority levels. The disk only knows it in those where it has confirmed a message.
#[test]
fn a_group_is_there_in_all_priority_levels() {
    let kind = kinds().into_iter().find(|kind| kind.name == "priority");
    let (kind, fs) = (kind.unwrap(), Fs::new());
    let start = || Engine::open(fs.clone(), Arc::new(ManualClock::new()), config(10, 5)).unwrap();
    let mut e = start();
    (kind.declare)(&mut e).unwrap();
    kind.publish(&mut e, 0).unwrap();
    let urgent = Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"key",
        headers: b"",
        payload: &1_u32.to_le_bytes(),
    };
    e.produce_in_stream_prioritized(kind.stream, &urgent, 1)
        .unwrap();
    assert_eq!(kind.read(&mut e, GROUP), Some(1));
    e.save_group(&kind.group(GROUP)).unwrap();
    drop(e);

    let mut e = start();
    e.subscribe(&only_new(&kind, GROUP), CONSUMER).unwrap();
    kind.reads(&mut e, GROUP, 0..1);
}

/// Nothing is left of it when its consumer has gone. So the next one starts with the messages that are new then.
#[test]
fn an_ephemeral_group_can_start_with_the_new_messages() {
    for (kind, mut e) in brokers().into_iter().take(3) {
        let to = Subscription {
            is_ephemeral: true,
            ..only_new(&kind, GROUP)
        };
        for number in [1, 3, 5] {
            e.subscribe(&to, CONSUMER).unwrap();
            assert_eq!(kind.read(&mut e, GROUP), None, "{}", kind.name);
            kind.publish(&mut e, number).unwrap();
            kind.reads(&mut e, GROUP, number..number + 1);
            assert!(!e.is_saved(&kind.log_id(), GROUP).unwrap(), "{}", kind.name);
            e.unsubscribe(kind.stream, GROUP, CONSUMER);
            kind.publish(&mut e, number + 1).unwrap();
        }
    }
}

/// Retention keeps nothing for it that is older. If nobody has read it when its consumer leaves, it still stays, because only
/// it knows which messages are new.
#[test]
fn a_group_that_starts_with_the_new_messages_only_keeps_those() {
    for (kind, mut e) in brokers().into_iter().take(3) {
        let to = only_new(&kind, GROUP);
        e.subscribe(&to, CONSUMER).unwrap();
        e.unsubscribe(kind.stream, GROUP, CONSUMER);
        kind.publish(&mut e, 1).unwrap();
        assert_eq!(e.first_needed(&kind.log_id(), 2), 1, "{}", kind.name);
        kind.reads(&mut e, GROUP, 1..2);
    }
}

/// Then the consumer hears of it, and nobody has used the group. The next time, it starts with the messages that are new then.
#[test]
fn a_group_is_as_before_if_its_start_cannot_be_saved() {
    for (kind, group) in kinds_and_groups::<FaultFs<InMemoryFs>>() {
        for is_paused in [false, true] {
            if is_paused && group.is_empty() {
                continue;
            }
            let mut refusals = 0;
            // Each change of the disk fails once, until there are no more.
            for broken in 1..20 {
                let (mut e, control, _) = open_faulty(EngineConfig {
                    storage_mode: kind.storage_mode,
                    ..config(10, 5)
                });
                (kind.declare)(&mut e).unwrap();
                kind.publish(&mut e, 0).unwrap();
                if is_paused {
                    e.pause_group_in_stream(kind.stream, group, 1).unwrap();
                }
                control.fail_change_on(broken);
                let answer = e.subscribe(&only_new(&kind, group), CONSUMER);
                if control.is_failure_pending() {
                    answer.unwrap();
                    break;
                }
                let name = format!("{}, change {broken}", kind.name);
                if answer.is_err() {
                    refusals += 1;
                    let g = e.group_at(&kind.log_id(), group);
                    assert_eq!(g.is_some(), is_paused || group.is_empty(), "{name}");
                    assert!(!g.is_some_and(|g| g.touched), "{name}");
                    assert_eq!(g.is_some_and(|g| g.paused.is_some()), is_paused, "{name}");
                    let position = g.map_or(Offset::ZERO, |g| g.backlog.committed());
                    assert_eq!(position, Offset::ZERO, "{name}");
                    // It does not keep any messages.
                    for log in e.logs_of_group(&kind.group(group)) {
                        assert_eq!(e.first_needed(&log, 9), 9, "{name}");
                    }
                    kind.publish(&mut e, 1).unwrap();
                    e.subscribe(&only_new(&kind, group), CONSUMER).unwrap();
                }
                kind.publish(&mut e, 2).unwrap();
                if is_paused {
                    e.pause_group_in_stream(kind.stream, group, 0).unwrap();
                }
                kind.reads(&mut e, group, 2..3);
            }
            assert!(refusals >= 2, "{}: {refusals}", kind.name);
        }
    }
}

/// Somebody can pause a group before its first consumer comes. That is not using it.
#[test]
fn a_paused_group_can_start_with_the_new_messages() {
    for (kind, mut e) in brokers() {
        let pause = |e: &mut TestEngine<Fs>, millis| {
            e.pause_group_in_stream(kind.stream, GROUP, millis).unwrap();
        };
        pause(&mut e, 1);
        if matches!(kind.name, "default" | "named" | "shared") {
            // It is there to stay, so this is refused, and changes nothing.
            let to = Subscription {
                is_ephemeral: true,
                ..only_new(&kind, GROUP)
            };
            let refused = e.subscribe(&to, CONSUMER);
            assert!(matches!(
                refused,
                Err(EngineError::EphemeralGroupConflict { .. })
            ));
            let position = e
                .group_at(&kind.log_id(), GROUP)
                .unwrap()
                .backlog
                .committed();
            assert_eq!(position, Offset::ZERO, "{}", kind.name);
        }
        e.subscribe(&only_new(&kind, GROUP), CONSUMER).unwrap();
        kind.publish(&mut e, 1).unwrap();
        assert_eq!(kind.read(&mut e, GROUP), None, "{}", kind.name);
        pause(&mut e, 0);
        kind.reads(&mut e, GROUP, 1..2);
    }
}
