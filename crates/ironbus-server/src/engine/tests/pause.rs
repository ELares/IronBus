// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for pausing a group. This is the same for every kind of stream.

use super::consumer::{Fs, Rig, GROUP};
use super::*;
use ironbus_proto::message::AckOp;

impl Rig<Fs> {
    /// Pauses the group and checks when it goes on.
    pub(super) fn pause(&mut self, pause_ms: u64) {
        let now = self.clock.now_monotonic_nanos();
        let paused = self
            .e
            .pause_group_in_stream(self.kind.stream, GROUP, pause_ms);
        assert_eq!(paused.unwrap(), now + pause_ms * MS, "{}", self.kind.name);
    }

    /// The first message that has not been deleted.
    fn earliest(&self) -> u64 {
        match &self.e.shared_wal {
            Some(wal) => wal.stream_earliest(&sid(self.kind.stream)),
            None => self.kind.log(&self.e).earliest_offset().get(),
        }
    }
}

/// While a group is paused, its consumers get nothing, but they can settle what they hold.
#[test]
fn a_paused_group_gets_nothing() {
    for kind in kinds() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let name = rig.kind.name;
        // The pause begins when it is asked for, and not when the broker was started.
        rig.clock.advance_millis(5000);
        let first = rig.take(0, 1);
        rig.pause(1000);
        rig.clock.advance_millis(999);
        assert!(rig.is_idle(), "{name}");
        rig.settles(&first, AckOp::Ack);
        assert_eq!(rig.position(), 1, "{name}");
        rig.clock.advance_millis(1);
        let second = rig.take(1, 1);
        rig.settles(&second, AckOp::Nack);
        // The last word counts.
        rig.pause(1000);
        rig.pause(1);
        assert!(rig.is_idle(), "{name}");
        rig.clock.advance_millis(1);
        let second = rig.take(1, 2);
        rig.settles(&second, AckOp::Nack);
        rig.pause(1000);
        rig.pause(0);
        rig.take(1, 3);
    }
}

/// A group can be paused before it has any consumers, and in each partition or priority level at once.
#[test]
fn a_pause_is_for_the_whole_stream() {
    let mut e = open(config(10, 5));
    let count = PartitionCount::new(3).unwrap();
    e.declare_partitioned_stream("parts", 3).unwrap();
    e.declare_priority_stream("levels", 3).unwrap();
    for part in 0..3 {
        let key = key_for_partition(part, count);
        e.produce_in_stream("parts", &part_keyed(&key, b""))
            .unwrap();
        let level = u8::try_from(part).unwrap();
        e.produce_in_stream_prioritized("levels", &part_keyed(b"", &[level]), level)
            .unwrap();
    }
    for stream in ["parts", "levels"] {
        assert_eq!(e.pause_group_in_stream(stream, "g", 1).unwrap(), MS);
    }
    for now in [0, MS - 1] {
        for part in 0..3 {
            let poll = e.poll_partition("parts", part, "g", now).unwrap();
            assert!(matches!(poll, Poll::Idle), "{part}: {poll:?}");
        }
        let poll = e.poll_priority("levels", "g", now).unwrap();
        assert!(matches!(poll, Poll::Idle), "{poll:?}");
    }
    for part in 0..3 {
        message(e.poll_partition("parts", part, "g", MS).unwrap());
    }
    for level in [2, 1, 0] {
        let next = message(e.poll_priority("levels", "g", MS).unwrap());
        assert_eq!(next.record.payload[..], [level]);
    }
    // Other groups go on.
    message(e.poll_partition("parts", 0, "other", 0).unwrap());
    message(e.poll_priority("levels", "other", 0).unwrap());
}

/// If a group cannot be paused everywhere, it is paused nowhere.
#[test]
fn a_pause_that_is_refused_changes_nothing() {
    for kind in kinds::<Fs>() {
        let config = EngineConfig {
            max_groups: 1,
            ..config(10, 5)
        };
        let mut rig = Rig::new(kind, Fs::new(), config);
        let (name, stream) = (rig.kind.name, rig.kind.stream);
        // The default stream always has the group without a name. Each partition can have one, and here only the second
        // one has it.
        if !stream.is_empty() {
            rig.take(0, 1);
        }
        let refused = rig.e.pause_group_in_stream(stream, "other", 1);
        let is_refused = matches!(refused, Err(EngineError::TooManyGroups { max: 1 }));
        assert!(is_refused, "{name}: {refused:?}");
        for log in rig.e.logs_with_groups() {
            let (groups, _) = rig.e.groups_of(&log).unwrap();
            let is_paused = groups.values().any(|g| g.paused.is_some());
            assert!(!is_paused, "{name}: {log:?}");
        }
    }
}

/// All consumers that have not said which group they are in would stop. And a pause does not create a stream.
#[test]
fn only_a_group_with_a_name_can_be_paused() {
    for kind in kinds::<Fs>() {
        let mut rig = Rig::new(kind, Fs::new(), config(10, 5));
        let (name, stream) = (rig.kind.name, rig.kind.stream);
        for group in ["", "two words"] {
            let refused = rig.e.pause_group_in_stream(stream, group, 1);
            let is_refused = matches!(refused, Err(EngineError::InvalidGroupName));
            assert!(is_refused, "{name}: {refused:?}");
        }
        let refused = rig.e.pause_group_in_stream("missing", GROUP, 1);
        let is_refused = matches!(refused, Err(EngineError::UnknownStream { .. }));
        assert!(is_refused, "{name}: {refused:?}");
        assert!(!rig.e.stream_exists("missing"), "{name}");
        rig.take(0, 1);
    }
}

/// A pause is not reading. So a group that has only been paused does not keep messages from being deleted, and a wrong
/// name does no harm. Once it has asked for messages, it keeps them, also if it got none because of the pause.
#[test]
fn a_pause_alone_keeps_no_messages() {
    for reads in ["never", "before", "meanwhile", "after"] {
        for kind in kinds::<Fs>() {
            let config = EngineConfig {
                max_messages: 1,
                ..config_disk_full(0, DiskFullPolicy::DropNew)
            };
            let mut rig = Rig::open(kind, Fs::new(), config);
            let name = rig.kind.name;
            rig.kind.publish(&mut rig.e, 0).unwrap();
            if reads == "before" {
                rig.take(0, 1);
            }
            // Twice, because the group exists then.
            rig.pause(1000);
            rig.pause(1000);
            if reads == "meanwhile" {
                assert!(rig.is_idle(), "{name}");
            }
            if reads == "after" {
                rig.pause(0);
                rig.take(0, 1);
            }
            for number in 1..20 {
                rig.kind.publish(&mut rig.e, number).unwrap();
            }
            assert_eq!(rig.earliest() > 0, reads == "never", "{name}, {reads}");
        }
    }
}

/// Once the pause is over, such a group need not stay in memory. Nothing is left of it then, so it still keeps no
/// messages.
#[test]
fn a_group_that_was_only_paused_leaves_nothing_behind() {
    for kind in kinds::<Fs>() {
        let config = EngineConfig {
            max_messages: 1,
            max_open_streams: 1,
            group_idle_evict_ms: 1,
            ..config_disk_full(0, DiskFullPolicy::DropNew)
        };
        let mut rig = Rig::open(kind, Fs::new(), config);
        let (name, log) = (rig.kind.name, rig.kind.log_id());
        rig.pause(1000);
        rig.pause(0);
        // Only one stream can be open, and a group of the default stream can go if nobody uses it.
        rig.clock.advance_millis(2);
        rig.e.declare_stream("another").unwrap();
        rig.e.sweep_idle_groups(rig.clock.now_monotonic_nanos());
        let is_gone = rig.e.group_at(&log, GROUP).is_none();
        assert_eq!(is_gone, ["default", "named"].contains(&name), "{name}");
        rig.e.checkpoint_all_groups().unwrap();
        assert!(!rig.e.is_saved(&log, GROUP).unwrap(), "{name}");
        for number in 0..20 {
            rig.kind.publish(&mut rig.e, number).unwrap();
        }
        assert!(rig.earliest() > 0, "{name}");
    }
}

/// A group that has read before is not in memory any more once it is evicted. A pause brings it back, and it still keeps
/// its messages.
#[test]
fn a_paused_group_that_was_evicted_keeps_its_messages() {
    let config = EngineConfig {
        max_messages: 1,
        group_idle_evict_ms: 1,
        ..config_disk_full(0, DiskFullPolicy::DropNew)
    };
    let kind = kinds().into_iter().next().unwrap();
    let mut rig = Rig::open(kind, Fs::new(), config);
    rig.kind.publish(&mut rig.e, 0).unwrap();
    let token = rig.take(0, 1);
    rig.settles(&token, AckOp::Ack);
    rig.e.sweep_idle_groups(MS);
    assert!(!rig.e.has_group(GROUP));
    rig.pause(1000);
    assert_eq!(rig.position(), 1);
    for number in 1..20 {
        rig.kind.publish(&mut rig.e, number).unwrap();
    }
    assert!(rig.earliest() <= 1);
    rig.clock.advance_millis(1000);
    rig.take(1, 1);
}

/// The same for a group that has not confirmed anything yet. All that version 0.1.0 leaves on the disk about it is how often its
/// messages were delivered. A start leaves it there if other streams are open instead.
#[test]
fn a_paused_group_that_has_confirmed_nothing_keeps_its_messages() {
    let fs = Fs::new();
    let mut config = EngineConfig {
        max_messages: 1,
        ..config_disk_full(0, DiskFullPolicy::DropNew)
    };
    let named = || kinds().into_iter().nth(1).unwrap();
    let mut rig = Rig::open(named(), fs.clone(), config.clone());
    rig.e.declare_stream("t").unwrap();
    rig.kind.publish(&mut rig.e, 0).unwrap();
    rig.take(0, 1);
    rig.e.checkpoint_all_groups().unwrap();
    let files = rig.e.named_stream_dir(&sid("s")).unwrap().unwrap();
    files.remove(&group_checkpoint_name(GROUP)).unwrap();
    assert!(files.exists(&group_attempts_name(GROUP)).unwrap());
    drop(rig);

    config.max_open_streams = 1;
    let clock = Arc::new(ManualClock::new());
    let e = Engine::open(fs, Arc::clone(&clock), config).unwrap();
    let kind = named();
    let mut rig = Rig { kind, e, clock };
    assert!(!rig.e.is_named_stream_resident("s"));
    rig.pause(1000);
    for number in 1..20 {
        rig.kind.publish(&mut rig.e, number).unwrap();
    }
    assert_eq!(rig.earliest(), 0);
    rig.clock.advance_millis(1000);
    rig.take(0, 2);
}

/// Whoever pauses a group, or ends a pause, uses it. So it does not leave the memory at once.
#[test]
fn a_group_is_in_use_when_it_is_paused() {
    let config = config_with_idle_evict_ms(10);
    let kind = kinds().into_iter().next().unwrap();
    let mut rig = Rig::new(kind, Fs::new(), config);
    for number in [0, 1] {
        let token = rig.take(number, 1);
        rig.settles(&token, AckOp::Ack);
    }
    rig.clock.advance_millis(9);
    rig.pause(0);
    for (now, is_there) in [(18, true), (19, false)] {
        rig.e.sweep_idle_groups(now * MS);
        assert_eq!(rig.e.has_group(GROUP), is_there, "{now}");
    }
}
