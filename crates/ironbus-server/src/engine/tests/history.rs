// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the ids of histories: as long as the id of a stream stays the same, each offset means the same message.

use super::*;

type Fs = InMemoryFs;

const GROUP: &str = "g";
const MESSAGES: u32 = 5;

fn start(fs: &Fs, config: &EngineConfig) -> Result<TestEngine<Fs>, EngineError> {
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config.clone())
}

/// The kinds of streams that have an id: the default stream, a named one, and one in the shared log.
fn kinds_with_id() -> impl Iterator<Item = (Kind<Fs>, EngineConfig)> {
    let kinds = kinds::<Fs>().into_iter().take(3);
    kinds.map(|kind| {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(64, 5)
        };
        (kind, config)
    })
}

fn id_of(e: &mut TestEngine<Fs>, kind: &Kind<Fs>) -> HistoryId {
    e.stream_history(kind.stream).unwrap().expect(kind.name)
}

/// A disk with some messages in the stream, and its id. If `is_read`, a group has read them, and its position is saved.
fn disk_with_messages(kind: &Kind<Fs>, config: &EngineConfig, is_read: bool) -> (Fs, HistoryId) {
    let fs = Fs::new();
    let mut e = start(&fs, config).unwrap();
    (kind.declare)(&mut e).unwrap();
    for number in 0..MESSAGES {
        kind.publish(&mut e, number).unwrap();
    }
    if is_read {
        kind.reads(&mut e, GROUP, 0..MESSAGES);
        e.save_group(&kind.group(GROUP)).unwrap();
    }
    let id = id_of(&mut e, kind);
    (fs, id)
}

#[test]
fn the_id_stays_as_long_as_nothing_is_lost() {
    for (kind, config) in kinds_with_id() {
        let name = kind.name;
        let (fs, id) = disk_with_messages(&kind, &config, true);
        for round in 0..3 {
            if round == 1 {
                fs.simulate_power_loss();
            }
            let mut e = start(&fs, &config).unwrap();
            assert_eq!(id_of(&mut e, &kind), id, "{name}");
            let other = e.stream_history("other").unwrap();
            assert_eq!(other, None, "{name}: there is no such stream");
            assert!(!e.stream_exists("other"), "{name}");
            kind.publish(&mut e, 7).unwrap();
            e.checkpoint_all_groups().unwrap();
        }
        let mut e = start(&fs, &config).unwrap();
        e.declare_stream("other").unwrap();
        let other = e.stream_history("other").unwrap().unwrap();
        assert_ne!(other, id, "{name}");
    }
    // Each partition and each level has offsets of its own.
    for kind in kinds::<Fs>().into_iter().skip(3) {
        let mut e = start(&Fs::new(), &config(64, 5)).unwrap();
        (kind.declare)(&mut e).unwrap();
        assert_eq!(e.stream_history("s").unwrap(), None, "{}", kind.name);
    }
}

/// Whichever byte of the newest segment is damaged, and wherever it is cut off: if an offset means another message than before, the
/// stream has another id. Consumers have confirmed all of its messages here.
#[test]
fn no_offset_means_another_message_under_the_same_id() {
    for (kind, config) in kinds_with_id() {
        let name = kind.name;
        // How often the id has stayed, how often it has changed, and how often an offset had another message then.
        let mut counts = [0; 3];
        for is_cut in [false, true] {
            for at in 0..1000 {
                let (fs, id) = disk_with_messages(&kind, &config, true);
                let (segment, end) = newest_segment(&kind, &start(&fs, &config).unwrap());
                if at == end {
                    break;
                }
                if is_cut {
                    segment.set_len(at).unwrap();
                } else {
                    let mut byte = [0];
                    segment.read_exact_at(&mut byte, at).unwrap();
                    segment.write_all_at(&[byte[0] ^ 0xff], at).unwrap();
                }
                // It can be refused, or the stream is not available.
                let Ok(mut e) = start(&fs, &config) else {
                    continue;
                };
                let Ok(new) = e.stream_history(kind.stream) else {
                    continue;
                };
                for number in 0..MESSAGES {
                    kind.publish(&mut e, 100 + number).unwrap();
                }
                let is_other = |number: u32| {
                    let offset = Offset::new(number.into());
                    let read = kind.log(&e).read_range(offset, 1, None);
                    read.is_ok_and(|records| records[0].payload[..] != number.to_le_bytes())
                };
                let is_other = (0..MESSAGES).any(is_other);
                let has_changed = new != Some(id);
                let place = format!("{name}, byte {at}, cut off: {is_cut}");
                assert!(has_changed || !is_other, "{place}");
                counts[usize::from(has_changed)] += 1;
                counts[2] += u32::from(is_other);
                // Once the lost messages are settled, it stays.
                drop(e);
                fs.simulate_power_loss();
                let mut e = start(&fs, &config).unwrap();
                assert_eq!(e.stream_history(kind.stream).unwrap(), new, "{place}");
            }
        }
        eprintln!("{name}: {counts:?}");
        assert!(counts.iter().all(|&count| count > 50), "{name}: {counts:?}");
    }
}

/// If the end of a log is not just an unfinished write, but damaged, somebody may have read what was there, also if no group did. The
/// same goes for a log of which nothing is left.
#[test]
fn a_damaged_end_means_another_id() {
    for (kind, config) in kinds_with_id() {
        for way in ["unfinished", "damaged", "nothing left"] {
            let (fs, id) = disk_with_messages(&kind, &config, false);
            let mut e = start(&fs, &config).unwrap();
            let (segment, start_of_last) = newest_segment(&kind, &e);
            kind.publish(&mut e, MESSAGES).unwrap();
            let (_, end) = newest_segment(&kind, &e);
            drop(e);
            let len = usize::try_from(end - start_of_last).unwrap();
            match way {
                "unfinished" => segment.set_len(end - 3),
                "damaged" => segment.write_all_at(&vec![0xff; len], start_of_last),
                _ => segment.set_len(0),
            }
            .unwrap();
            let mut e = start(&fs, &config).unwrap();
            let left = if way == "nothing left" { 0 } else { MESSAGES };
            assert_eq!(kind.log(&e).next_offset().get(), u64::from(left));
            let is_same = id_of(&mut e, &kind) == id;
            assert_eq!(is_same, way == "unfinished", "{}: {way}", kind.name);
        }
    }
}

/// With a relaxed durability level, consumers get messages of the default stream that a power loss takes away. Named streams are synced
/// all the same.
#[test]
fn a_relaxed_level_gives_the_default_stream_another_id_at_each_start() {
    let fs = Fs::new();
    let level = |durability_level| EngineConfig {
        durability_level,
        ..config(64, 5)
    };
    let mut ids = Vec::new();
    let mut named = Vec::new();
    for level in [
        level(DurabilityLevel::Sync),
        level(DurabilityLevel::Interval),
        level(DurabilityLevel::Interval),
        level(DurabilityLevel::None),
        level(DurabilityLevel::Sync),
    ] {
        let mut e = start(&fs, &level).unwrap();
        e.declare_stream("s").unwrap();
        let id = e.stream_history("").unwrap();
        assert_eq!(e.stream_history("").unwrap(), id);
        assert!(!ids.contains(&id), "{ids:?}");
        ids.push(id);
        named.push(e.stream_history("s").unwrap());
    }
    named.dedup();
    assert_eq!(named.len(), 1);
    let mut e = start(&fs, &level(DurabilityLevel::Sync)).unwrap();
    assert_eq!(e.stream_history("").unwrap(), ids[4]);
}

/// A stream that was closed to make room for others can have lost its end when it is opened again.
#[test]
fn a_stream_that_is_opened_again_without_its_end_has_another_id() {
    let config = EngineConfig {
        max_open_streams: 1,
        ..config(64, 5)
    };
    let [_, kind, ..] = kinds::<Fs>();
    for is_lost in [false, true] {
        let (fs, id) = disk_with_messages(&kind, &config, true);
        let mut e = start(&fs, &config).unwrap();
        let (segment, end) = newest_segment(&kind, &e);
        // A message that is not confirmed keeps the group in memory while the stream is closed.
        kind.publish(&mut e, MESSAGES).unwrap();
        assert!(matches!(
            (kind.poll)(&mut e, GROUP, 0),
            Ok(Poll::Message(_))
        ));
        e.declare_stream("other").unwrap();
        assert!(!e.is_named_stream_resident("s"));
        if is_lost {
            segment.set_len(end).unwrap();
        }
        assert_eq!(id_of(&mut e, &kind) == id, !is_lost);
    }
}

/// The same, but the disk fails meanwhile. The next try gives the stream another id all the same, and its group does not begin again. If the
/// files must be whole, there is no next try.
#[test]
fn a_failure_while_a_stream_is_opened_again_does_not_keep_the_id() {
    let config = EngineConfig {
        max_open_streams: 1,
        ..config(64, 5)
    };
    let [_, kind, ..] = kinds::<FaultFs<InMemoryFs>>();
    let mut refused = 0;
    for broken in 1..100 {
        let (mut e, control, _) = open_faulty(config.clone());
        (kind.declare)(&mut e).unwrap();
        for number in 0..MESSAGES {
            kind.publish(&mut e, number).unwrap();
        }
        kind.reads(&mut e, GROUP, 0..MESSAGES);
        let id = e.stream_history("s").unwrap();
        let (segment, end) = newest_segment(&kind, &e);
        kind.publish(&mut e, MESSAGES).unwrap();
        assert!(matches!(
            (kind.poll)(&mut e, GROUP, 0),
            Ok(Poll::Message(_))
        ));
        e.declare_stream("other").unwrap();
        segment.set_len(end).unwrap();

        control.set_must_be_whole(broken == 1);
        control.fail_change_on(broken - 1);
        let first = e.stream_history("s");
        if broken == 1 {
            assert!(first.is_err_and(|error| error.is_damage()));
            assert!(!control.found_damage().is_empty());
            continue;
        }
        let is_over = control.is_failure_pending();
        control.fail_change_on(0);
        refused += u32::from(first.is_err());
        let second = e.stream_history("s").unwrap();
        assert!(second.is_some() && second != id, "{broken}");
        assert!(first.is_err() || first.is_ok_and(|first| first == second));
        kind.publish(&mut e, 7).unwrap();
        assert_eq!(kind.read(&mut e, GROUP), Some(7), "{broken}");
        if is_over {
            assert!(refused > 5, "{refused}");
            return;
        }
    }
    panic!("the disk has always failed");
}
