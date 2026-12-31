// SPDX-License-Identifier: MIT OR Apache-2.0
//! A broker whose files are on several nodes (#1378). If its node fails, a broker on another one goes on with everything that was
//! confirmed.

use super::consumer::{with_targets, CONSUMER, GROUP};
use super::*;
use ironbus_proto::message::AckOp;
use ironbus_storage::replicated::{Applier, ReplicatedFs};
use std::sync::mpsc::{channel, Sender};
use std::sync::Mutex;

type Disk = ReplicatedFs<InMemoryFs>;

/// What clients have heard, and how many entries the nodes had agreed on by then.
#[derive(Clone, Copy, Debug, Default)]
struct Told {
    entries: usize,
    /// How many messages are stored.
    published: u32,
    /// How many of them the group has confirmed or rejected.
    settled: u32,
    /// How many of them are dead letters.
    dead: u64,
}

/// Tells the node that no more entries come, also if a test fails.
struct End(Sender<Vec<u8>>);

impl Drop for End {
    fn drop(&mut self) {
        let _ = self.0.send(Vec::new());
    }
}

/// Starts a broker on the files in `root`, and stops it after `work`. This gets a function that says how many entries there are.
/// Returns all of them.
fn run(
    root: &InMemoryFs,
    config: &EngineConfig,
    work: impl FnOnce(&mut TestEngine<Disk>, &dyn Fn() -> usize),
) -> Vec<Vec<u8>> {
    let (to_node, proposed) = channel::<Vec<u8>>();
    let propose = to_node.clone();
    let disk = Disk::new(root.clone(), move |entry| propose.send(entry).unwrap()).unwrap();
    let agreed = Mutex::new(Vec::new());
    std::thread::scope(|threads| {
        let _end = End(to_node);
        let (agreed, disk) = (&agreed, &disk);
        threads.spawn(move || {
            let mut applier = Applier::new(root.clone());
            for entry in proposed.iter().take_while(|entry| !entry.is_empty()) {
                let created = applier.apply(&entry).unwrap();
                agreed.lock().unwrap().push(entry);
                disk.applied(created);
            }
        });
        let clock = Arc::new(ManualClock::new());
        // It would refuse damage, and what a broker leaves behind that ends in the middle of its work is none.
        let mut e = Engine::open(disk.with_copies(true), clock, config.clone()).unwrap();
        work(&mut e, &|| agreed.lock().unwrap().len());
    });
    agreed.into_inner().unwrap()
}

/// Publishes messages, confirms some, rejects others, and does it once more in a transaction. Returns what clients have heard after
/// each step.
fn use_everything<F: Filesystem + Clone>(
    kind: &Kind<F>,
    e: &mut TestEngine<F>,
    entries: &dyn Fn() -> usize,
) -> Vec<Told> {
    let mut all = vec![Told::default()];
    let mut now = Told::default();
    let mut hear = |now: &mut Told| {
        now.entries = entries();
        all.push(*now);
    };
    (kind.declare)(e).unwrap();
    for _ in 0..3 {
        for _ in 0..3 {
            kind.publish(e, now.published).unwrap();
            now.published += 1;
            hear(&mut now);
        }
        assert_eq!(kind.read(e, GROUP), Some(now.settled), "{}", kind.name);
        // The connection of the consumer does that from time to time.
        e.save_group(&kind.group(GROUP)).unwrap();
        now.settled += 1;
        hear(&mut now);
        let got = message((kind.poll)(e, GROUP, 0).unwrap());
        let settled = e.settle(&kind.group(GROUP), CONSUMER, &got.token, AckOp::Term, 0);
        assert_eq!(settled.unwrap(), Settled::Done, "{}", kind.name);
        e.save_group(&kind.group(GROUP)).unwrap();
        now.settled += 1;
        now.dead += 2;
        hear(&mut now);
        let id = now.published.to_le_bytes();
        let half = part_keyed(b"key", &id);
        e.txn_prepare(&id, kind.stream, &half, b"").unwrap();
        e.txn_commit(&id).unwrap();
        now.published += 1;
        hear(&mut now);
    }
    all
}

/// Whatever the last entry is that the others have got: all that clients have heard before it is there, and nothing is damaged.
#[test]
fn another_node_goes_on_with_everything() {
    for kind in kinds() {
        let config = EngineConfig {
            checkpoint_interval: 1,
            storage_mode: kind.storage_mode,
            ..with_targets(config(10, 5))
        };
        let mut heard = Vec::new();
        let entries = run(&InMemoryFs::new(), &config, |e, entries| {
            heard = use_everything(&kind, e, entries);
        });
        assert!(entries.len() > 30, "{}: {}", kind.name, entries.len());
        for count in 0..=entries.len() {
            let context = format!("{}, {count} of {} entries", kind.name, entries.len());
            let other = InMemoryFs::new();
            let mut applier = Applier::new(other.clone());
            for entry in &entries[..count] {
                applier.apply(entry).unwrap();
            }
            let told = heard.iter().rfind(|told| told.entries <= count).unwrap();
            run(&other, &config, |e, _| {
                let counters = e.counters();
                assert_eq!(counters.records_skipped, 0, "{context}");
                assert!(e.unavailable_streams() == 0, "{context}");
                (kind.declare)(e).unwrap();
                let mut messages = 0;
                while let Some(number) = kind.read(e, "new") {
                    assert_eq!(number, messages, "{context}");
                    messages += 1;
                }
                assert!(
                    messages >= told.published,
                    "{context}: {messages}, {told:?}"
                );
                let next = kind.read(e, GROUP).unwrap_or(messages);
                assert!(next >= told.settled, "{context}: {next}, {told:?}");
                assert!(e.dead_letters.count() >= told.dead, "{context}: {told:?}");
                // And it can take new ones.
                kind.publish(e, messages).unwrap();
                assert_eq!(kind.read(e, "new"), Some(messages), "{context}");
            });
        }
    }
}

/// What the node of a broker writes counts for its budget. If another one goes on on the same day, it gets no new budget.
#[test]
fn another_node_goes_on_with_the_write_budget() {
    let kind = &kinds::<Disk>()[1];
    // Nothing is synced here, so each message only counts with its own bytes.
    let budget = 20_000;
    let mut stored = 0;
    let entries = run(&InMemoryFs::new(), &config(10, 5), |e, _| {
        e.set_daily_write_budget(budget);
        (kind.declare)(e).unwrap();
        while kind.publish(e, stored).is_ok() {
            stored += 1;
            assert!(stored < 1000, "nothing is counted");
        }
        let written = e.physical_bytes_written();
        assert!(written >= budget, "{written}");
    });
    assert!(stored > 10, "{stored}");
    let other = InMemoryFs::new();
    let mut applier = Applier::new(other.clone());
    for entry in &entries {
        applier.apply(entry).unwrap();
    }
    run(&other, &config(10, 5), |e, _| {
        e.set_daily_write_budget(budget);
        kind.is_full(e);
        assert_eq!(kind.read(e, GROUP), Some(0));
        e.log.clock_clone().advance_millis(24 * 60 * 60 * 1000);
        kind.publish(e, stored).unwrap();
    });
}

/// What all files below a directory have in them, by their paths.
fn content(dir: &InMemoryFs) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    for name in dir.list().unwrap() {
        files.insert(name.clone(), dir.open(&name).unwrap().snapshot());
    }
    for name in dir.list_subdirs().unwrap() {
        for (path, bytes) in content(&dir.subdir(&name).unwrap()) {
            files.insert(format!("{name}/{path}"), bytes);
        }
    }
    files
}

/// The directory in which the file with this path is, and its name.
fn place<'a>(root: &InMemoryFs, path: &'a str) -> (InMemoryFs, &'a str) {
    let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
    let dirs = dir.split('/').filter(|name| !name.is_empty());
    let dir = dirs.fold(root.clone(), |dir, name| dir.subdir(name).unwrap());
    (dir, name)
}

fn disk_with(files: &BTreeMap<String, Vec<u8>>) -> (FaultFs<InMemoryFs>, FaultControl) {
    let root = InMemoryFs::new();
    for (path, bytes) in files {
        let (dir, name) = place(&root, path);
        let file = dir.create_new(name).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }
    FaultFs::new(root)
}

/// Starts a broker on these files, which must be whole or not. Returns how many messages there are, which one the group gets next,
/// and how many dead letters there are.
fn look(
    kind: &Kind<FaultFs<InMemoryFs>>,
    config: &EngineConfig,
    files: &BTreeMap<String, Vec<u8>>,
    must_be_whole: bool,
) -> Result<(u32, Option<u32>, u64), EngineError> {
    let (disk, control) = disk_with(files);
    control.set_must_be_whole(must_be_whole);
    let mut e = Engine::open(disk, Arc::new(ManualClock::new()), config.clone())?;
    let mut next = |group| match (kind.poll)(&mut e, group, 0) {
        Ok(Poll::Message(d)) => {
            assert_eq!((kind.ack)(&mut e, group, &d.token), AckResult::Acked);
            Some(u32::from_le_bytes(d.record.payload[..].try_into().unwrap()))
        }
        _ => None,
    };
    let messages = (0..100).take_while(|number| next("new") == Some(*number));
    let messages = u32::try_from(messages.count()).unwrap();
    let next = next(GROUP);
    Ok((messages, next, e.dead_letters.count()))
}

/// If another node has the same files, a broker with damaged ones does not start, or it has everything all the same. Without that
/// other node, it gives something up in many cases.
#[test]
fn a_broker_with_damaged_files_does_not_go_on_without_something() {
    let (mut refused, mut different) = (0, 0);
    for (first, kind) in kinds::<FaultFs<InMemoryFs>>().into_iter().enumerate() {
        let config = EngineConfig {
            checkpoint_interval: 1,
            storage_mode: kind.storage_mode,
            ..with_targets(config(10, 5))
        };
        let (disk, _) = FaultFs::new(InMemoryFs::new());
        let clock = Arc::new(ManualClock::new());
        let mut e = Engine::open(disk.clone(), clock, config.clone()).unwrap();
        use_everything(&kind, &mut e, &|| 0);
        drop(e);
        let files = content(disk.inner());
        let expected = look(&kind, &config, &files, true).unwrap();
        assert_eq!(expected, (12, Some(6), 6), "{}", kind.name);
        let places = files.iter().flat_map(|(path, bytes)| {
            // Zeros are mostly space for more.
            let bytes = bytes.iter().enumerate().filter(|(_, byte)| **byte != 0);
            bytes.map(move |(at, _)| (path, at))
        });
        for (path, at) in places.skip(first).step_by(7) {
            let context = format!("{}: {path}, byte {at}", kind.name);
            let mut files = files.clone();
            files.get_mut(path).unwrap()[at] ^= 0x41;
            match look(&kind, &config, &files, true) {
                Ok(found) => assert_eq!(found, expected, "{context}"),
                Err(e) => {
                    assert!(e.is_damage(), "{context}: {e}");
                    refused += 1;
                }
            }
            let without = look(&kind, &config, &files, false);
            different += u32::from(!without.is_ok_and(|found| found == expected));
        }
    }
    assert!(refused > 100 && different > 100, "{refused}, {different}");
}

/// Two groups read everything, one of them rejects a message, and there are new messages. Returns what the clients see of that.
fn go_on(kind: &Kind<FaultFs<InMemoryFs>>, e: &mut TestEngine<FaultFs<InMemoryFs>>) -> Vec<String> {
    let mut seen = Vec::new();
    let mut has_rejected = false;
    for group in ["new", GROUP] {
        for _ in 0..30 {
            let got = (kind.poll)(e, group, 0);
            let Ok(Poll::Message(got)) = got else {
                seen.push(format!("{group}: {got:?}"));
                if matches!(got, Ok(Poll::Idle) | Err(_)) {
                    break;
                }
                continue;
            };
            seen.push(format!("{group}: {:?}", got.record.payload));
            let op = if has_rejected {
                AckOp::Ack
            } else {
                AckOp::Term
            };
            has_rejected = true;
            let settled = e.settle(&kind.group(group), CONSUMER, &got.token, op, 0);
            seen.push(format!("{settled:?}"));
            seen.push(format!("{:?}", e.save_group(&kind.group(group))));
        }
    }
    seen.push(format!("{} dead letters", e.dead_letters.count()));
    seen.push(format!("{:?}", kind.publish(e, 100)));
    let last = 101_u32.to_le_bytes();
    let half = part_keyed(b"key", &last);
    seen.push(format!(
        "{:?}",
        e.txn_prepare(b"id", kind.stream, &half, b"")
    ));
    seen.push(format!("{:?}", e.txn_commit(b"id")));
    for _ in 0..3 {
        seen.push(format!("{:?}", (kind.poll)(e, "new", 0)));
    }
    seen
}

/// Its files were whole when it started. When it finds something that is damaged now, it says that, and does not go on without it. So its
/// node can let another one lead. Nobody else would notice it.
#[test]
fn a_broker_that_finds_damage_later_does_not_go_on_without_something() {
    let (mut found, mut different, mut whole) = (0, 0, 0);
    let all = kinds::<FaultFs<InMemoryFs>>().into_iter().enumerate();
    for (first, (kind, is_closed)) in all.flat_map(|(first, kind)| {
        let closed = kinds().into_iter().nth(first).unwrap();
        [(first, (kind, false)), (first, (closed, true))]
    }) {
        let config = EngineConfig {
            checkpoint_interval: 1,
            storage_mode: kind.storage_mode,
            ..with_targets(config(10, 5))
        };
        let (disk, _) = FaultFs::new(InMemoryFs::new());
        let clock = Arc::new(ManualClock::new());
        let mut e = Engine::open(disk.clone(), clock, config.clone()).unwrap();
        use_everything(&kind, &mut e, &|| 0);
        drop(e);
        let files = content(disk.inner());
        let run = |damaged: Option<(&String, usize)>, must_be_whole| {
            let (disk, control) = disk_with(&files);
            control.set_must_be_whole(must_be_whole);
            let clock = Arc::new(ManualClock::new());
            let mut e = Engine::open(disk.clone(), clock, config.clone()).unwrap();
            if is_closed {
                // Whoever uses them next reads their files again.
                if kind.name == "default" {
                    e.evict_group(GROUP, GhostPolicy::Keep).unwrap();
                } else if kind.name == "named" {
                    e.evict_named_stream(&sid(kind.stream)).unwrap();
                }
            }
            if let Some((path, at)) = damaged {
                let (dir, name) = place(disk.inner(), path);
                let file = dir.open(name).unwrap();
                let byte = file.snapshot()[at] ^ 0x41;
                file.write_all_at(&[byte], at as u64).unwrap();
            }
            (go_on(&kind, &mut e), control.found_damage())
        };
        let (expected, damage) = run(None, true);
        assert_eq!(damage, [""; 0], "{}", kind.name);
        let places = files.iter().flat_map(|(path, bytes)| {
            let bytes = bytes.iter().enumerate().filter(|(_, byte)| **byte != 0);
            bytes.map(move |(at, _)| (path, at))
        });
        for (path, at) in places.skip(first).step_by(7) {
            let (seen, damage) = run(Some((path, at)), true);
            let context = format!("{} ({is_closed}): {path}, byte {at}", kind.name);
            assert!(
                seen == expected || !damage.is_empty(),
                "{context}: {seen:#?}"
            );
            found += u32::from(!damage.is_empty());
            whole += u32::from(damage.is_empty());
            let (seen, damage) = run(Some((path, at)), false);
            assert_eq!(damage, [""; 0], "{context}");
            different += u32::from(seen != expected);
        }
    }
    println!("{found} times, the damage was found, {whole} times nobody needed that part; {different} times, something was given up");
    assert!(found > 100 && different > 100, "{found}, {different}");
}

/// The end of a log can be missing without a trace. But if a group has got a message from there, it is certain.
#[test]
#[allow(clippy::case_sensitive_file_extension_comparisons)]
fn a_log_that_ends_before_the_position_of_a_group_is_damaged() {
    let confirmed = kinds().map(|kind| (kind, true));
    let received = kinds().map(|kind| (kind, false));
    for (kind, is_confirmed) in confirmed.into_iter().chain(received) {
        let config = EngineConfig {
            checkpoint_interval: 1,
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let (disk, _) = FaultFs::new(InMemoryFs::new());
        let clock = Arc::new(ManualClock::new());
        let mut e = Engine::open(disk.clone(), clock, config.clone()).unwrap();
        (kind.declare)(&mut e).unwrap();
        kind.publish(&mut e, 0).unwrap();
        kind.publish(&mut e, 1).unwrap();
        let before = content(disk.inner());
        kind.publish(&mut e, 2).unwrap();
        kind.publish(&mut e, 3).unwrap();
        for number in 0..2 {
            assert_eq!(kind.read(&mut e, GROUP), Some(number));
        }
        let got = message((kind.poll)(&mut e, GROUP, 0).unwrap());
        if is_confirmed {
            let acked = (kind.ack)(&mut e, GROUP, &got.token);
            assert_eq!(acked, AckResult::Acked);
        }
        e.save_group(&kind.group(GROUP)).unwrap();
        drop(e);
        let mut files = content(disk.inner());
        let next = if is_confirmed { 3 } else { 2 };
        let whole = look(&kind, &config, &files, true).unwrap();
        assert_eq!(whole, (4, Some(next), 0), "{}", kind.name);

        for (path, bytes) in &mut files {
            if path.ends_with(".log") {
                bytes.clone_from(&before[path]);
            }
        }
        let error = look(&kind, &config, &files, true).unwrap_err();
        assert!(error.is_damage(), "{}: {error}", kind.name);
        let text = format!("end at 2, but the consumer group {GROUP:?} had already got later ones");
        assert!(error.to_string().contains(&text), "{}: {error}", kind.name);
        // If nobody has the others, the broker goes on without them.
        let rest = look(&kind, &config, &files, false).unwrap();
        assert_eq!(rest, (2, None, 0), "{}", kind.name);
    }
}
