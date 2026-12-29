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
        let mut e = Engine::open(disk.clone(), clock, config.clone()).unwrap();
        work(&mut e, &|| agreed.lock().unwrap().len());
    });
    agreed.into_inner().unwrap()
}

/// Publishes messages, confirms some, rejects others, and does it once more in a transaction. Returns what clients have heard after
/// each step.
fn use_everything(
    kind: &Kind<Disk>,
    e: &mut TestEngine<Disk>,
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
