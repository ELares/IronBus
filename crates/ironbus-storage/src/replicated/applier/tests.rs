// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::entry::Draft;
use super::super::files::tests::content;
use super::super::ReplicatedFs;
use super::*;
use crate::check::{good_bytes, Damage, LogCheck, Step};
use crate::fault::FaultFs;
use crate::fs::InMemoryFs;
use crate::log::{Append, Log, LogConfig};
use crate::offline::find_logs;
use crate::sim::SplitMix64;
use ironbus_core::clock::ManualClock;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_core::types::RecordFlags;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Mutex, MutexGuard, PoisonError};

const SEGMENT_BYTES: u64 = 4_000;

fn low_byte(number: u64) -> u8 {
    number.to_le_bytes()[0]
}

fn append<F: Filesystem + Clone>(log: &mut Log<F, ManualClock>, payload: &[u8]) {
    let message = Append {
        timestamp_ms: 1,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload,
    };
    log.append(&message).unwrap();
}

/// The entries of a broker that writes to a log. Now and then it deletes the oldest segment, and another broker takes over.
fn entries_of_a_log(random: &mut SplitMix64) -> Vec<Vec<u8>> {
    let (to_node, proposed) = channel::<Vec<u8>>();
    let (root, propose) = (InMemoryFs::new(), to_node.clone());
    let mut applier = Applier::new(root.clone());
    let disk = ReplicatedFs::new(root, move |entry| drop(propose.send(entry))).unwrap();
    std::thread::scope(|threads| {
        /// Tells the node that no more entries come, also if something fails here.
        struct End(std::sync::mpsc::Sender<Vec<u8>>);
        impl Drop for End {
            fn drop(&mut self) {
                let _ = self.0.send(Vec::new());
            }
        }
        let end = End(to_node);
        let disk = &disk;
        let node = threads.spawn(move || {
            let mut entries = Vec::new();
            for entry in proposed.iter().take_while(|entry| !entry.is_empty()) {
                disk.applied(applier.apply(&entry).unwrap());
                entries.push(entry);
            }
            entries
        });
        let open = || {
            let config = LogConfig::new(SEGMENT_BYTES).unwrap();
            let dir = disk.subdir("streams").unwrap().subdir("orders").unwrap();
            Log::open(dir, ManualClock::new(), config).unwrap()
        };
        let mut log = open();
        for number in 0..50_u64 {
            let len = usize::try_from(random.next_u64() % 1500).unwrap();
            let bytes: Vec<u8> = (0..len as u64).map(|at| low_byte(at * number)).collect();
            append(&mut log, &bytes);
            match random.next_u64() % 10 {
                0..=3 => log.sync().unwrap(),
                4 => drop(log.reap_oldest_forced().unwrap()),
                5 => {
                    drop(log);
                    log = open();
                }
                _ => {}
            }
        }
        log.sync().unwrap();
        drop(end);
        node.join().unwrap()
    })
}

/// Each of the changes in an entry of its own, and each write in up to three of them. Only something as small as a header is written at once.
fn pieces_of(entries: &[Vec<u8>], random: &mut SplitMix64) -> Vec<Vec<u8>> {
    let mut pieces = Vec::new();
    let mut add = |path: &str, change: Change<'_>| {
        let mut piece = Draft::new();
        piece.push(path, change);
        pieces.push(piece.finish());
    };
    for entry in entries {
        for change in Changes::of(entry).unwrap() {
            let (path, change) = change.unwrap();
            let (mut offset, mut bytes) = match change {
                Change::Write(offset, bytes) if bytes.len() > SEGMENT_HEADER_LEN => (offset, bytes),
                small => {
                    add(path, small);
                    continue;
                }
            };
            for is_last in [false, false, true] {
                let len = bytes.len();
                let cut = usize::try_from(random.next_u64()).unwrap_or(0) % (len + 1);
                let (piece, rest) = bytes.split_at(if is_last { len } else { cut });
                if !piece.is_empty() {
                    add(path, Change::Write(offset, piece));
                }
                offset += piece.len() as u64;
                bytes = rest;
            }
        }
    }
    pieces
}

/// Two nodes that make the same changes. The first one is always ahead.
struct Nodes {
    dirs: [InMemoryFs; 2],
    appliers: [Applier<InMemoryFs>; 2],
    pieces: Vec<Vec<u8>>,
    /// How many of them each node has made.
    applied: [usize; 2],
    random: SplitMix64,
}

impl Nodes {
    fn new(seed: u64) -> Arc<Mutex<Nodes>> {
        let mut random = SplitMix64::new(seed);
        let entries = entries_of_a_log(&mut random);
        let dirs = [InMemoryFs::new(), InMemoryFs::new()];
        Arc::new(Mutex::new(Nodes {
            appliers: dirs.clone().map(Applier::new),
            dirs,
            pieces: pieces_of(&entries, &mut random),
            applied: [0; 2],
            random,
        }))
    }

    fn below(&mut self, end: usize) -> usize {
        usize::try_from(self.random.next_u64() % end as u64).unwrap()
    }

    /// The second node makes the next few changes, at least one. Returns whether there are more.
    fn go_on(&mut self) -> bool {
        let count = 1 + self.below(3);
        let goal = self.pieces.len().min(self.applied[1] + count);
        let ahead = self.pieces.len().min(goal + self.below(6));
        for (node, goal) in [(0, ahead), (1, goal)] {
            while self.applied[node] < goal {
                let piece = &self.pieces[self.applied[node]];
                self.appliers[node].apply(piece).unwrap();
                self.applied[node] += 1;
            }
        }
        self.applied[1] < self.pieces.len()
    }

    /// Changes some bytes in one of the second node's segments, each of them.
    fn damage(&mut self) {
        let logs = find_logs(self.dirs[1].clone()).unwrap();
        let (_, dir) = &logs[logs.len() - 1];
        let mut names = dir.list().unwrap();
        names.retain(|name| crate::naming::parse_segment_file_name(name).is_some());
        if names.is_empty() {
            return;
        }
        let file = dir.open(&names[self.below(names.len())]).unwrap();
        let len = usize::try_from(file.len().unwrap()).unwrap();
        if len > 0 {
            let start = self.below(len);
            let mut bytes = vec![0; (1 + self.below(700)).min(len - start)];
            file.read_exact_at(&mut bytes, start as u64).unwrap();
            let change = low_byte(self.random.next_u64()) | 1;
            for byte in &mut bytes {
                *byte ^= change;
            }
            file.write_all_at(&bytes, start as u64).unwrap();
        }
    }
}

fn lock(nodes: &Mutex<Nodes>) -> MutexGuard<'_, Nodes> {
    nodes.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whoever reads gives the nodes the time for some changes, but not each time. If they had to pause for longer than one step, a record
/// could be half there at two looks in a row.
fn step(nodes: &Arc<Mutex<Nodes>>) -> Step {
    let nodes = Arc::clone(nodes);
    let has_paused = AtomicBool::new(false);
    Arc::new(move |_| {
        let mut nodes = lock(&nodes);
        let pauses = nodes.below(2) == 0 && !has_paused.load(Ordering::SeqCst);
        has_paused.store(pauses, Ordering::SeqCst);
        if !pauses {
            nodes.go_on();
        }
        Ok(())
    })
}

/// The seeds of a test, or the ones that somebody wants to try.
fn seeds(count: u64) -> std::ops::Range<u64> {
    let first = std::env::var("IRONBUS_CHECK_SEEDS").ok();
    let first = first.and_then(|first| first.parse().ok());
    first.map_or(0..count, |first: u64| first..first + 100 * count)
}

/// However far a write has got when somebody reads the file: that is no damage. The same goes for segments that come and go.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_broker_that_writes_does_no_damage() {
    for seed in seeds(60) {
        let nodes = Nodes::new(seed);
        let dir = lock(&nodes).dirs[1].clone();
        let mut checks = 0;
        while lock(&nodes).go_on() {
            for (path, dir) in find_logs(dir.clone()).unwrap() {
                let mut check = LogCheck::new(dir, step(&nodes)).unwrap();
                let found = check.next_damage().unwrap();
                assert_eq!(found, [], "seed {seed}, {path}");
                checks += 1;
            }
        }
        assert!(checks > 3, "seed {seed}: {checks}");
    }
}

/// How the second node has used the bytes of the first one.
#[derive(Debug, Default)]
struct Repairs {
    /// It has got all that it needed.
    whole: u32,
    /// There was something else in the place by then.
    late: u32,
    /// The first node could not give anything.
    refused: u32,
}

impl Repairs {
    fn count(&mut self, nodes: &Arc<Mutex<Nodes>>, log: &str, damage: &Damage) {
        let extent = damage.extent.expect("it says which bytes");
        let dir = log.split('/').filter(|name| !name.is_empty());
        let dir = dir.fold(lock(nodes).dirs[0].clone(), |dir, name| {
            dir.subdir(name).unwrap()
        });
        let Ok(good) = good_bytes(&dir, damage.segment_id, extent, step(nodes)).unwrap() else {
            self.refused += 1;
            return;
        };
        if !damage.is_same_segment(&good.header().unwrap()) {
            self.refused += 1;
            return;
        }
        let name = crate::naming::segment_file_name(damage.segment_id);
        let path = format!("{log}/{name}");
        let mut index = 0;
        while let Some(bytes) = good.part(index).unwrap() {
            let mut nodes = lock(nodes);
            for _ in 0..nodes.below(10) {
                nodes.go_on();
            }
            let part = damage.part(index).unwrap();
            if !nodes.appliers[1].repair(&path, &part, &bytes).unwrap() {
                self.late += 1;
                return;
            }
            index += 1;
        }
        self.whole += 1;
    }
}

/// While a broker writes, a node loses some of its bytes here and there. With those of the other one, it always gets whole again.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_node_gets_whole_again_while_a_broker_writes() {
    let mut repairs = Repairs::default();
    for seed in seeds(100) {
        let nodes = Nodes::new(seed);
        let dirs = lock(&nodes).dirs.clone();
        let mut quiet = 0;
        for round in 0.. {
            assert!(round < 1000, "seed {seed}: it does not end");
            let mut is_done = true;
            {
                let mut nodes = lock(&nodes);
                if nodes.go_on() {
                    quiet = 0;
                    if nodes.below(4) == 0 {
                        nodes.damage();
                    }
                } else {
                    // One more after the last change.
                    quiet += 1;
                    if quiet == 1 {
                        nodes.damage();
                    }
                }
            }
            for (path, dir) in find_logs(dirs[1].clone()).unwrap() {
                let mut check = LogCheck::new(dir, step(&nodes)).unwrap();
                let damage = check.next_damage().unwrap();
                for it in &damage {
                    repairs.count(&nodes, &path, it);
                }
                is_done &= damage.is_empty();
            }
            if is_done && quiet > 0 {
                break;
            }
        }
        lock(&nodes).go_on();
        assert!(content(&dirs[0]) == content(&dirs[1]), "seed {seed}");
    }
    let Repairs {
        whole,
        late,
        refused,
    } = repairs;
    assert!(whole > 100 && late > 5 && refused > 5, "{repairs:?}");
}

/// A log with two finished segments and a damaged message in the first one, and the damage.
fn damaged_log(root: &InMemoryFs) -> Damage {
    let config = LogConfig::new(SEGMENT_BYTES).unwrap();
    let dir = root.subdir("orders").unwrap();
    let mut log = Log::open(dir.clone(), ManualClock::new(), config).unwrap();
    for _ in 0..12 {
        append(&mut log, &[7; 700]);
    }
    log.sync().unwrap();
    let file = dir.open(&crate::naming::segment_file_name(0)).unwrap();
    file.write_all_at(&[8; 100], 1000).unwrap();
    file.sync_all().unwrap();
    let at_once: Step = Arc::new(|_| Ok(()));
    let mut found = LogCheck::new(dir, at_once).unwrap().next_damage().unwrap();
    assert_eq!(found.len(), 1);
    found.remove(0)
}

/// A repair only writes over the damage that was found. If anything else is there by now, it does nothing at all.
#[test]
fn a_repair_only_replaces_the_damage() {
    let path = "orders/seg-0000000000000000.log";
    let good = [7; 700];
    let root = InMemoryFs::new();
    let damage = damaged_log(&root);
    let part = damage.part(0).unwrap();
    let start = usize::try_from(part.start).unwrap();
    let before = content(&root);
    let mut applier = Applier::new(root.clone());
    // There is no space for so many bytes in it.
    let too_many = [7; 1000];
    assert!(!applier.repair(path, &part, &too_many).unwrap());
    assert_eq!(content(&root), before);

    assert!(applier.repair(path, &part, &good).unwrap());
    let mut expected = before.clone();
    expected.get_mut(path).unwrap()[start..start + 700].copy_from_slice(&good);
    assert_eq!(content(&root), expected);
    // Once more, although the damage is gone.
    assert!(!applier.repair(path, &part, &[9; 700]).unwrap());
    assert_eq!(content(&root), expected);
    // The next sync makes it safe.
    applier.take_changed().sync().unwrap();
    root.simulate_power_loss();
    assert_eq!(content(&root), expected);

    // Another file has got the name, or a shorter one, or there is none any more.
    let dir = root.subdir("orders").unwrap();
    for new in [Some(vec![1; 5000]), Some(vec![1; 1005]), Some(vec![]), None] {
        dir.remove("seg-0000000000000000.log").ok();
        if let Some(bytes) = &new {
            let file = dir.create_new("seg-0000000000000000.log").unwrap();
            file.write_all_at(bytes, 0).unwrap();
        }
        let before = content(&root);
        let mut applier = Applier::new(root.clone());
        assert!(!applier.repair(path, &part, &good).unwrap(), "{new:?}");
        assert_eq!(content(&root), before);
    }
}

/// It does not create a directory that was removed.
#[test]
fn a_repair_creates_nothing() {
    let damage = damaged_log(&InMemoryFs::new());
    let part = damage.part(0).unwrap();
    let (disk, control) = FaultFs::new(InMemoryFs::new());
    let mut applier = Applier::new(disk.clone());
    let path = "orders/seg-0000000000000000.log";
    assert!(!applier.repair(path, &part, &[7; 700]).unwrap());
    assert_eq!(control.change_count(), 0);
}

/// What is right already is not written again. It can be a lot, because it includes the space for more messages.
#[test]
fn a_repair_does_not_write_the_same_again() {
    let root = InMemoryFs::new();
    let damage = damaged_log(&root);
    let part = damage.part(0).unwrap();
    let (disk, control) = FaultFs::new(root.clone());
    let file = root.subdir("orders").unwrap();
    let file = file.open("seg-0000000000000000.log").unwrap();
    let mut same = vec![0; 700];
    file.read_exact_at(&mut same, part.start).unwrap();
    let mut applier = Applier::new(disk);
    let path = "orders/seg-0000000000000000.log";
    // The applier opens the directory in a way that would create it.
    let before = control.change_count() + 1;
    assert!(applier.repair(path, &part, &same).unwrap());
    assert_eq!(control.change_count(), before);
    assert!(applier.repair(path, &part, &[7; 700]).unwrap());
    assert_eq!(control.change_count(), before + 1);
}
