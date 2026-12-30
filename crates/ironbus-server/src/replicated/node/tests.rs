// SPDX-License-Identifier: MIT OR Apache-2.0
//! A whole cluster in one thread, whose nodes crash and whose messages get lost. Each run is decided by its seed, so it can be repeated.

use super::*;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::layout::{check_layout_marker, open_or_upgrade, LayoutMarker};
use ironbus_storage::replicated::{AllFiles, ReplicatedFile};
use ironbus_storage::sim::SplitMix64;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Mutex;

type Disk = FaultFs<InMemoryFs>;
type TestNode = Node<Disk, ManualClock>;
/// The entries of the brokers that their nodes have not taken yet: the node, the term, and the entry.
type Proposals = Arc<Mutex<VecDeque<(usize, u64, Vec<u8>)>>>;

/// A broker, as far as it matters here: it writes numbers into a file, one after the other.
struct Broker {
    term: u64,
    files: ReplicatedFs<Disk>,
    journal: ReplicatedFile<Disk>,
    /// The numbers that are not confirmed yet, each with the sync that it needs.
    waiting: VecDeque<(u64, u64)>,
}

/// The numbers in a journal.
fn numbers(bytes: &[u8]) -> Vec<u64> {
    assert_eq!(bytes.len() % 8, 0, "an entry was applied in part");
    let number = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap());
    bytes.chunks_exact(8).map(number).collect()
}

fn read<F: Filesystem>(dir: &F, name: &str) -> Vec<u8> {
    let file = dir.open(name).unwrap();
    let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
    file.read_exact_at(&mut bytes, 0).unwrap();
    bytes
}

/// A node gets all files of another one.
struct Copying {
    from: usize,
    to: usize,
    /// See [`Node::life`].
    life: u64,
    files: AllFiles<Disk>,
    applier: Applier<Disk>,
}

/// The place of a node in the lists of a [`Cluster`].
fn place(id: u64) -> usize {
    usize::try_from(id - 1).unwrap()
}

struct Cluster {
    seed: u64,
    random: SplitMix64,
    disks: Vec<(Disk, FaultControl)>,
    /// The directories of the files on these disks.
    dirs: Vec<Disk>,
    /// Whose disk stops soon.
    is_stopping: Vec<bool>,
    /// The nodes that are running.
    nodes: Vec<Option<TestNode>>,
    brokers: Vec<Option<Broker>>,
    /// What the nodes save at the moment, and what still waits for that.
    saves: Vec<VecDeque<Save<Disk>>>,
    copies: Vec<Copying>,
    /// How many copies were completed, and how many were not.
    copied: (u64, u64),
    /// How many entries the nodes did not have to apply again when they started.
    skipped: u64,
    proposals: Proposals,
    network: Vec<Message>,
    /// Which nodes cannot reach which.
    broken: BTreeSet<(usize, usize)>,
    /// Who has led in which term.
    leaders: BTreeMap<u64, usize>,
    /// How many numbers there were.
    count: u64,
    /// The numbers that a broker has confirmed.
    confirmed: Vec<u64>,
}

impl Cluster {
    fn new(size: usize, seed: u64) -> Cluster {
        let disks: Vec<_> = (0..size).map(|_| FaultFs::new(InMemoryFs::new())).collect();
        let dirs = disks
            .iter()
            .map(|(disk, _)| disk.subdir(FILES_DIR).unwrap());
        let mut this = Cluster {
            seed,
            random: SplitMix64::new(seed),
            dirs: dirs.collect(),
            disks,
            is_stopping: vec![false; size],
            nodes: (0..size).map(|_| None).collect(),
            brokers: (0..size).map(|_| None).collect(),
            saves: (0..size).map(|_| VecDeque::new()).collect(),
            copies: Vec::new(),
            copied: (0, 0),
            skipped: 0,
            proposals: Proposals::default(),
            network: Vec::new(),
            broken: BTreeSet::new(),
            leaders: BTreeMap::new(),
            count: 0,
            confirmed: Vec::new(),
        };
        (0..size).for_each(|at| this.start(at));
        this
    }

    fn below(&mut self, end: usize) -> usize {
        usize::try_from(self.random.next_u64() % end as u64).unwrap()
    }

    fn start(&mut self, at: usize) {
        let proposals = Arc::clone(&self.proposals);
        let propose = move |term, entry| proposals.lock().unwrap().push_back((at, term, entry));
        let members: Vec<u64> = (1..=self.disks.len() as u64).collect();
        let (id, clock) = (at as u64 + 1, ManualClock::new());
        match Node::open(id, &self.disks[at].0, clock, &members, propose) {
            Ok(node) => {
                self.skipped += node.applied;
                self.nodes[at] = Some(node);
                self.work(at);
            }
            Err(error) => self.end(at, &error),
        }
    }

    /// The node ends because somebody wants that. Then it has nothing to do at the next start.
    fn stop(&mut self, at: usize) {
        let Some(node) = &mut self.nodes[at] else {
            return;
        };
        let applied = node.applied;
        if let Err(error) = node.save_at_the_end() {
            return self.end(at, &error);
        }
        let is_saved = node.raft.raft.raft_log.store.state().saved == applied;
        assert!(is_saved || !self.saves[at].is_empty(), "seed {}", self.seed);
        self.crash(at);
    }

    /// The thread that saves the files of a node has done its work.
    fn save(&mut self, at: usize) {
        // How many bytes all files have decides how many entries stay.
        let files_bytes = self.below(8000) as u64;
        let (Some(node), Some(save)) = (&mut self.nodes[at], self.saves[at].pop_front()) else {
            return;
        };
        let saved = save.run().map_err(NodeError::Files);
        let result = saved.and_then(|saved| {
            assert!(saved.files_bytes > 0);
            node.is_saved(Saved {
                files_bytes,
                ..saved
            })
        });
        if let Err(error) = result {
            self.end(at, &error);
        }
    }

    /// A node gets the offer of another one, and may take it.
    fn offer(&mut self, message: Message) {
        let (from, to) = (place(message.from), place(message.to));
        let Some(node) = &mut self.nodes[to] else {
            return self.copy_was_sent(from, to, false);
        };
        let life = node.life();
        let answer = match node.take_offer(message) {
            Ok(answer) => answer,
            Err(error) => {
                self.end(to, &error);
                return self.copy_was_sent(from, to, false);
            }
        };
        let is_new = node.life() != life;
        assert_eq!(is_new, answer == Answer::Takes);
        self.work(to);
        if !is_new {
            return self.copy_was_sent(from, to, false);
        }
        self.forget_offers(to);
        let mut applier = Applier::new(self.dirs[to].clone());
        if let Err(error) = applier.remove_all(&mut || Ok(())) {
            self.end(to, &NodeError::Files(error));
            return self.copy_was_sent(from, to, false);
        }
        let part_bytes = 1 + self.below(300);
        self.copies.push(Copying {
            from,
            to,
            // If the other one has ended in the meantime, this one notices it at the next part.
            life: self.nodes[from].as_ref().map_or(u64::MAX, Node::life),
            files: AllFiles::new(self.dirs[from].clone(), part_bytes),
            applier,
        });
    }

    /// The files that a node has offered are not there any more. Its connections would end now.
    fn forget_offers(&mut self, from: usize) {
        self.network.retain(|message| {
            message.get_msg_type() != MessageType::MsgSnapshot || place(message.from) != from
        });
    }

    /// The node that has sent a copy to another one, or wanted to, hears of the end.
    fn copy_was_sent(&mut self, from: usize, to: usize, is_complete: bool) {
        if let Some(node) = &mut self.nodes[from] {
            node.copy_was_sent(to as u64 + 1, is_complete);
            self.work(from);
        }
    }

    /// A copy has ended too early.
    fn break_copy(&mut self, which: usize) {
        let Copying { from, to, .. } = self.copies.swap_remove(which);
        self.copied.1 += 1;
        if let Some(node) = &mut self.nodes[to] {
            node.end_copy(false).unwrap();
        }
        self.copy_was_sent(from, to, false);
    }

    /// The next part of a copy arrives, or the end of it.
    fn go_on_copying(&mut self, which: usize) {
        let copy = &mut self.copies[which];
        let (from, to) = (copy.from, copy.to);
        let is_connected = !self.broken.contains(&(from, to)) && !self.broken.contains(&(to, from));
        let sender = self.nodes[from].as_ref();
        // Its files must be the same ones all the time.
        let is_whole = sender.is_some_and(|node| node.life() == copy.life);
        if !is_connected || !is_whole {
            return self.break_copy(which);
        }
        if let Some(part) = copy.files.next() {
            if let Err(error) = copy.applier.apply(&part.unwrap()) {
                self.end(to, &NodeError::Files(error));
            }
            return;
        }
        let mut copy = self.copies.swap_remove(which);
        let marker = copy.files.marker().unwrap();
        let result = copy.applier.end_copy(&marker).map_err(NodeError::Files);
        let node = self.nodes[to].as_mut().unwrap();
        if let Err(error) = result.and_then(|()| node.end_copy(true)) {
            self.end(to, &error);
            return self.copy_was_sent(from, to, false);
        }
        self.copied.0 += 1;
        self.work(to);
        self.copy_was_sent(from, to, true);
    }

    /// The disk of a node stops after some more changes. So the node ends there, wherever that is.
    fn stop_soon(&mut self, at: usize) {
        let more = self.below(12) as u64;
        let control = &self.disks[at].1;
        control.stop_after(control.change_count() + more);
        self.is_stopping[at] = true;
    }

    /// A node has ended with an error, which must come from its disk.
    fn end(&mut self, at: usize, error: &NodeError) {
        assert!(
            self.is_stopping[at],
            "seed {}, node {}: {error}",
            self.seed,
            at + 1
        );
        self.crash(at);
    }

    /// The node ends at once, and perhaps its machine as well.
    fn crash(&mut self, at: usize) {
        self.disks[at].1.stop_after(u64::MAX - 1);
        self.is_stopping[at] = false;
        self.nodes[at] = None;
        self.brokers[at] = None;
        self.saves[at].clear();
        self.proposals
            .lock()
            .unwrap()
            .retain(|(node, ..)| *node != at);
        let has_part = |copy: &Copying| copy.from == at || copy.to == at;
        while let Some(which) = self.copies.iter().position(has_part) {
            self.break_copy(which);
        }
        self.forget_offers(at);
        if self.below(3) > 0 {
            let written = self.random.next_u64();
            self.disks[at].0.inner().simulate_power_loss_with(written);
        }
    }

    fn tick(&mut self, at: usize) {
        let Some(node) = &mut self.nodes[at] else {
            return;
        };
        // Raft would choose it at random in each term. Then no run could be repeated.
        let term = node.raft.raft.term;
        let mut random = SplitMix64::new(self.seed ^ (term << 8) ^ at as u64);
        let more = usize::try_from(random.next_u64() % ELECTION_TICKS as u64).unwrap();
        (node.raft.raft).set_randomized_election_timeout(ELECTION_TICKS + more);
        node.tick();
        self.work(at);
    }

    /// Lets a node do all that there is to do.
    fn work(&mut self, at: usize) {
        while let Some(node) = &mut self.nodes[at] {
            let network = &mut self.network;
            let has_more = match node.work(&mut |message| network.push(message)) {
                Ok(has_more) => has_more,
                Err(error) => return self.end(at, &error),
            };
            if let Some(save) = node.next_save() {
                self.saves[at].push_back(save);
            }
            let role = node.role();
            self.follow(at, role);
            if !has_more {
                return;
            }
        }
    }

    /// Starts or ends the broker of a node.
    fn follow(&mut self, at: usize, role: Role<Disk>) {
        let has_term = self.brokers[at].as_ref().map(|broker| broker.term);
        match role {
            Role::Leads(term, _) if Some(term) == has_term => {}
            Role::Leads(term, files) => self.start_broker(at, term, files),
            Role::Follows(leader) => {
                assert_ne!(leader, Some(at as u64 + 1));
                if let Some(broker) = self.brokers[at].take() {
                    // It hears of the end at the next thing that it does.
                    assert!(broker.files.start_sync().is_err());
                    assert!(broker.journal.len().is_err());
                }
            }
        }
        self.confirm(at);
    }

    /// A new broker has all that was ever confirmed, in the same order.
    fn start_broker(&mut self, at: usize, term: u64, files: ReplicatedFs<Disk>) {
        let context = format!("seed {}, node {}, term {term}", self.seed, at + 1);
        let other = self.leaders.insert(term, at);
        assert_eq!(other, None, "{context}: two nodes lead");
        match check_layout_marker(&files) {
            Ok(LayoutMarker::Present(_)) => {}
            // It is the first one. It cannot wait for a sync here, as a real one does.
            Ok(LayoutMarker::AbsentTreatedAsV1) => {
                let other = InMemoryFs::new();
                open_or_upgrade(&other).unwrap();
                let name = other.list().unwrap().remove(0);
                let marker = files.create_new(&name).unwrap();
                marker.write_all_at(&read(&other, &name), 0).unwrap();
            }
            Err(error) => panic!("{context}: {error}"),
        }
        let journal = if files.exists("journal").unwrap() {
            files.open("journal").unwrap()
        } else {
            files.create_new("journal").unwrap()
        };
        let found = numbers(&read(&files, "journal"));
        let mut rest = found.iter();
        for number in &self.confirmed {
            assert!(
                rest.any(|found| found == number),
                "{context}: {number} is lost"
            );
        }
        self.brokers[at] = Some(Broker {
            term,
            files,
            journal,
            waiting: VecDeque::new(),
        });
    }

    /// The broker of a node writes the next number.
    fn write(&mut self, at: usize) {
        let Some(broker) = &mut self.brokers[at] else {
            return;
        };
        self.count += 1;
        let (number, end) = (self.count, broker.journal.len().unwrap());
        broker
            .journal
            .write_all_at(&number.to_le_bytes(), end)
            .unwrap();
        // Other files come and go.
        let dir = broker.files.subdir("others").unwrap();
        let name = format!("file-{}", number % 5);
        if dir.exists(&name).unwrap() {
            dir.remove(&name).unwrap();
        } else {
            let file = dir.create_new(&name).unwrap();
            file.write_all_at(&[7; 100], number).unwrap();
        }
        if number % 3 > 0 {
            let sync = broker.files.start_sync().unwrap();
            broker.waiting.push_back((sync, number));
        }
    }

    /// Notes which numbers the broker of a node confirms now.
    fn confirm(&mut self, at: usize) {
        let Some(broker) = &mut self.brokers[at] else {
            return;
        };
        while let Some((sync, number)) = broker.waiting.front() {
            if !broker.files.is_synced(*sync).unwrap() {
                break;
            }
            self.confirmed.push(*number);
            broker.waiting.pop_front();
        }
    }

    /// The node takes the next entry from its broker.
    fn take_proposal(&mut self) {
        let next = self.proposals.lock().unwrap().pop_front();
        if let Some((at, term, entry)) = next {
            if let Some(node) = &mut self.nodes[at] {
                node.propose(term, entry);
                self.work(at);
            }
        }
    }

    /// One message arrives, or not.
    fn deliver(&mut self, at: usize) {
        let message = self.network.swap_remove(at);
        let is_offer = message.get_msg_type() == MessageType::MsgSnapshot;
        let (from, to) = (place(message.from), place(message.to));
        if self.broken.contains(&(from, to)) {
            if is_offer {
                return self.copy_was_sent(from, to, false);
            }
            if let Some(node) = &mut self.nodes[from] {
                node.is_unreachable(message.to);
                self.work(from);
            }
            return;
        }
        if is_offer {
            return self.offer(message);
        }
        if let Some(node) = &mut self.nodes[to] {
            node.receive(message);
            self.work(to);
        }
    }

    /// The nodes do all that they have to do, but no time passes.
    fn exchange(&mut self) {
        for _ in 0..10_000 {
            if !self.proposals.lock().unwrap().is_empty() {
                self.take_proposal();
            } else if !self.network.is_empty() {
                self.deliver(0);
            } else {
                return;
            }
        }
        panic!("the nodes do not come to an end");
    }

    /// Something happens.
    fn step(&mut self) {
        let size = self.disks.len();
        let is_busy = |at: &usize| !self.saves[*at].is_empty();
        if let Some(at) = (0..size).find(is_busy) {
            if self.below(20) == 0 {
                self.save(at);
            }
        }
        if !self.copies.is_empty() && self.below(8) == 0 {
            let which = self.below(self.copies.len());
            if self.below(100) == 0 {
                self.break_copy(which);
            } else {
                self.go_on_copying(which);
            }
        }
        let (what, at) = (self.below(200), self.below(size));
        match what {
            0..=99 if !self.network.is_empty() => {
                let next = self.below(self.network.len());
                if what < 5 {
                    // It arrives twice.
                    self.network.push(self.network[next].clone());
                }
                if what > 95 {
                    let message = self.network.swap_remove(next);
                    if message.get_msg_type() == MessageType::MsgSnapshot {
                        // Whoever sends a copy always hears of its end.
                        self.copy_was_sent(place(message.from), place(message.to), false);
                    }
                } else {
                    self.deliver(next);
                }
            }
            100..=139 => self.tick(at),
            140..=169 => self.write(at),
            170..=190 => self.take_proposal(),
            191 | 192 => self.save(at),
            193 => {
                let ticks = self.below(2 * ELECTION_TICKS);
                if let Some(node) = &mut self.nodes[at] {
                    // The broker still wants to change something afterwards.
                    if ticks % 2 == 0 {
                        node.hand_over();
                    } else {
                        node.stop_leading();
                        // There are not enough ticks in a run for the usual time.
                        node.yields = ticks;
                    }
                    self.work(at);
                }
            }
            194 if self.nodes[at].is_some() => match self.below(3) {
                0 => self.crash(at),
                1 => self.stop(at),
                _ => self.stop_soon(at),
            },
            195 | 196 if self.nodes[at].is_none() => self.start(at),
            197 => {
                let other = self.below(size);
                self.broken.insert((at, other));
            }
            198 | 199 => self.broken.clear(),
            _ => {}
        }
    }

    /// Everything works again. Runs until all nodes are at rest and have the same files.
    fn settle(&mut self) {
        self.broken.clear();
        let size = self.disks.len();
        for at in 0..size {
            if self.is_stopping[at] {
                self.crash(at);
            }
            if self.nodes[at].is_none() {
                self.start(at);
            }
        }
        let mut quiet = 0;
        for _ in 0..20_000 {
            while !self.proposals.lock().unwrap().is_empty() {
                self.take_proposal();
            }
            while !self.copies.is_empty() {
                self.go_on_copying(0);
            }
            if self.network.is_empty() {
                (0..size).for_each(|at| self.tick(at));
                quiet += 1;
            } else {
                self.deliver(0);
            }
            let is_done = |broker: &Broker| broker.waiting.is_empty();
            let mut applied = self.nodes.iter().flatten().map(|node| node.applied);
            let first = applied.next();
            if quiet > 3 * ELECTION_TICKS
                && self.brokers.iter().flatten().any(is_done)
                && applied.all(|other| Some(other) == first)
            {
                break;
            }
        }
        let leading = self.brokers.iter().flatten().count();
        assert_eq!(leading, 1, "seed {}", self.seed);
    }

    /// The node that leads, and its place.
    fn leader(&mut self) -> (usize, &mut TestNode) {
        let at = self.brokers.iter().position(Option::is_some).unwrap();
        (at, self.nodes[at].as_mut().unwrap())
    }

    /// The files of a node without what its broker sees, with their paths.
    fn files(&self, at: usize) -> BTreeMap<String, Vec<u8>> {
        let root = &self.dirs[at];
        let mut all = BTreeMap::new();
        for (path, dir) in [
            ("", root.clone()),
            ("others/", root.subdir("others").unwrap()),
        ] {
            for name in dir.list().unwrap() {
                all.insert(format!("{path}{name}"), read(&dir, &name));
            }
        }
        all
    }
}

/// Whatever happens to the nodes and to their messages: what was confirmed is on every node that leads later, and in the end all
/// nodes have the same files.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn nothing_that_was_confirmed_gets_lost() {
    let (mut confirmed, mut terms, mut skipped) = (0, 0, 0);
    let (mut copied, mut broken) = (0, 0);
    for seed in 0..150 {
        let size = if seed % 3 == 0 { 5 } else { 3 };
        let mut cluster = Cluster::new(size, seed);
        for _ in 0..6000 {
            cluster.step();
        }
        cluster.settle();
        let at = cluster.leader().0;
        let count = cluster.confirmed.len();
        cluster.write(at);
        cluster.write(at);
        cluster.write(at);
        cluster.settle();
        assert!(cluster.confirmed.len() > count, "seed {seed}");
        let expected = cluster.files(0);
        let journal = numbers(&expected["journal"]);
        let mut rest = journal.iter();
        for number in &cluster.confirmed {
            assert!(
                rest.any(|found| found == number),
                "seed {seed}: {number} is lost"
            );
        }
        for other in 1..size {
            assert_eq!(
                cluster.files(other),
                expected,
                "seed {seed}, node {}",
                other + 1
            );
        }
        confirmed += cluster.confirmed.len();
        terms += cluster.leaders.len();
        skipped += cluster.skipped;
        copied += cluster.copied.0;
        broken += cluster.copied.1;
    }
    // Otherwise, this test shows nothing.
    println!("{confirmed} numbers were confirmed, in {terms} terms, and {skipped} entries were saved before a start");
    println!("{copied} copies were completed, and {broken} were not");
    assert!(confirmed > 4000, "{confirmed}");
    assert!(terms > 500, "{terms}");
    assert!(skipped > 5000, "{skipped}");
    assert!(copied > 200 && broken > 50, "{copied} {broken}");
}

/// The leader in `term` offers all its files, which have the changes of all entries up to `last`.
fn offer(cluster: &Cluster, to: usize, term: u64, last: (u64, u64)) -> Message {
    let mut message = Message {
        msg_type: MessageType::MsgSnapshot,
        from: (to as u64 + 1) % 3 + 1,
        to: to as u64 + 1,
        term,
        ..Message::default()
    };
    let metadata = message.mut_snapshot().mut_metadata();
    (metadata.index, metadata.term) = last;
    let node = cluster.nodes[to].as_ref().unwrap();
    metadata.set_conf_state(node.raft.store().state().members.clone());
    message
}

/// A cluster of three with some entries, and the place of a node that does not lead.
fn cluster_with_entries(seed: u64) -> (Cluster, usize) {
    let mut cluster = Cluster::new(3, seed);
    cluster.settle();
    let leader = cluster.leader().0;
    for _ in 0..30 {
        cluster.write(leader);
        cluster.exchange();
    }
    cluster.settle();
    (cluster, (leader + 1) % 3)
}

/// A node has promised to keep its entries, and a majority may need it for that.
#[test]
fn a_node_keeps_its_entries_if_it_does_not_need_all_files() {
    let (mut cluster, at) = cluster_with_entries(10);
    let leader = cluster.leader().0;
    let raft = &cluster.nodes[at].as_ref().unwrap().raft.raft;
    let (term, last) = (raft.term, raft.raft_log.last_index());
    let last = (last, raft.raft_log.term(last).unwrap());
    assert_eq!(raft.raft_log.committed, last.0);
    let refuses = |cluster: &mut Cluster, at: usize, term: u64, last: (u64, u64), why| {
        let message = offer(cluster, at, term, last);
        let node = cluster.nodes[at].as_mut().unwrap();
        let answer = node.take_offer(message).unwrap();
        assert_eq!(answer, Answer::Refuses(why), "{term} {last:?}");
    };
    let more = (last.0 + 100, term);
    refuses(&mut cluster, at, term - 1, more, "another node leads");
    refuses(&mut cluster, leader, term, more, "another node leads");
    let does_not_fit = "they do not fit what it has";
    refuses(&mut cluster, at, term, (last.0, last.1 - 1), does_not_fit);
    refuses(&mut cluster, at, term, (more.0, 0), does_not_fit);
    refuses(&mut cluster, at, term, (more.0, term + 1), does_not_fit);

    // The leader only does not know how far this node is. So it gets to know that.
    for has_it in [last, (last.0 - 10, last.1), (1, 1)] {
        cluster.network.clear();
        let message = offer(&cluster, at, term, has_it);
        let node = cluster.nodes[at].as_mut().unwrap();
        assert_eq!(node.take_offer(message).unwrap(), Answer::HasThem);
        cluster.work(at);
        let answer = cluster.network.pop().unwrap();
        assert_eq!(answer.get_msg_type(), MessageType::MsgAppendResponse);
        assert_eq!((answer.index, answer.reject), (last.0, false));
    }
    // It has this one, but does not know yet that all agree on it.
    let (others, own) = (cluster.leader().0, at);
    for other in (0..3).filter(|other| *other != own) {
        cluster.broken.insert((own, other));
    }
    cluster.write(others);
    while cluster.nodes[own]
        .as_ref()
        .unwrap()
        .raft
        .raft
        .raft_log
        .last_index()
        == last.0
    {
        if cluster.network.is_empty() {
            cluster.take_proposal();
        } else {
            cluster.deliver(0);
        }
    }
    let node = cluster.nodes[own].as_mut().unwrap();
    assert_eq!(node.raft.raft.raft_log.committed, last.0);
    let message = offer(&cluster, own, term, (last.0 + 1, term));
    let node = cluster.nodes[own].as_mut().unwrap();
    assert_eq!(node.take_offer(message).unwrap(), Answer::HasThem);
    assert_eq!(node.raft.raft.raft_log.committed, last.0 + 1);
    assert_eq!(node.life(), 0);
}

/// Until all files are there, a node has nothing. It only says that it is there, and votes for others.
#[test]
fn a_node_that_gets_all_files_does_nothing_else() {
    let (mut cluster, at) = cluster_with_entries(11);
    let node = cluster.nodes[at].as_mut().unwrap();
    let (term, first) = (node.raft.raft.term, node.applied);
    let save = node.begin_save();
    let last = (first + 100, term);
    let [one, two] = [(); 2].map(|()| offer(&cluster, at, term + 1, last));
    let leader = one.from;
    let node = cluster.nodes[at].as_mut().unwrap();
    assert_eq!(node.take_offer(one).unwrap(), Answer::Takes);
    let refused = node.take_offer(two).unwrap();
    assert_eq!(refused, Answer::Refuses("it is getting all files already"));
    let is_empty = |node: &TestNode| {
        let state = node.raft.store().state();
        assert_eq!(state.start, EntryId::default());
        assert_eq!((state.saved, state.hard_state.commit), (0, 0));
        assert_eq!(
            (state.hard_state.term, state.hard_state.vote),
            (term + 1, 0)
        );
        assert_eq!((node.applied, node.raft.raft.raft_log.last_index()), (0, 0));
        assert!(!node.is_up_to_date());
    };
    is_empty(node);
    // Nobody has to sync the old files any more.
    node.is_saved(save.run().unwrap()).unwrap();
    is_empty(node);
    let message = |kind: MessageType| Message {
        msg_type: kind,
        from: leader,
        to: at as u64 + 1,
        term: term + 1,
        ..Message::default()
    };
    node.receive(Message {
        commit: 5,
        index: last.0 + 1,
        ..message(MessageType::MsgHeartbeat)
    });
    let entry = Entry {
        index: 1,
        term: 1,
        ..Entry::default()
    };
    node.receive(Message {
        entries: vec![entry].into(),
        commit: 1,
        ..message(MessageType::MsgAppend)
    });
    node.receive(message(MessageType::MsgTimeoutNow));
    cluster.network.clear();
    cluster.work(at);
    let sent = cluster.network.drain(..);
    let kinds: Vec<_> = sent.map(|message| message.get_msg_type()).collect();
    assert_eq!(kinds, [MessageType::MsgHeartbeatResponse]);
    for _ in 0..3 * ELECTION_TICKS {
        cluster.tick(at);
    }
    assert!(cluster.network.is_empty());
    is_empty(cluster.nodes[at].as_ref().unwrap());
    cluster.nodes[at].as_mut().unwrap().receive(Message {
        term: term + 2,
        log_term: term + 1,
        index: last.0 + 1,
        ..message(MessageType::MsgRequestVote)
    });
    cluster.work(at);
    let vote = cluster.network.pop().unwrap();
    assert_eq!(vote.get_msg_type(), MessageType::MsgRequestVoteResponse);
    assert!(!vote.reject);

    // Then it goes on after them, also after a crash, and keeps its promises.
    let node = cluster.nodes[at].as_mut().unwrap();
    node.receive(Message {
        term: term + 2,
        index: last.0,
        ..message(MessageType::MsgHeartbeat)
    });
    node.end_copy(true).unwrap();
    // A copy can take long. What the leader has said before does not tell how much was missed in the meantime.
    assert!(!node.is_up_to_date());
    for _ in 0..2 {
        let node = cluster.nodes[at].as_ref().unwrap();
        let state = node.raft.store().state();
        let start = EntryId {
            index: last.0,
            term: last.1,
        };
        assert_eq!(state.start, start);
        assert_eq!((state.saved, state.hard_state.commit), (last.0, last.0));
        assert_eq!(
            (state.hard_state.term, state.hard_state.vote),
            (term + 2, leader)
        );
        assert_eq!(
            (node.applied, node.raft.raft.raft_log.last_index()),
            (last.0, last.0)
        );
        cluster.nodes[at] = None;
        cluster.disks[at].0.inner().simulate_power_loss();
        cluster.start(at);
    }
}

/// A broker that is away for a moment does not need all files after that, but the others do not keep everything for ever.
#[test]
fn a_node_drops_the_entries_that_nobody_needs() {
    let (mut cluster, _) = cluster_with_entries(12);
    let leader = cluster.leader().0;
    let behind = (leader + 2) % 3;
    cluster.broken.insert((leader, behind));
    let has = cluster.nodes[behind].as_ref().unwrap().applied;
    for _ in 0..30 {
        cluster.write(leader);
        cluster.exchange();
    }
    let first = |cluster: &mut Cluster, at: usize, files_bytes: u64| {
        let node = cluster.nodes[at].as_mut().unwrap();
        node.drop_entries(files_bytes).unwrap();
        let log = node.raft.store();
        (log.state().start.index, log.entry_bytes())
    };
    let log = cluster.leader().1.raft.store();
    let (bytes, saved) = (log.entry_bytes(), log.state().saved);
    // Nothing goes that is not saved.
    assert!(first(&mut cluster, leader, 0).0 <= saved);
    for node in cluster.nodes.iter_mut().flatten() {
        let done = node.begin_save().run().unwrap();
        assert!(done.files_bytes > 100);
        node.is_saved(Saved {
            files_bytes: u64::MAX,
            ..done
        })
        .unwrap();
    }
    // With so many files, all entries together are few.
    let before = first(&mut cluster, leader, 100 * bytes);
    assert_eq!(first(&mut cluster, leader, 100 * bytes), before);
    let last = cluster.nodes[leader].as_ref().unwrap().applied;
    assert!(before.0 < has && has < last, "{before:?} {has} {last}");
    // The one that is behind was there a moment ago. Those after it are not dropped.
    let ticks = cluster.leader().1.ticks;
    cluster.leader().1.heard.insert(behind as u64 + 1, ticks);
    assert_eq!(first(&mut cluster, leader, bytes).0, has);
    // It gets all files of some moment, and needs what comes after that.
    let id = behind as u64 + 1;
    let progress = cluster.leader().1.raft.raft.mut_prs().get_mut(id).unwrap();
    progress.become_snapshot(has + 5);
    assert_eq!(first(&mut cluster, leader, bytes).0, has + 5);
    // It lacks more than all files have.
    let (_, rest) = first(&mut cluster, leader, 2000);
    assert!((2000..3000).contains(&rest), "{rest}");
    // It is gone.
    for _ in 0..GONE_TICKS {
        cluster.leader().1.ticks += 1;
    }
    let (end, rest) = first(&mut cluster, leader, 2000);
    assert!((500..1500).contains(&rest), "{rest}");
    assert!(end < last);
    // A node that does not lead does not know what the others have.
    let (_, rest) = first(&mut cluster, (leader + 1) % 3, bytes);
    assert!(rest >= bytes / 8 && rest < bytes / 8 + 1000, "{rest}");
    // The one that is behind gets everything all the same.
    let copied = cluster.copied.0;
    cluster.copy_was_sent(leader, behind, false);
    cluster.settle();
    assert_eq!(cluster.copied.0, copied + 1);
    assert_eq!(cluster.files(behind), cluster.files(leader));
}

/// Before that, no other node should be stopped, because the majority could need this one.
#[test]
fn a_node_knows_when_it_has_what_it_had_missed() {
    let (mut cluster, at) = cluster_with_entries(12);
    let leader = cluster.leader().0;
    let is_up_to_date =
        |cluster: &Cluster, at: usize| cluster.nodes[at].as_ref().unwrap().is_up_to_date();
    assert!((0..3).all(|at| is_up_to_date(&cluster, at)));
    // Once it was not running, and once there was only no connection.
    for was_running in [false, true] {
        for other in 0..3 {
            cluster.broken.extend([(at, other), (other, at)]);
        }
        if !was_running {
            cluster.stop(at);
        }
        for _ in 0..20 {
            cluster.write(leader);
            cluster.exchange();
        }
        if was_running {
            // The leader is gone, as far as this one knows.
            (0..4 * ELECTION_TICKS).for_each(|_| cluster.tick(at));
        } else {
            cluster.start(at);
        }
        assert!(!is_up_to_date(&cluster, at));
        cluster.network.clear();
        cluster.broken.clear();
        let agreed = cluster.leader().1.applied;
        let mut knows_leader = false;
        for step in 0.. {
            assert!(step < 10_000);
            if cluster.network.is_empty() {
                cluster.tick(leader);
            } else {
                cluster.deliver(0);
            }
            let node = cluster.nodes[at].as_ref().unwrap();
            if node.is_up_to_date() {
                assert!(node.applied >= agreed, "{} {agreed}", node.applied);
                break;
            }
            knows_leader |= matches!(node.role(), Role::Follows(Some(_)));
        }
        // Otherwise, this shows nothing.
        assert!(knows_leader, "{was_running}");
        cluster.settle();
        assert!((0..3).all(|at| is_up_to_date(&cluster, at)));
        assert_eq!(cluster.leader().0, leader);
    }
}

/// The changes before a save are not made again at the next start, and are there all the same if the power has failed.
#[test]
fn a_start_goes_on_where_the_files_were_saved() {
    let mut cluster = Cluster::new(1, 9);
    cluster.settle();
    for _ in 0..100 {
        if !cluster.saves[0].is_empty() {
            break;
        }
        cluster.write(0);
        cluster.exchange();
    }
    let saved = cluster.leader().1.applied;
    // The node goes on in the meantime.
    cluster.write(0);
    cluster.exchange();
    cluster.save(0);
    cluster.write(0);
    cluster.exchange();
    assert!(cluster.leader().1.applied > saved);
    let files = cluster.files(0);
    (cluster.nodes[0], cluster.brokers[0]) = (None, None);
    cluster.disks[0].0.inner().simulate_power_loss();
    cluster.start(0);
    assert_eq!(cluster.skipped, saved);
    cluster.settle();
    assert_eq!(cluster.files(0), files);
}

/// Only the leader's own broker makes entries, and a damaged one is not stored.
#[test]
fn a_message_that_does_not_fit_is_dropped() {
    let mut cluster = Cluster::new(3, 1);
    cluster.settle();
    let (at, node) = cluster.leader();
    let last = node.raft.raft.raft_log.last_index();
    let message = |kind, data: Vec<u8>| {
        let entry = Entry {
            data: data.into(),
            ..Entry::default()
        };
        Message {
            msg_type: kind,
            from: (at as u64 + 1) % 3 + 1,
            to: at as u64 + 1,
            entries: vec![entry].into(),
            ..Message::default()
        }
    };
    node.receive(message(MessageType::MsgPropose, Vec::new()));
    node.receive(message(MessageType::MsgHup, Vec::new()));
    assert!(!node.raft.has_ready());
    assert_eq!(node.raft.raft.raft_log.last_index(), last);
    assert!(check(&message(MessageType::MsgAppend, Vec::new())).is_ok());
    assert!(check(&message(MessageType::MsgAppend, vec![1; 20])).is_err());
}

/// A broker that cannot go on makes room for one on another node.
#[test]
fn a_node_can_stop_leading() {
    let mut cluster = Cluster::new(3, 2);
    cluster.settle();
    let (at, node) = cluster.leader();
    let (term, files) = lead(node);
    node.stop_leading();
    assert!(matches!(node.role(), Role::Follows(None)));
    assert!(files.list().is_err());
    cluster.brokers[at] = None;
    cluster.settle();
    assert!(cluster.leaders.keys().any(|later| *later > term));

    // Nor can it go on if Raft does not take what it says, as after a `hand_over`.
    let (_, node) = cluster.leader();
    let (term, files) = lead(node);
    node.raft.raft.lead_transferee = Some(1);
    node.propose(term, vec![1, 2, 3]);
    assert!(matches!(node.role(), Role::Follows(None)));
    assert!(files.list().is_err());
}

/// Its broker cannot work there. The others get its vote, but it does not ask for theirs.
#[test]
fn a_node_that_has_stopped_leading_does_not_try_it_again_soon() {
    for seed in 0..20 {
        let mut cluster = Cluster::new(3, 100 + seed);
        cluster.settle();
        let (at, node) = cluster.leader();
        node.stop_leading();
        cluster.work(at);
        cluster.settle();
        let second = cluster.leader().0;
        assert_ne!(second, at, "seed {seed}");
        // If that one is gone, too, it notices that all the same, and does not send clients there any more.
        let node = cluster.nodes[at].as_mut().unwrap();
        node.yields = YIELD_TICKS;
        assert!(matches!(node.role(), Role::Follows(Some(it)) if it == second as u64 + 1));
        for _ in 0..2 * ELECTION_TICKS {
            cluster.tick(at);
        }
        let node = cluster.nodes[at].as_ref().unwrap();
        assert!(node.yields > 0 && matches!(node.role(), Role::Follows(None)));
    }

    // The others do nothing.
    let mut cluster = Cluster::new(3, 200);
    cluster.settle();
    cluster.exchange();
    let (at, node) = cluster.leader();
    node.stop_leading();
    let take_over = Message {
        msg_type: MessageType::MsgTimeoutNow,
        from: (at as u64 + 1) % 3 + 1,
        to: at as u64 + 1,
        term: node.raft.raft.term,
        ..Message::default()
    };
    node.receive(take_over);
    cluster.work(at);
    for tick in 1..YIELD_TICKS {
        assert!(cluster.network.is_empty(), "tick {tick}");
        cluster.tick(at);
    }
    for _ in 0..2 * ELECTION_TICKS {
        cluster.tick(at);
    }
    assert!(!cluster.network.is_empty());
}

/// Nobody has to wait for an election then, so no time passes here.
#[test]
fn a_node_can_hand_over_the_lead_at_once() {
    for size in [3, 5] {
        let mut cluster = Cluster::new(size, 6);
        cluster.settle();
        let first = cluster.leader().0;
        // This one misses something.
        let behind = (first + 1) % size;
        cluster.broken.insert((first, behind));
        let count = cluster.confirmed.len();
        cluster.write(first);
        cluster.write(first);
        cluster.exchange();
        assert!(cluster.confirmed.len() > count);
        cluster.broken.clear();
        let count = cluster.leaders.len();
        cluster.nodes[first].as_mut().unwrap().hand_over();
        cluster.work(first);
        cluster.exchange();
        assert_eq!(cluster.leaders.len(), count + 1);
        let second = cluster.leader().0;
        assert!(second != first && second != behind, "{first} {second}");
        // It has everything, see `start_broker`.
        let leader = second as u64 + 1;
        for (at, node) in cluster.nodes.iter().enumerate() {
            let role = node.as_ref().unwrap().role();
            assert!(at == second || matches!(role, Role::Follows(Some(it)) if it == leader));
        }
    }

    // There is nobody else, or it does not lead.
    let mut cluster = Cluster::new(1, 7);
    cluster.settle();
    cluster.leader().1.hand_over();
    assert!(matches!(cluster.leader().1.role(), Role::Leads(..)));
    let mut cluster = Cluster::new(3, 8);
    cluster.settle();
    let first = cluster.leader().0;
    let other = cluster.nodes[(first + 1) % 3].as_mut().unwrap();
    other.hand_over();
    assert!(!other.raft.has_ready());
}

/// The term in which a node leads, and the files of its broker.
fn lead(node: &TestNode) -> (u64, ReplicatedFs<Disk>) {
    match node.role() {
        Role::Leads(term, files) => (term, files),
        Role::Follows(leader) => panic!("{leader:?} leads"),
    }
}

/// Its files change as soon as there is another leader, so it must not wait for the next occasion.
#[test]
fn a_broker_ends_at_the_moment_at_which_its_node_does_not_lead_any_more() {
    let mut cluster = Cluster::new(3, 3);
    cluster.settle();
    let (at, node) = cluster.leader();
    let (term, files) = lead(node);
    let (id, other) = (at as u64 + 1, (at as u64 + 1) % 3 + 1);
    node.receive(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: other,
        to: id,
        term: term + 1,
        ..Message::default()
    });
    assert!(matches!(node.role(), Role::Follows(Some(leader)) if leader == other));
    assert!(files.list().is_err());

    // The others are silent for too long.
    let mut cluster = Cluster::new(3, 4);
    cluster.settle();
    let (_, node) = cluster.leader();
    let (_, files) = lead(node);
    for _ in 0..2 * ELECTION_TICKS {
        assert!(files.list().is_ok() || matches!(node.role(), Role::Follows(None)));
        node.tick();
    }
    assert!(matches!(node.role(), Role::Follows(None)));
    assert!(files.list().is_err());
}

#[test]
fn an_entry_of_an_earlier_broker_is_dropped() {
    let mut cluster = Cluster::new(1, 5);
    cluster.settle();
    let (_, node) = cluster.leader();
    let first = lead(node).0;
    node.stop_leading();
    cluster.brokers[0] = None;
    cluster.settle();
    let (_, node) = cluster.leader();
    let second = lead(node).0;
    assert!(second > first);
    let last = |node: &TestNode| node.raft.raft.raft_log.last_index();
    let count = last(node);
    node.propose(first, vec![1, 2, 3]);
    assert_eq!(last(node), count);
    node.propose(second, vec![1, 2, 3]);
    assert_eq!(last(node), count + 1);
}
