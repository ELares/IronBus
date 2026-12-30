// SPDX-License-Identifier: MIT OR Apache-2.0
//! A whole cluster in one thread, whose nodes crash and whose messages get lost. Each run is decided by its seed, so it can be repeated.

use super::*;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::replicated::ReplicatedFile;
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

struct Cluster {
    seed: u64,
    random: SplitMix64,
    disks: Vec<(Disk, FaultControl)>,
    /// Whose disk stops soon.
    is_stopping: Vec<bool>,
    /// The nodes that are running.
    nodes: Vec<Option<TestNode>>,
    brokers: Vec<Option<Broker>>,
    /// What the nodes save at the moment.
    saves: Vec<Option<Save<Disk>>>,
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
        let mut this = Cluster {
            seed,
            random: SplitMix64::new(seed),
            disks: (0..size).map(|_| FaultFs::new(InMemoryFs::new())).collect(),
            is_stopping: vec![false; size],
            nodes: (0..size).map(|_| None).collect(),
            brokers: (0..size).map(|_| None).collect(),
            saves: (0..size).map(|_| None).collect(),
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
        assert!(is_saved || self.saves[at].is_some(), "seed {}", self.seed);
        self.crash(at);
    }

    /// The thread that saves the files of a node has done its work.
    fn save(&mut self, at: usize) {
        let (Some(node), Some(save)) = (&mut self.nodes[at], self.saves[at].take()) else {
            return;
        };
        let index = save.run().map_err(NodeError::Files);
        if let Err(error) = index.and_then(|index| node.is_saved(index)) {
            self.end(at, &error);
        }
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
        self.saves[at] = None;
        self.proposals
            .lock()
            .unwrap()
            .retain(|(node, ..)| *node != at);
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
                assert!(self.saves[at].is_none(), "seed {}", self.seed);
                self.saves[at] = Some(save);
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
        let place = |id: u64| usize::try_from(id - 1).unwrap();
        let (from, to) = (place(message.from), place(message.to));
        if self.broken.contains(&(from, to)) {
            if let Some(node) = &mut self.nodes[from] {
                node.is_unreachable(message.to);
                self.work(from);
            }
            return;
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
        let (what, at) = (self.below(200), self.below(size));
        match what {
            0..=99 if !self.network.is_empty() => {
                let next = self.below(self.network.len());
                if what < 5 {
                    // It arrives twice.
                    self.network.push(self.network[next].clone());
                }
                if what > 95 {
                    self.network.swap_remove(next);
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
            if self.network.is_empty() {
                (0..size).for_each(|at| self.tick(at));
                quiet += 1;
            } else {
                self.deliver(0);
            }
            let is_done = |broker: &Broker| broker.waiting.is_empty();
            if quiet > 3 * ELECTION_TICKS && self.brokers.iter().flatten().any(is_done) {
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
        let root = self.disks[at].0.subdir(FILES_DIR).unwrap();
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
    }
    // Otherwise, this test shows nothing.
    println!("{confirmed} numbers were confirmed, in {terms} terms, and {skipped} entries were saved before a start");
    assert!(confirmed > 4000, "{confirmed}");
    assert!(terms > 500, "{terms}");
    assert!(skipped > 5000, "{skipped}");
}

/// The changes before a save are not made again at the next start, and are there all the same if the power has failed.
#[test]
fn a_start_goes_on_where_the_files_were_saved() {
    let mut cluster = Cluster::new(1, 9);
    cluster.settle();
    for _ in 0..100 {
        if cluster.saves[0].is_some() {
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
