// SPDX-License-Identifier: MIT OR Apache-2.0
//! A whole cluster in one thread, whose nodes crash, whose disks get lost or damage something, and whose messages get lost. Each run is
//! decided by its seed, so it can be repeated.

use super::super::offline::{find, FilesError};
use super::*;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::layout::{check_layout_marker, open_or_upgrade, LayoutMarker};
use ironbus_storage::replicated::{AllFiles, ReplicatedFile};
use ironbus_storage::sim::{seeds, SplitMix64};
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
    /// The sync that its start waits for, until that is done. So it needs the other nodes before it has started.
    start: Option<u64>,
    /// The numbers that are not confirmed yet, each with the sync that it needs.
    waiting: VecDeque<(u64, u64)>,
}

/// What is in a journal instead of a number that the disk has damaged.
const DAMAGED: u64 = u64::MAX;

/// The numbers in a journal.
fn numbers(bytes: &[u8]) -> Vec<u64> {
    assert_eq!(bytes.len() % 8, 0, "an entry was applied in part");
    let number = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap());
    bytes.chunks_exact(8).map(number).collect()
}

/// Whether a journal begins like another one, apart from what is damaged in one of them.
fn begins_with(journal: &[u8], start: &[u8]) -> bool {
    let (journal, start) = (numbers(journal), numbers(start));
    let is_same = |(one, two): (&u64, &u64)| one == two || [*one, *two].contains(&DAMAGED);
    journal.len() >= start.len() && journal.iter().zip(&start).all(is_same)
}

/// What is in the journal in this directory, if there is one.
fn journal<F: Filesystem>(dir: &F) -> Vec<u8> {
    if dir.exists("journal").unwrap() {
        read(dir, "journal")
    } else {
        Vec::new()
    }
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
    /// See [`Node::version`].
    version: u64,
    files: AllFiles<Disk>,
    applier: Applier<Disk>,
}

/// The place of a node in the lists of a [`Cluster`].
fn place(id: u64) -> usize {
    usize::try_from(id - 1).unwrap()
}

/// The id of a disk. The first one of a node has the number of the node, and later ones have higher numbers than all nodes.
fn disk_id(number: u64) -> DataId {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&number.to_le_bytes());
    DataId::from_bytes(&bytes).unwrap()
}

/// The members of a new cluster.
fn first_members(size: usize) -> Members {
    let nodes = (1..=size as u64).map(|id| {
        let (data, counts) = (disk_id(id), true);
        (id, Member { data, counts })
    });
    Members {
        cluster: disk_id(1),
        since: 0,
        nodes: nodes.collect(),
    }
}

struct Cluster {
    seed: u64,
    random: SplitMix64,
    disks: Vec<(Disk, FaultControl)>,
    /// The directories of the files on these disks.
    dirs: Vec<Disk>,
    /// Which disk each node has.
    disk_ids: Vec<DataId>,
    /// How many disks there were.
    disk_count: u64,
    /// The list of the members that each node has stored apart from its log. A node with a new disk has none yet.
    lists: Vec<Option<Members>>,
    /// All lists that there were, with their numbers.
    all_lists: BTreeMap<u64, Members>,
    /// Which member somebody wants to remove.
    leaves: Option<u64>,
    /// Which nodes were removed, and still have their disk.
    is_removed: Vec<bool>,
    /// Whose disk stops soon.
    is_stopping: Vec<bool>,
    /// On which nodes no broker can start, whatever the files are like.
    cannot_start: Vec<bool>,
    /// The nodes that are running.
    nodes: Vec<Option<TestNode>>,
    brokers: Vec<Option<Broker>>,
    /// What the nodes save at the moment, and what still waits for that.
    saves: Vec<VecDeque<Save<Disk>>>,
    copies: Vec<Copying>,
    /// How many copies were completed, and how many were not.
    copied: (u64, u64),
    /// How many of the complete ones were for a node with damaged files, which has kept its log.
    repaired: usize,
    /// How many have ended because the files turned out to be damaged.
    outdated: usize,
    /// How many entries the nodes did not have to apply again when they started.
    skipped: u64,
    /// How many numbers were only in the log of a node after a crash, and how often its files did not fit together yet.
    only_in_log: (usize, usize),
    /// How often a disk has damaged something, and how often a broker has not started because of that.
    damaged: (usize, usize),
    /// How often a broker has found it while it was running.
    found: usize,
    /// How often a broker has given up what was damaged.
    given_up: usize,
    /// How often a node has offered damaged files to another one, because it did not work without that.
    offered: usize,
    proposals: Proposals,
    /// The messages that have not arrived yet, each with the disk of the node that has sent it.
    network: Vec<(Message, DataId)>,
    /// Which nodes cannot reach which.
    broken: BTreeSet<(usize, usize)>,
    /// Who has led in which term.
    leaders: BTreeMap<u64, usize>,
    /// How many numbers there were.
    count: u64,
    /// Whether the disks damage something from time to time. Then, nobody removes a node, because the others could be damaged.
    has_damage: bool,
    /// Whether nobody replaces a disk, or changes the members.
    has_fixed_members: bool,
    /// Whether the nodes can repair their files. Otherwise, those with damaged ones need all files of another node.
    has_repairs: bool,
    /// The nodes whose checks do not come to their end at the moment.
    slow_checks: BTreeSet<usize>,
    /// How many damaged numbers were repaired, and how many checks have ended while something was still damaged.
    checked: (usize, usize),
    /// Since which tick of a node somebody tries to repair its files with this version.
    repairs_since: BTreeMap<usize, (u64, u64)>,
    /// The numbers that a broker has confirmed.
    confirmed: Vec<u64>,
    /// What is in the journal after each entry, if a node has said that it has all changes up to there.
    journals: BTreeMap<u64, Vec<u8>>,
}

impl Cluster {
    fn new(size: usize, seed: u64) -> Cluster {
        Cluster::begin(size, size, seed, None)
    }

    /// A new cluster of `size` nodes. One of them can have files already, as after a restore. Then the others get them, and do not count
    /// before that. If there are more `machines` than nodes, the others want to become members, too.
    fn begin(size: usize, machines: usize, seed: u64, has_files: Option<usize>) -> Cluster {
        let mut first = first_members(size);
        for (id, member) in &mut first.nodes {
            member.counts = !has_files.is_some_and(|at| at != place(*id));
        }
        let new_disk = |_| FaultFs::new(InMemoryFs::new());
        let disks: Vec<_> = (0..machines).map(new_disk).collect();
        let dirs = disks
            .iter()
            .map(|(disk, _)| disk.subdir(FILES_DIR).unwrap());
        let mut this = Cluster {
            seed,
            random: SplitMix64::new(seed),
            dirs: dirs.collect(),
            disk_ids: (1..=machines as u64).map(disk_id).collect(),
            // The next one must not have the number of a node.
            disk_count: 100,
            lists: (0..machines)
                .map(|at| (at < size).then(|| first.clone()))
                .collect(),
            all_lists: BTreeMap::new(),
            leaves: None,
            is_removed: vec![false; machines],
            disks,
            is_stopping: vec![false; machines],
            cannot_start: vec![false; machines],
            nodes: (0..machines).map(|_| None).collect(),
            brokers: (0..machines).map(|_| None).collect(),
            saves: (0..machines).map(|_| VecDeque::new()).collect(),
            copies: Vec::new(),
            copied: (0, 0),
            repaired: 0,
            outdated: 0,
            skipped: 0,
            only_in_log: (0, 0),
            damaged: (0, 0),
            found: 0,
            given_up: 0,
            offered: 0,
            proposals: Proposals::default(),
            network: Vec::new(),
            broken: BTreeSet::new(),
            leaders: BTreeMap::new(),
            count: 0,
            has_damage: false,
            has_fixed_members: false,
            has_repairs: false,
            slow_checks: BTreeSet::new(),
            checked: (0, 0),
            repairs_since: BTreeMap::new(),
            confirmed: Vec::new(),
            journals: BTreeMap::new(),
        };
        if let Some(at) = has_files {
            this.write_first_files(at);
        }
        (0..machines).for_each(|at| this.start(at));
        this
    }

    /// What a broker without a cluster has left on this disk. It has confirmed all of it.
    fn write_first_files(&mut self, at: usize) {
        let dir = &self.dirs[at];
        open_or_upgrade(dir).unwrap();
        let others = dir.subdir("others").unwrap();
        self.count = 5;
        self.confirmed = (1..=self.count).collect();
        let numbers = self.confirmed.iter().flat_map(|it| it.to_le_bytes());
        for (dir, name, content) in [
            (dir, "journal", numbers.collect()),
            (&others, "file-1", vec![7; 100]),
        ] {
            let file = dir.create_new(name).unwrap();
            file.write_all_at(&content, 0).unwrap();
            file.sync_all().unwrap();
            dir.sync_dir().unwrap();
        }
    }

    fn below(&mut self, end: usize) -> usize {
        usize::try_from(self.random.next_u64() % end as u64).unwrap()
    }

    fn start(&mut self, at: usize) {
        let Some(members) = &self.lists[at] else {
            // It has to join first.
            return;
        };
        let proposals = Arc::clone(&self.proposals);
        let propose = move |term, entry| proposals.lock().unwrap().push_back((at, term, entry));
        let (id, clock) = (at as u64 + 1, ManualClock::new());
        self.repairs_since.remove(&at);
        match Node::open(id, &self.disks[at].0, clock, members, propose) {
            Ok(node) => {
                self.skipped += node.applied;
                self.nodes[at] = Some(node);
                self.work(at);
                self.connect(at);
            }
            Err(error) => self.end(at, &error),
        }
    }

    /// The node ends, and gets a new disk.
    fn lose_disk(&mut self, at: usize) {
        self.crash(at);
        // A connection ends with the node, but what has arrived before that is still there. Whoever sends a copy always hears of its end.
        self.network.retain(|(message, _)| {
            place(message.to) != at || message.get_msg_type() == MessageType::MsgSnapshot
        });
        self.disk_count += 1;
        self.disk_ids[at] = disk_id(self.disk_count);
        self.disks[at] = FaultFs::new(InMemoryFs::new());
        self.dirs[at] = self.disks[at].0.subdir(FILES_DIR).unwrap();
        self.lists[at] = None;
        self.is_removed[at] = false;
    }

    /// The newest list of the members that a node has, apart from this one.
    fn newest_list(&self, apart_from: Option<usize>) -> Option<&Members> {
        let lists = self.lists.iter().enumerate();
        let lists = lists.filter(|(at, _)| Some(*at) != apart_from);
        let lists = lists.filter_map(|(_, list)| list.as_ref());
        lists.max_by_key(|list| list.since)
    }

    /// Whether the others have everything without this node, also if this happens at any time.
    fn can_lose_disk(&self, at: usize) -> bool {
        !self.has_fixed_members && self.are_enough_left(at, |other| self.has_good_files(other))
    }

    /// Whether enough of the others have their first disk, and `is_good`. One of three can lose its disk, or two of five. After that, the
    /// new ones must count before the next one can lose its own. If this one is not a member yet, it may become one at any moment. If
    /// somebody wants to remove one of three, the two others need each other from some moment on.
    fn are_enough_left(&self, at: usize, is_good: impl Fn(usize) -> bool) -> bool {
        let newest = self.newest_list(Some(at));
        let Some(newest) = newest.filter(|_| self.leaves.is_none()) else {
            return false;
        };
        let others = newest.nodes.iter();
        let others = others.filter(|(id, _)| place(**id) != at);
        let size = others.clone().count() + 1;
        let has_all = |id: u64, member: &Member| {
            let at = place(id);
            member.counts && member.data == self.disk_ids[at] && is_good(at)
        };
        let missing = others.filter(|(id, member)| !has_all(**id, member));
        missing.count() < (size - 1) / 2
    }

    /// Whether something in the journal of a node is damaged.
    fn is_damaged(&self, at: usize) -> bool {
        // It may be getting the file at the moment, and have only a part of it.
        let bytes = journal(&self.dirs[at]);
        let mut numbers = bytes.chunks_exact(8);
        numbers.any(|number| number == DAMAGED.to_le_bytes())
    }

    /// Whether the files of a node are there, and not damaged.
    fn has_good_files(&self, at: usize) -> bool {
        !self.look(at, |log| log.state().needs_files) && !self.is_damaged(at)
    }

    /// Looks at the log of a node, whether that is there or not.
    fn look<T>(&self, at: usize, what: impl Fn(&RaftLog<Disk, ManualClock>) -> T) -> T {
        if let Some(node) = &self.nodes[at] {
            return what(node.raft.store());
        }
        let dir = self.disks[at].0.subdir(RAFT_DIR).unwrap();
        what(&open_log(&dir, &ManualClock::new()).unwrap())
    }

    /// Whether these nodes have everything for a broker together: files of one of them, and all entries after those.
    fn have_everything(&self, here: &[usize]) -> bool {
        let last = |at: &usize| self.look(*at, |log| (log.last().term, log.last().index));
        let newest = here.iter().copied().max_by_key(last).unwrap();
        let start = self.look(newest, |log| log.state().start);
        here.iter().any(|at| {
            self.look(*at, |log| {
                let is_older = log.last().index >= start.index;
                let has_it = is_older
                    && log
                        .term(start.index)
                        .map_or(true, |term| term == start.term);
                !log.state().needs_files && has_it
            })
        })
    }

    /// The disk of a node damages one of the numbers in its journal, and nobody notices that. Returns whether there was one.
    fn damage(&mut self, at: usize) -> bool {
        let count = journal(&self.dirs[at]).len() / 8;
        if count == 0 {
            return false;
        }
        let place = self.below(count);
        self.write_number(at, place, DAMAGED);
        self.damaged.0 += 1;
        true
    }

    /// Changes a number in the journal of a node, although that is not a change by the node.
    fn write_number(&self, at: usize, place: usize, number: u64) {
        let dir = self.disks[at].0.inner().subdir(FILES_DIR).unwrap();
        let file = dir.open("journal").unwrap();
        file.write_all_at(&number.to_le_bytes(), 8 * place as u64)
            .unwrap();
        file.sync_data().unwrap();
    }

    /// Like [`Cluster::damage`]. But if nodes can repair their files, several of them can have damaged ones at the same time, as long as enough
    /// of them have this number.
    fn damage_some_number(&mut self, at: usize) -> bool {
        if !self.has_repairs {
            return self.damage(at);
        }
        let count = journal(&self.dirs[at]).len() / 8;
        let place = self.below(count.max(1));
        let has_it = |other: usize| {
            // It may be getting the file at the moment, and have only a part of it.
            let journal = journal(&self.dirs[other]);
            let number = journal.chunks_exact(8).nth(place);
            number.is_some_and(|number| number != DAMAGED.to_le_bytes())
        };
        let can_damage = count > 0 && self.are_enough_left(at, has_it);
        if can_damage {
            self.write_number(at, place, DAMAGED);
            self.damaged.0 += 1;
        }
        can_damage
    }

    /// From time to time, a disk damages something, that of this node or of the one that serves the clients.
    fn damage_something(&mut self, at: usize) {
        if self.below(1000) == 0 && self.can_damage(at) && self.damage_some_number(at) {
            // If a broker runs there, it reads that at once. Otherwise, other nodes could get the damaged files before.
            self.find_damage(at);
        }
        // Copies do not take long, so it has to be more likely then.
        let seldom = if self.copies.is_empty() { 1000 } else { 50 };
        if self.below(seldom) == 0 {
            let at = self.serving().filter(|at| self.can_damage(*at));
            if let Some(at) = at.filter(|at| self.damage_some_number(*at)) {
                self.find_damage(at);
            }
        }
    }

    /// The broker of a node reads something damaged, and tells the files that. After that, it can do nothing any more.
    fn find_damage(&mut self, at: usize) {
        let Some(broker) = self.brokers[at].take() else {
            return;
        };
        assert!(broker.files.damage().is_none());
        for what in ["the journal", "something else"] {
            broker.files.found_damage(what);
        }
        assert_eq!(broker.files.damage(), Some("the journal"));
        assert!(broker.files.is_closed() && broker.journal.len().is_err());
        // The node hears of it after all that the broker has changed before.
        let all = std::mem::take(&mut *self.proposals.lock().unwrap());
        let (own, others) = all.into_iter().partition(|(from, ..)| *from == at);
        *self.proposals.lock().unwrap() = others;
        let own: VecDeque<_> = own;
        for (_, term, entry) in own {
            self.nodes[at].as_mut().unwrap().propose(term, entry);
        }
        self.found += 1;
        self.nodes[at]
            .as_mut()
            .unwrap()
            .files_are_damaged(broker.term);
        self.work(at);
    }

    /// Somebody reads all files of a node, and gets good numbers from the others for those that are damaged.
    fn check(&mut self, at: usize) {
        let Some(node) = &self.nodes[at] else {
            return;
        };
        let (version, last) = (node.version(), node.last_change().index);
        if self.has_repairs && node.figures().files.is_none() {
            // It waits until the node has everything.
            return;
        }
        let good_number = |place: usize, other: usize| {
            let node = self.nodes[other].as_ref()?;
            let has_all = node.figures().files?.applied >= last;
            let is_there = other != at && self.are_connected(at, other);
            let numbers = numbers(&journal(&self.dirs[other]));
            let number = numbers.get(place).filter(|number| **number != DAMAGED);
            number.copied().filter(|_| has_all && is_there)
        };
        let own = numbers(&journal(&self.dirs[at])).into_iter().enumerate();
        let damaged = own.filter(|(_, number)| *number == DAMAGED);
        let places = damaged.map(|(place, _)| place);
        let good: Vec<(usize, Option<u64>)> = places
            .map(|place| {
                let mut others = 0..self.nodes.len();
                let number = others.find_map(|other| good_number(place, other));
                (place, number.filter(|_| self.has_repairs))
            })
            .collect();
        let mut result = if good.is_empty() {
            Checked::Other
        } else {
            Checked::Repaired
        };
        for (place, number) in good {
            if let Some(number) = number {
                self.write_number(at, place, number);
                self.checked.0 += 1;
            } else {
                result = Checked::Other;
            }
        }
        let is_damaged = self.is_damaged(at);
        let node = self.nodes[at].as_mut().unwrap();
        let since = self.repairs_since.get(&at);
        let since = since.filter(|(other, _)| *other == version);
        let since = since.map_or(node.ticks, |(_, tick)| *tick);
        self.repairs_since.insert(at, (version, since));
        if is_damaged && self.has_repairs && node.ticks - since < SEARCH_TICKS {
            // One of the others can be there again in a moment.
            return;
        }
        self.checked.1 += usize::from(is_damaged);
        let expected = node.is_damaged() && result == Checked::Repaired;
        assert_eq!(node.files_were_checked(version, result), expected);
        self.work(at);
    }

    /// Whether a node waits for the end of a [`Cluster::check`].
    fn is_in_repair(&self, at: usize) -> bool {
        self.nodes[at]
            .as_ref()
            .is_some_and(|node| node.condition == Condition::InRepair)
    }

    /// Whether the others have everything if the disk of this node damages something now, and whether it can be noticed before anybody uses
    /// it. If the broker here is running, it finds that at once. If it is starting, it has read the files already.
    fn can_damage(&self, at: usize) -> bool {
        let is_offer = |message: &Message| {
            message.get_msg_type() == MessageType::MsgSnapshot && place(message.from) == at
        };
        let is_offered = self.network.iter().any(|(message, _)| is_offer(message));
        let is_copied = self.copies.iter().any(|copy| copy.from == at);
        let is_noticed = match &self.brokers[at] {
            Some(broker) => broker.start.is_none() && broker.files.must_be_whole(),
            None => !is_offered && !is_copied,
        };
        let gets_files = self.copies.iter().any(|copy| copy.to == at);
        let is_good = |other| {
            let has_files = !self.look(other, |log| log.state().needs_files);
            has_files && (self.has_repairs || !self.is_damaged(other))
        };
        is_noticed && !gets_files && self.are_enough_left(at, is_good)
    }

    /// A node with a new disk asks another one to take it in, and starts if all have agreed on that.
    fn join(&mut self, at: usize, other: usize) {
        if !self.are_connected(at, other) {
            return;
        }
        let (Some(node), Some(list)) = (&mut self.nodes[other], &self.lists[other]) else {
            return;
        };
        let (id, data) = (at as u64 + 1, self.disk_ids[at]);
        if list.has(id, data) {
            self.lists[at] = Some(list.clone());
            self.start(at);
        } else {
            let _ = node.take_in(id, data, |_| Some(true));
            self.work(other);
        }
    }

    /// Somebody wants to remove a member, and asks the node that leads for that until it is done.
    fn remove(&mut self) {
        let leader = self.brokers.iter().position(Option::is_some);
        let (Some(id), Some(leader)) = (self.leaves, leader) else {
            return;
        };
        let node = self.nodes[leader].as_mut().unwrap();
        let result = node.remove(id);
        // Only the one that leads cannot go.
        assert_eq!(result.is_err(), place(id) == leader, "{result:?}");
        let list = node.members().clone();
        match result {
            Ok(Removal::Waits(_)) => {}
            Err(_) if list.nodes.len() > 1 => node.hand_over(),
            Err(_) => self.leaves = None,
            Ok(Removal::Done) => {
                let counting = list.nodes.iter().filter(|(_, member)| member.counts);
                let (safe, others): (Vec<_>, Vec<_>) = counting
                    .map(|(id, _)| place(*id))
                    .partition(|at| self.safe_list(*at) >= list.since);
                assert!(safe.len() > others.len(), "seed {}: {others:?}", self.seed);
                self.leaves = None;
                // From now on, nobody needs its files, although it may still run.
                self.is_removed[place(id)] = true;
                if self.lists[place(id)].is_none() {
                    // It was about to start. A node with an older list would still take it for a member.
                    self.lose_disk(place(id));
                }
            }
        }
        self.work(leader);
    }

    /// The number of the list with which a node would begin after a crash.
    fn safe_list(&self, at: usize) -> u64 {
        let apart = self.lists[at].as_ref().map_or(0, |list| list.since);
        if self.nodes[at].is_some() {
            return apart;
        }
        // Its disk may have stopped when only its log had the last one.
        let dir = self.disks[at].0.subdir(RAFT_DIR).unwrap();
        let log = open_log(&dir, &ManualClock::new()).unwrap();
        apart.max(log.state().members.since)
    }

    fn are_connected(&self, one: usize, two: usize) -> bool {
        !self.broken.contains(&(one, two)) && !self.broken.contains(&(two, one))
    }

    /// A node connects to all others. Each connection begins with the lists of both.
    fn connect(&mut self, at: usize) {
        for other in 0..self.disks.len() {
            for (from, to) in [(at, other), (other, at)] {
                let is_there = self.nodes[from].is_some() && self.are_connected(from, to);
                if let (true, Some(node)) = (is_there, &mut self.nodes[to]) {
                    let list = self.lists[from].clone().unwrap();
                    if let Err(error) = node.take_members(list) {
                        self.end(to, &error);
                    }
                    self.work(to);
                }
            }
        }
    }

    /// All connections work again.
    fn mend(&mut self) {
        self.broken.clear();
        (0..self.disks.len()).for_each(|at| self.connect(at));
    }

    /// The node ends because somebody wants that. Then it has nothing to do at the next start.
    fn stop(&mut self, at: usize) {
        let Some(node) = &mut self.nodes[at] else {
            return;
        };
        let (applied, needs_files) = (node.applied, node.needs_files());
        if let Err(error) = node.save_at_the_end() {
            return self.end(at, &error);
        }
        let is_saved = needs_files || node.raft.raft.raft_log.store.state().saved == applied;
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

    /// Nobody has to wait for that thread any more. So a node that stops after that does not write its last numbers again when it starts.
    fn save_all(&mut self, at: usize) {
        while !self.saves[at].is_empty() {
            self.save(at);
        }
    }

    /// A node gets the offer of another one with this disk, and may take it.
    fn offer(&mut self, mut message: Message, disk: DataId) {
        let (from, to) = (place(message.from), place(message.to));
        let version = std::mem::take(&mut message.context);
        let version = u64::from_le_bytes(version.as_ref().try_into().unwrap());
        let Some(node) = &mut self.nodes[to] else {
            return self.copy_was_sent(from, to, false);
        };
        let before = node.version();
        let answer = match node.take_offer(message, disk) {
            Ok(answer) => answer,
            Err(error) => {
                self.end(to, &error);
                return self.copy_was_sent(from, to, false);
            }
        };
        let is_new = node.version() != before;
        assert_eq!(is_new, answer == Answer::Takes);
        self.work(to);
        if !is_new || self.nodes[to].is_none() {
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
            version,
            files: AllFiles::new(self.dirs[from].clone(), part_bytes),
            applier,
        });
    }

    /// The files that a node has offered are not there any more. Its connections end now.
    fn forget_offers(&mut self, from: usize) {
        let is_offer = |message: &Message| {
            message.get_msg_type() == MessageType::MsgSnapshot && place(message.from) == from
        };
        let is_for = |(message, _): &(Message, _)| is_offer(message).then_some(place(message.to));
        let nodes: Vec<_> = self.network.iter().filter_map(is_for).collect();
        self.network.retain(|(message, _)| !is_offer(message));
        for to in nodes {
            self.copy_was_sent(from, to, false);
        }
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
            node.end_copy(None).unwrap();
        }
        self.copy_was_sent(from, to, false);
    }

    /// The next part of a copy arrives, or the end of it.
    fn go_on_copying(&mut self, which: usize) {
        let Copying { from, to, .. } = self.copies[which];
        let is_connected = self.are_connected(from, to);
        let sender = self.nodes[from].as_ref();
        // Its files must be the same ones all the time.
        let is_whole = sender.is_some_and(|node| node.version() == self.copies[which].version);
        self.outdated += usize::from(!is_whole && self.is_damaged(from));
        if !is_connected || !is_whole {
            return self.break_copy(which);
        }
        let copy = &mut self.copies[which];
        if let Some(part) = copy.files.next() {
            if let Err(error) = copy.applier.apply(&part.unwrap()) {
                self.end(to, &NodeError::Files(error));
            }
            return;
        }
        let mut copy = self.copies.swap_remove(which);
        let marker = copy.files.marker().unwrap();
        let last_change = self.nodes[from].as_ref().unwrap().last_change();
        let result = copy.applier.end_copy(&marker).map_err(NodeError::Files);
        let node = self.nodes[to].as_mut().unwrap();
        let keeps_log = node.copy.as_ref().is_some_and(|copy| copy.keeps_log);
        if let Err(error) = result.and_then(|()| node.end_copy(Some(last_change))) {
            self.end(to, &error);
            return self.copy_was_sent(from, to, false);
        }
        self.copied.0 += 1;
        self.repaired += usize::from(keeps_log);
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
        // A node that has not made all changes again since its last crash has them in its log, too.
        let is_complete = self.nodes[at].as_ref().is_some_and(Node::files_fit);
        let before = if is_complete {
            journal(&self.dirs[at])
        } else {
            Vec::new()
        };
        let can_be_incomplete = !is_complete || self.is_stopping[at];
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
        // Its files may lack something now, but not together with its log.
        let context = format!("seed {}, node {}", self.seed, at + 1);
        match find(&self.disks[at].0) {
            Ok(found) => {
                let after = journal(&found.files);
                // Its log may say that a broker has cut off the end and written something else there.
                assert!(
                    self.given_up > 0 || begins_with(&after, &before),
                    "{context}: {after:?}, {before:?}"
                );
                let mut numbers = numbers(&after);
                numbers.retain(|number| *number != DAMAGED);
                let is_ascending = numbers.windows(2).all(|pair| pair[0] < pair[1]);
                assert!(
                    is_ascending && !numbers.starts_with(&[0]),
                    "{context}: {numbers:?}"
                );
                let safe = journal(&self.dirs[at]).len();
                self.only_in_log.0 += after.len().saturating_sub(safe) / 8;
            }
            Err(FilesError::Incomplete) if can_be_incomplete => self.only_in_log.1 += 1,
            Err(FilesError::Nothing) if before.is_empty() => {}
            Err(error) => panic!("{context}: {error}"),
        }
    }

    /// Whichever disks a majority has, the one of them with the newest log has everything that was confirmed, unless it is damaged.
    fn check_disks(&self) {
        let Some(list) = self.newest_list(None) else {
            return;
        };
        let counting = list.nodes.iter().filter(|(_, member)| member.counts);
        let majority = counting.clone().count() / 2 + 1;
        let mut found = Vec::new();
        for (id, member) in counting {
            let at = place(*id);
            if member.data != self.disk_ids[at] {
                continue;
            }
            match find(&self.disks[at].0) {
                Ok(it) => {
                    let numbers = numbers(&journal(&it.files));
                    if !numbers.contains(&DAMAGED) {
                        found.push((it.last, numbers));
                    }
                }
                Err(FilesError::Incomplete | FilesError::Nothing) => {}
                Err(error) => panic!("seed {}, node {id}: {error}", self.seed),
            }
        }
        found.sort_by_key(|(last, _)| last.map(|last| (last.term, last.index)));
        // There is a majority of which this is the newest one.
        for (last, numbers) in found.iter().skip(majority - 1) {
            let mut rest = numbers.iter();
            for number in &self.confirmed {
                let is_there = rest.any(|found| found == number);
                assert!(is_there, "seed {}, {last:?}: {number} is lost", self.seed);
            }
        }
    }

    fn tick(&mut self, at: usize) {
        let is_slow = self.slow_checks.contains(&at);
        if self.is_in_repair(at) && !is_slow && (!self.has_repairs || self.below(4) == 0) {
            self.check(at);
        }
        let Some(node) = &mut self.nodes[at] else {
            return;
        };
        // Raft would choose it at random in each term. Then no run could be repeated.
        let term = node.raft.raft.term;
        let mut random = SplitMix64::new(self.seed ^ (term << 8) ^ at as u64);
        let more = usize::try_from(random.next_u64() % ELECTION_TICKS as u64).unwrap();
        (node.raft.raft).set_randomized_election_timeout(ELECTION_TICKS + more);
        match node.tick() {
            Ok(()) => self.work(at),
            Err(error) => self.end(at, &error),
        }
        self.compare_files(at);
    }

    /// If a node says that its files are what they should be, they are the same as those of all other nodes with the same changes, apart from
    /// damage. So each of them can repair those of another one.
    fn compare_files(&mut self, at: usize) {
        let files = self.nodes[at].as_ref().and_then(|it| it.figures().files);
        let Some(Files { applied, .. }) = files else {
            return;
        };
        let journal = journal(&self.dirs[at]);
        let known = self.journals.entry(applied);
        let known = known.or_insert_with(|| journal.clone());
        let is_same = known.len() == journal.len() && begins_with(&journal, known);
        assert!(is_same, "seed {}, node {}: {applied}", self.seed, at + 1);
    }

    /// Lets a node do all that there is to do.
    fn work(&mut self, at: usize) {
        let disk = self.disk_ids[at];
        while let Some(node) = &mut self.nodes[at] {
            let network = &mut self.network;
            let mut has_offered = false;
            // An offer that Raft has made already goes out before the node does anything else, such as starting its broker.
            let (waits, knows_damage) = (node.waits, node.is_damaged());
            let version = node.version();
            let result = node.work(&mut |mut message| {
                if message.get_msg_type() == MessageType::MsgSnapshot {
                    has_offered = true;
                    // Whoever takes the files to the other node remembers it.
                    message.context = version.to_le_bytes().to_vec().into();
                }
                network.push((message, disk));
            });
            let has_more = match result {
                Ok(has_more) => has_more,
                Err(error) => return self.end(at, &error),
            };
            if has_offered && self.is_damaged(at) {
                let (most, context) = (ELECTION_TICKS as u64, (self.seed, at, knows_damage));
                assert!(waits >= most, "{context:?}: {waits}");
                self.offered += 1;
            }
            let node = self.nodes[at].as_mut().unwrap();
            let list = node.members();
            let known = self.all_lists.entry(list.since).or_insert(list.clone());
            assert_eq!(known, list, "seed {}, node {}", self.seed, at + 1);
            if self.lists[at].as_ref() != Some(list) {
                // It is on the disk later than what the node itself has stored, and the disk can stop between the two.
                if let Err(error) = self.disks[at].0.sync_dir() {
                    return self.end(at, &NodeError::Files(error));
                }
                self.lists[at] = Some(list.clone());
            }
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

    /// A new broker has all that was ever confirmed, in the same order. If something is damaged, it only starts if it does not have to be
    /// whole, and gives up what comes after that.
    fn start_broker(&mut self, at: usize, term: u64, files: ReplicatedFs<Disk>) {
        let context = format!("seed {}, node {}, term {term}", self.seed, at + 1);
        let other = self.leaders.insert(term, at);
        // It can start there again after a search for a better node, but nowhere else.
        assert!(
            other.is_none() || other == Some(at),
            "{context}: {other:?} leads"
        );
        if self.cannot_start[at] {
            self.nodes[at].as_mut().unwrap().stop_leading();
            return self.work(at);
        }
        if self.has_damage && files.must_be_whole() && self.below(2) == 0 && self.can_damage(at) {
            self.damage_some_number(at);
        }
        let list = self.lists[at].as_ref().unwrap();
        assert!(list.nodes[&(at as u64 + 1)].counts, "{context}: {list:?}");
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
        let mut found = numbers(&read(&files, "journal"));
        if let Some(end) = found.iter().position(|number| *number == DAMAGED) {
            if files.must_be_whole() {
                self.damaged.1 += 1;
                self.nodes[at].as_mut().unwrap().files_are_damaged(term);
                return self.work(at);
            }
            self.given_up += 1;
            journal.set_len(8 * end as u64).unwrap();
            found.truncate(end);
            self.confirmed.retain(|number| found.contains(number));
        }
        let mut rest = found.iter();
        for number in &self.confirmed {
            assert!(
                rest.any(|found| found == number),
                "{context}: {number} is lost"
            );
        }
        let started = if files.exists("started").unwrap() {
            files.open("started").unwrap()
        } else {
            files.create_new("started").unwrap()
        };
        started.write_all_at(&term.to_le_bytes(), 0).unwrap();
        self.brokers[at] = Some(Broker {
            term,
            start: Some(files.start_sync().unwrap()),
            files,
            journal,
            waiting: VecDeque::new(),
        });
    }

    /// Whether the one that leads has forgotten entries which this node lacks.
    fn needs_all_files(&self, at: usize) -> bool {
        let leader = self.serving().unwrap();
        let leader = &self.nodes[leader].as_ref().unwrap().raft.raft;
        let first = leader.raft_log.first_index();
        let dir = self.disks[at].0.subdir(RAFT_DIR).unwrap();
        let log = open_log(&dir, &ManualClock::new()).unwrap();
        log.last().index + 1 < first
    }

    /// The node whose broker has started, if there is one.
    fn serving(&self) -> Option<usize> {
        let has_started = |broker: &Broker| broker.start.is_none();
        let mut brokers = self.brokers.iter();
        brokers.position(|broker| broker.as_ref().is_some_and(has_started))
    }

    /// The broker of a node writes the next number.
    fn write(&mut self, at: usize) {
        let broker = self.brokers[at].as_mut();
        let Some(broker) = broker.filter(|broker| broker.start.is_none()) else {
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

    /// Notes whether the broker of a node has started now, and which numbers it confirms.
    fn confirm(&mut self, at: usize) {
        let Some(broker) = &mut self.brokers[at] else {
            return;
        };
        if let Some(sync) = broker.start {
            if !broker.files.is_synced(sync).unwrap() {
                return;
            }
            broker.start = None;
            let node = self.nodes[at].as_mut().unwrap();
            node.broker_has_started(broker.term);
        }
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
        let (message, disk) = self.network.swap_remove(at);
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
            return self.offer(message, disk);
        }
        if let Some(node) = &mut self.nodes[to] {
            node.receive(message, disk);
            self.work(to);
        }
    }

    /// Lets time pass until a broker runs. Nobody new asks for a place in the meantime.
    fn wait_for_broker(&mut self) -> usize {
        for _ in 0..1000 {
            self.pass();
            if let Some(at) = self.serving() {
                return at;
            }
        }
        panic!("no broker runs: {:?}", self.lists);
    }

    /// Some time passes, and the nodes do all that they have to do, also with their copies.
    fn pass(&mut self) {
        (0..self.disks.len()).for_each(|at| self.tick(at));
        self.exchange();
        while !self.copies.is_empty() {
            self.go_on_copying(0);
            self.exchange();
        }
    }

    /// The nodes do all that they have to do, but no time passes.
    fn exchange(&mut self) {
        self.exchange_through(|_, message| Some(message));
    }

    /// Like [`Cluster::exchange`], but `pass` says what arrives of each message.
    fn exchange_through(&mut self, mut pass: impl FnMut(&mut Self, Message) -> Option<Message>) {
        for _ in 0..10_000 {
            if !self.proposals.lock().unwrap().is_empty() {
                self.take_proposal();
            } else if !self.network.is_empty() {
                let (message, disk) = self.network.swap_remove(0);
                if let Some(message) = pass(self, message) {
                    self.network.push((message, disk));
                    self.deliver(self.network.len() - 1);
                }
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
        let new = (0..size).find(|at| self.lists[*at].is_none());
        if let (Some(at), 0) = (new, self.below(20)) {
            let other = self.below(size);
            // If there was no such member before, it comes some time later.
            let list = self.newest_list(None);
            let is_member = list.is_some_and(|list| list.nodes.contains_key(&(at as u64 + 1)));
            if is_member || self.below(4) == 0 {
                self.join(at, other);
            }
        }
        if !self.has_fixed_members && self.below(50) == 0 {
            if self.leaves.is_none() && self.below(10) == 0 && !self.has_damage {
                let id = self.below(size) as u64 + 1;
                // Nobody does that while the disk of another one is gone.
                let nodes = self.newest_list(None).into_iter().flat_map(|it| &it.nodes);
                let mut others = nodes.filter(|(other, _)| **other != id);
                if others.all(|(other, member)| member.data == self.disk_ids[place(*other)]) {
                    self.leaves = Some(id);
                }
            }
            self.remove();
        }
        let removed = self.is_removed.iter().position(|is_removed| *is_removed);
        if let (Some(at), 0) = (removed, self.below(100)) {
            self.lose_disk(at);
        }
        let knows_damage =
            |node: &Option<TestNode>| node.as_ref().is_some_and(TestNode::is_damaged);
        if let Some(at) = self.nodes.iter().position(knows_damage) {
            if self.below(500) == 0 && self.can_lose_disk(at) {
                // Somebody replaces it.
                self.lose_disk(at);
            }
        }
        let (what, at) = (self.below(200), self.below(size));
        // Not all of it can happen at the same time.
        let seldom = if self.has_damage { 8000 } else { 1000 };
        if self.below(seldom) == 0 && self.can_lose_disk(at) {
            self.lose_disk(at);
        }
        if self.has_damage {
            self.damage_something(at);
        }
        match what {
            0..=99 if !self.network.is_empty() => {
                let next = self.below(self.network.len());
                if what < 5 {
                    // It arrives twice.
                    self.network.push(self.network[next].clone());
                }
                if what > 95 {
                    let (message, _) = self.network.swap_remove(next);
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
            198 | 199 => self.mend(),
            _ => {}
        }
    }

    /// Everything works again. Runs until all nodes are at rest and have the same files.
    fn settle(&mut self) {
        self.has_damage = false;
        self.mend();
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
                self.remove();
                for at in 0..size {
                    // If a node does not know that its files are damaged, somebody has to replace it.
                    let knows_it = self.nodes[at].as_ref().is_some_and(TestNode::is_damaged);
                    let leader = self.brokers.iter().position(Option::is_some);
                    let is_other = leader.is_some_and(|leader| leader != at);
                    let is_useless = is_other && self.is_damaged(at) && !knows_it;
                    if is_useless && self.has_repairs {
                        self.check(at);
                    } else if self.is_removed[at]
                        || (is_useless && self.are_enough_left(at, |_| true))
                    {
                        self.lose_disk(at);
                    }
                }
                for (at, other) in (0..size * size).map(|both| (both / size, both % size)) {
                    if self.lists[at].is_none() {
                        self.join(at, other);
                    }
                }
                quiet += 1;
            } else {
                self.deliver(0);
            }
            let is_done = |it: &Broker| it.start.is_none() && it.waiting.is_empty();
            let mut applied = self.nodes.iter().flatten().map(|node| node.applied);
            let first = applied.next();
            if quiet > 3 * ELECTION_TICKS
                && self.leaves.is_none()
                && self.brokers.iter().flatten().any(is_done)
                && applied.all(|other| Some(other) == first)
                && self.is_whole()
            {
                break;
            }
        }
        if !self.is_whole() {
            (0..size).for_each(|at| self.print(at));
            panic!("seed {}: {:?}", self.seed, self.lists);
        }
        let leading = self.brokers.iter().flatten().count();
        assert_eq!(leading, 1, "seed {}", self.seed);
    }

    /// Whether all nodes are there, and count, and have good files.
    fn is_whole(&self) -> bool {
        if (0..self.disks.len()).any(|at| !self.has_good_files(at)) {
            return false;
        }
        let mut lists = self.lists.iter().flatten();
        let has_all = |list: &Members| {
            list.nodes.len() == self.disks.len() && list.nodes.values().all(|member| member.counts)
        };
        self.nodes.iter().all(Option::is_some) && lists.all(has_all)
    }

    /// Another node leads from now on. No time passes.
    fn let_lead(&mut self, at: usize) {
        let (leader, node) = self.leader();
        node.raft.transfer_leader(at as u64 + 1);
        self.work(leader);
        self.exchange();
        let leader = &self.nodes[at].as_ref().unwrap().raft.raft;
        assert_eq!(leader.state, StateRole::Leader);
    }

    /// Lets time pass until a broker runs, and returns how many ticks that were.
    fn count_ticks(&mut self) -> usize {
        for tick in 0..1000 {
            if self.serving().is_some() {
                return tick;
            }
            self.pass();
        }
        for at in 0..self.nodes.len() {
            self.print(at);
        }
        panic!("seed {}: no broker runs", self.seed);
    }

    /// Prints what a node knows, for a test that has failed.
    fn print(&self, at: usize) {
        let Some(node) = &self.nodes[at] else {
            println!(
                "node {}: not there, good files: {}",
                at + 1,
                self.has_good_files(at)
            );
            return;
        };
        let (raft, state) = (&node.raft.raft, node.raft.store().state());
        let lead = node.lead.as_ref();
        let lead = lead.map(|lead| {
            (
                lead.term,
                lead.files.is_some(),
                lead.has_started,
                &lead.search,
            )
        });
        println!(
            "node {}: {:?} in term {}, leader {}, lead {lead:?}, yields {}, waits {}, copy {}, damaged {} (knows it: {}), \
             needs files {}, fits at {:?}, start {:?}, saved {}, applied {}, committed {}, last {}",
            at + 1,
            raft.state,
            raft.term,
            raft.leader_id,
            node.yields,
            node.waits,
            node.copy.is_some(),
            self.is_damaged(at),
            node.is_damaged(),
            state.needs_files,
            state.fits_at,
            state.start,
            state.saved,
            node.applied,
            raft.raft_log.committed,
            raft.raft_log.last_index(),
        );
        for (id, other) in raft.prs().iter() {
            println!(
                "  {id}: {:?}, matched {}, next {}",
                other.state, other.matched, other.next_idx
            );
        }
        for (id, report) in &node.reports {
            println!(
                "  {id}: {:?} at {} of {}",
                report.ability, report.at, node.ticks
            );
        }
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
    let (mut copied, mut broken, mut disks) = (0, 0, 0);
    let (mut only_in_log, mut incomplete) = (0, 0);
    let (mut added, mut removed) = (0, 0);
    let (mut damaged, mut refused, mut repaired, mut given_up) = (0, 0, 0, 0);
    let (mut found, mut outdated) = (0, 0);
    let (mut good_bytes, mut without_help) = (0, 0);
    let seeds = seeds(0..150);
    let count = seeds.end - seeds.start;
    for seed in seeds {
        let size = if seed % 3 == 0 { 5 } else { 3 };
        let has_files = (seed % 4 == 1).then(|| place(seed % size as u64 + 1));
        let at_first = if seed % 4 == 3 { size - 2 } else { size };
        let mut cluster = Cluster::begin(at_first, size, seed, has_files);
        cluster.has_damage = seed % 2 == 0;
        cluster.has_repairs = seed % 4 == 0;
        for step in 0..8000 {
            cluster.step();
            if step % 500 == 0 {
                cluster.check_disks();
            }
        }
        cluster.settle();
        let sizes = cluster.all_lists.values().map(|list| list.nodes.len());
        let sizes: Vec<usize> = sizes.collect();
        added += sizes.windows(2).filter(|two| two[0] < two[1]).count();
        removed += sizes.windows(2).filter(|two| two[0] > two[1]).count();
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
        disks += cluster.disk_count - 100;
        only_in_log += cluster.only_in_log.0;
        incomplete += cluster.only_in_log.1;
        damaged += cluster.damaged.0;
        refused += cluster.damaged.1;
        found += cluster.found;
        outdated += cluster.outdated;
        repaired += cluster.repaired;
        // If a broker ends before the others have what it has changed, the next one has to give up the same once more.
        given_up += usize::from(cluster.given_up > 0);
        if cluster.has_repairs {
            good_bytes += cluster.checked.0;
            without_help += cluster.checked.1;
        }
    }
    // Otherwise, this test shows nothing.
    println!("{confirmed} numbers were confirmed, in {terms} terms, and {skipped} entries were saved before a start");
    println!("{copied} copies were completed, and {broken} were not; {disks} disks were lost");
    println!("{added} nodes were added, and {removed} were removed");
    println!("after the crashes, {only_in_log} numbers were only in a log, and {incomplete} nodes were incomplete");
    println!("{damaged} times, a disk has damaged something; {refused} brokers did not start with that, {found} ended because of it, and in {given_up} courses, one did not care; {repaired} nodes got good files, and {outdated} copies ended because of damage");
    println!("{good_bytes} damaged numbers were repaired, and {without_help} times, nobody could do that");
    assert!(confirmed > 2500, "{confirmed}");
    assert!(terms > 400, "{terms}");
    assert!(skipped > 5000, "{skipped}");
    assert!(copied > 200 && broken > 30, "{copied} {broken}");
    assert!(disks > 200, "{disks}");
    assert!(added > 150 && removed > 100, "{added} {removed}");
    assert!(
        only_in_log > 100 && incomplete > 10,
        "{only_in_log} {incomplete}"
    );
    assert!(damaged > 100 && refused > 40, "{damaged} {refused}");
    assert!(found > 15 && outdated > 3, "{found} {outdated}");
    assert!(repaired > 8, "{repaired}");
    assert!(good_bytes > 50, "{good_bytes}");
    // There were good files all the time. But a node is only asked three times to lead, and seldom, something else goes wrong each time. Or
    // a leader that did not know yet that its files were damaged had to give them to another node, and the third one had missed too much.
    let most = 1 + usize::try_from(count / 1000).unwrap();
    assert!(given_up <= most, "{given_up}");
}

/// A cluster in which everything is saved, so that a start would not write it again. Its leader, and the two other nodes.
fn cluster_with_saved_files(seed: u64) -> (Cluster, usize, [usize; 2]) {
    let (mut cluster, _) = cluster_with_entries(seed);
    let leader = cluster.leader().0;
    (cluster, leader, [(leader + 1) % 3, (leader + 2) % 3])
}

/// Its files are damaged, but those of the others are not. It gets those after that.
#[test]
fn a_leader_with_damaged_files_lets_another_node_lead() {
    for (seed, is_other_damaged) in seeds(0..10).flat_map(|seed| [(seed, false), (seed, true)]) {
        let (mut cluster, good, [bad, other]) = cluster_with_saved_files(300 + seed);
        cluster.damage(bad);
        if is_other_damaged {
            cluster.damage(other);
        }
        let everything = cluster.confirmed.clone();
        cluster.let_lead(bad);
        assert_eq!(cluster.damaged.1, 1);
        // The other one may have to find out about its own files, too.
        let ticks = cluster.count_ticks();
        assert!((1..3).contains(&ticks), "seed {seed}: {ticks}");
        let leader = cluster.leader().0;
        assert!(leader == good || (leader == other && !is_other_damaged));
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));

        // It knows that now. So it does not even try to start a broker, and does not ask a node that knows the same about itself.
        let refused = cluster.damaged.1;
        cluster.let_lead(bad);
        assert_eq!(cluster.damaged.1, refused);
        let ticks = cluster.count_ticks();
        assert!((1..3).contains(&ticks), "seed {seed}: {ticks}");
        let leader = cluster.leader().0;
        assert!(leader == good || (leader == other && !is_other_damaged));
        let refused = cluster.damaged.1;
        assert!(refused <= 1 + usize::from(is_other_damaged));
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));

        // Those that know it get good files, one after the other.
        (0..4 * HEARTBEAT_TICKS).for_each(|_| cluster.pass());
        assert_eq!(
            (cluster.repaired, cluster.copied),
            (refused, (refused as u64, 0))
        );
        assert!(!cluster.is_damaged(bad));
        cluster.let_lead(bad);
        assert_eq!(cluster.serving(), Some(bad));
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
    }
}

/// Then somebody has to go on with what there is.
#[test]
fn if_the_files_of_all_nodes_are_damaged_the_last_one_does_what_it_can() {
    for is_one_gone in [false, true] {
        let (mut cluster, first, [second, third]) = cluster_with_saved_files(320);
        for at in 0..3 {
            cluster.damage(at);
        }
        if is_one_gone {
            cluster.crash(third);
        }
        cluster.let_lead(second);
        let ticks = cluster.count_ticks();
        assert_eq!(cluster.given_up, 1);
        // That one could still come back with good files, but the others do not wait for ever.
        let (refused, expected) = if is_one_gone {
            (2, 100..105)
        } else {
            (3, 1..5)
        };
        assert_eq!(cluster.damaged.1, refused);
        assert!(expected.contains(&ticks), "{ticks}");
        assert!(!is_one_gone || cluster.leader().0 == first);
        // From now on, this node has the best files. So the others get them, as soon as all are there.
        assert!(!cluster.leader().1.is_damaged());
        let repaired = if is_one_gone { [0, 1] } else { [2, 2] };
        for repaired in repaired {
            (0..4 * HEARTBEAT_TICKS).for_each(|_| cluster.pass());
            assert_eq!(cluster.repaired, repaired);
            if cluster.nodes[third].is_none() {
                cluster.start(third);
            }
        }
        assert!([first, second].iter().all(|at| cluster.has_good_files(*at)));
        // The one that was gone does not know whether its files are damaged.
        assert!(is_one_gone || cluster.has_good_files(third));
    }
}

/// Nobody has to get all files for a few bytes.
#[test]
fn a_node_repairs_its_files_while_another_one_leads() {
    for seed in seeds(0..10) {
        let (mut cluster, _, [bad, _]) = cluster_with_saved_files(700 + seed);
        cluster.has_repairs = true;
        cluster.slow_checks.insert(bad);
        let everything = cluster.confirmed.clone();
        cluster.let_lead(bad);
        assert!(cluster.damage(bad));
        cluster.find_damage(bad);
        let ticks = cluster.count_ticks();
        assert!(ticks < 3, "seed {seed}: {ticks}");
        let leader = cluster.leader().0;
        assert_ne!(leader, bad);

        // Nobody offers it all files as long as this can end well. It also does not lead, and does not begin again if it is asked to.
        (0..2 * SEARCH_TICKS).for_each(|_| cluster.pass());
        let version = cluster.nodes[bad].as_ref().unwrap().version();
        cluster.let_lead(bad);
        let ticks = cluster.count_ticks();
        assert!(ticks < 3, "seed {seed}: {ticks}");
        assert_ne!(cluster.leader().0, bad);
        let node = cluster.nodes[bad].as_ref().unwrap();
        assert_eq!(
            (node.version(), node.ability()),
            (version, Ability::InRepair)
        );

        cluster.slow_checks.clear();
        (0..SEARCH_TICKS).for_each(|_| cluster.pass());
        assert_eq!((cluster.checked, cluster.copied), ((1, 0), (0, 0)));
        cluster.let_lead(bad);
        assert_eq!(cluster.serving(), Some(bad));
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
    }
}

/// Each number is still good on another node. So nobody has to do without something, however long it takes.
#[test]
fn nothing_is_given_up_if_the_nodes_have_damaged_different_numbers() {
    for is_one_gone in [false, true] {
        let (mut cluster, first, [second, third]) = cluster_with_saved_files(720);
        cluster.has_repairs = true;
        cluster.slow_checks = (0..3).collect();
        let everything = cluster.confirmed.clone();
        for (place, at) in [first, second, third].into_iter().enumerate() {
            cluster.write_number(at, place, DAMAGED);
        }
        if is_one_gone {
            cluster.crash(third);
        }
        cluster.find_damage(first);
        (0..3 * SEARCH_TICKS).for_each(|_| cluster.pass());
        assert_eq!(cluster.serving(), None);
        assert!(cluster.is_in_repair(first) && cluster.is_in_repair(second));

        cluster.slow_checks.clear();
        let ticks = cluster.count_ticks();
        assert!(ticks < 50, "{ticks}");
        (0..SEARCH_TICKS).for_each(|_| cluster.pass());
        let leader = cluster.leader().0;
        let broker = cluster.brokers[leader].as_ref().unwrap();
        assert!(broker.files.must_be_whole());
        let repaired = if is_one_gone { 2 } else { 3 };
        assert_eq!((cluster.checked, cluster.copied), ((repaired, 0), (0, 0)));
        assert!([first, second].iter().all(|at| cluster.has_good_files(*at)));
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
    }
}

/// The broker of one node has found something that nobody else sees, and that nobody can repair. Another node has damaged files, too, but
/// that can still end well.
#[test]
fn a_leader_with_damaged_files_waits_for_the_repair_of_another_node() {
    for goes_away in [false, true] {
        let (mut cluster, other, [bad, gone]) = cluster_with_saved_files(730);
        cluster.has_repairs = true;
        cluster.slow_checks.insert(other);
        let everything = cluster.confirmed.clone();
        cluster.stop(gone);
        assert!(cluster.damage(other));
        cluster.find_damage(other);
        cluster.count_ticks();
        assert_eq!(cluster.leader().0, bad);
        cluster.find_damage(bad);
        (0..3 * SEARCH_TICKS).for_each(|_| cluster.pass());
        assert_eq!(cluster.serving(), None);
        let node = cluster.nodes[bad].as_ref().unwrap();
        let is_leading = node.raft.raft.state == StateRole::Leader;
        assert_eq!((is_leading, node.ability()), (true, Ability::Damaged));

        if goes_away {
            // Then this one cannot know how it ends. It has to do with what there is.
            cluster.stop(other);
            cluster.start(gone);
            let ticks = cluster.count_ticks();
            assert!(ticks < 2 * ELECTION_TICKS, "{ticks}");
            continue;
        }
        cluster.slow_checks.clear();
        let ticks = cluster.count_ticks();
        assert!(ticks < 50, "{ticks}");
        assert_eq!(cluster.leader().0, other);
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
        // The other one needs all files. It gets them when nobody else could need its own ones any more.
        (0..SEARCH_TICKS).for_each(|_| cluster.pass());
        assert_eq!(cluster.copied, (0, 0));
        cluster.start(gone);
        (0..SEARCH_TICKS).for_each(|_| cluster.pass());
        assert_eq!(cluster.copied, (1, 0));
    }
}

#[test]
fn only_a_check_of_the_present_files_says_something() {
    let (mut cluster, bad, _) = cluster_with_saved_files(740);
    let old = cluster.nodes[bad].as_ref().unwrap().version();
    cluster.slow_checks.insert(bad);
    cluster.find_damage(bad);
    let node = cluster.nodes[bad].as_mut().unwrap();
    for result in [Checked::Repaired, Checked::Other, Checked::NeedsAll] {
        assert!(!node.files_were_checked(old, result));
        assert_eq!(node.ability(), Ability::InRepair);
    }
    let now = node.version();
    assert!(node.files_were_checked(now, Checked::Repaired));
    assert_eq!(node.ability(), Ability::Able);
}

/// For example, a file is missing.
#[test]
fn a_node_gets_all_files_if_bytes_do_not_help() {
    let (mut cluster, leader, [bad, _]) = cluster_with_saved_files(741);
    // The broker of the one that leads has no trouble with that, so it goes on.
    for (at, copies) in [(leader, 0), (bad, 1)] {
        let node = cluster.nodes[at].as_mut().unwrap();
        let version = node.version();
        assert!(!node.files_were_checked(version, Checked::NeedsAll));
        (0..4 * HEARTBEAT_TICKS).for_each(|_| cluster.pass());
        assert_eq!(cluster.copied, (copies, 0));
        assert_eq!(cluster.serving(), Some(leader));
        // It can also lead again later.
        let node = cluster.nodes[at].as_ref().unwrap();
        assert_eq!(node.ability(), Ability::Able);
    }
}

/// Once the files of a leader are good again, its broker starts at once. It does not wait for a node that has not answered yet.
#[test]
fn a_leader_goes_on_as_soon_as_its_files_are_repaired() {
    let (mut cluster, other, [bad, gone]) = cluster_with_saved_files(760);
    let everything = cluster.confirmed.clone();
    // Nobody can repair the files of this one. So it cannot lead, but it can give the others what is still good.
    cluster.stop(gone);
    assert!(cluster.damage(other));
    cluster.find_damage(other);
    cluster.count_ticks();
    assert_eq!(cluster.leader().0, bad);
    let node = cluster.nodes[other].as_ref().unwrap();
    assert_eq!(node.ability(), Ability::Damaged);

    let numbers = numbers(&journal(&cluster.dirs[other]));
    let good = numbers.iter().position(|number| *number != DAMAGED);
    cluster.write_number(bad, good.unwrap(), DAMAGED);
    cluster.has_repairs = true;
    cluster.find_damage(bad);
    let ticks = cluster.count_ticks();
    assert!(ticks < 25, "{ticks}");
    assert_eq!(cluster.leader().0, bad);
    assert_eq!((cluster.checked, cluster.copied), ((1, 1), (0, 0)));
    assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
}

/// What the first broker has changed last has to be agreed on before a new one can start with these files. The only other node that is there
/// needs all files for that, also if some are damaged.
#[test]
fn a_node_that_has_given_up_the_search_gives_its_files_to_others() {
    let (mut cluster, bad, [gone, behind]) = cluster_with_saved_files(362);
    cluster.stop(behind);
    while !cluster.needs_all_files(behind) {
        cluster.write(bad);
        cluster.exchange();
        for at in [bad, gone] {
            cluster.save(at);
        }
    }
    cluster.stop(gone);
    (0..3).for_each(|_| cluster.write(bad));
    cluster.start(behind);
    assert!(cluster.damage(bad));
    cluster.find_damage(bad);
    let ticks = cluster.count_ticks();
    assert!((100..110).contains(&ticks), "{ticks}");
    assert_eq!((cluster.serving(), cluster.given_up), (Some(bad), 1));
    assert_eq!(cluster.copied.0, 1);
    cluster.settle();

    // The next time, that node has good files.
    for at in [gone, bad] {
        cluster.let_lead(at);
        assert_eq!(cluster.serving(), Some(at));
    }
    cluster.stop(gone);
    assert!(cluster.damage(bad));
    cluster.find_damage(bad);
    let ticks = cluster.count_ticks();
    assert!(ticks < 5, "{ticks}");
    assert_eq!((cluster.serving(), cluster.given_up), (Some(behind), 1));
}

/// It has good files, but was away, and the connection is slow. As long as it gets entries, it will have everything at some time. The third
/// node is gone, too, perhaps only since it was asked to lead: it had more entries than the slow one has for a long time.
#[test]
fn a_leader_with_damaged_files_waits_for_a_node_that_is_catching_up() {
    // Two messages arrive, and each of them takes so many ticks.
    const TIME: usize = 70;
    for was_asked in [false, true] {
        let (mut cluster, bad, [slow, gone]) = cluster_with_saved_files(363);
        cluster.stop(slow);
        for _ in 0..30 {
            cluster.write(bad);
            cluster.exchange();
        }
        cluster.start(slow);
        if !was_asked {
            cluster.stop(gone);
        }
        assert!(cluster.damage(bad));
        let everything = cluster.confirmed.clone();
        cluster.find_damage(bad);
        let mut on_its_way: Option<(usize, Message)> = None;
        let mut arrived = 0;
        let mut ticks = 0;
        while cluster.serving().is_none() {
            assert!(ticks < 10 * TIME);
            ticks += 1;
            (0..3).for_each(|at| cluster.tick(at));
            if on_its_way.as_ref().is_some_and(|(due, _)| *due == ticks) {
                let (_, message) = on_its_way.take().unwrap();
                hear(cluster.nodes[slow].as_mut().unwrap(), message);
                cluster.work(slow);
                arrived += 1;
            }
            cluster.exchange_through(|cluster, mut message| {
                let to = place(message.to);
                if to == gone && message.get_msg_type() == MessageType::MsgTimeoutNow {
                    cluster.crash(gone);
                    return None;
                }
                if to != slow || message.entries.is_empty() {
                    return Some(message);
                }
                // There is only room for one. The others are lost.
                if on_its_way.is_none() {
                    if arrived == 0 {
                        let half = message.entries.len() / 2;
                        message.entries.truncate(half);
                    }
                    on_its_way = Some((ticks + TIME, message));
                }
                None
            });
        }
        assert!(cluster.nodes[gone].is_none());
        assert_eq!((arrived, cluster.serving()), (2, Some(slow)));
        assert!((2 * TIME..2 * TIME + 15).contains(&ticks), "{ticks}");
        assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
    }
}

/// None of them takes over, for whatever reason. The broker gives nothing up before it has asked each of them as often as it should.
#[test]
fn every_good_node_is_asked_before_something_is_given_up() {
    let (mut cluster, bad, _) = cluster_with_saved_files(364);
    assert!(cluster.damage(bad));
    cluster.find_damage(bad);
    let mut asked = [0; 3];
    let mut ticks = 0;
    while cluster.serving().is_none() {
        assert!(ticks < 10 * SEARCH_TICKS);
        ticks += 1;
        (0..3).for_each(|at| cluster.tick(at));
        cluster.exchange_through(|_, message| {
            let is_asked = message.get_msg_type() == MessageType::MsgTimeoutNow;
            if is_asked {
                asked[place(message.to)] += 1;
            }
            (!is_asked).then_some(message)
        });
    }
    let mut expected = [MOST_ASKED; 3];
    expected[bad] = 0;
    assert_eq!((asked, cluster.serving()), (expected, Some(bad)));
    // This takes longer than a search without any progress.
    assert!(ticks > SEARCH_TICKS, "{ticks}");
    assert_eq!(cluster.given_up, 1);
}

/// The one with good files may only be gone for a moment.
#[test]
fn a_leader_with_damaged_files_waits_for_good_ones() {
    let (mut cluster, good, [bad, other]) = cluster_with_saved_files(340);
    cluster.damage(bad);
    cluster.damage(other);
    let everything = cluster.confirmed.clone();
    cluster.let_lead(bad);
    cluster.crash(good);
    for _ in 0..SEARCH_TICKS / 2 {
        cluster.pass();
        assert_eq!(cluster.serving(), None);
    }
    assert_eq!(cluster.damaged.1, 2);
    cluster.start(good);
    let ticks = cluster.count_ticks();
    assert!(ticks < 10, "{ticks}");
    assert_eq!(cluster.leader().0, good);
    assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
}

/// If somebody stops the node that leads, for example.
#[test]
fn a_node_with_good_files_takes_over() {
    for is_first in [false, true] {
        let (mut cluster, leader, mut others) = cluster_with_saved_files(341);
        if is_first {
            others.reverse();
        }
        let [bad, other] = others;
        cluster.damage(bad);
        cluster.let_lead(bad);
        cluster.count_ticks();
        if cluster.leader().0 != leader {
            cluster.let_lead(leader);
        }
        for _ in 0..HEARTBEAT_TICKS {
            (0..3).for_each(|at| cluster.tick(at));
            cluster.exchange();
        }
        // The one with damaged files gets good ones, but does not have them yet.
        assert_eq!(cluster.leader().0, leader);
        assert_eq!((cluster.copies.len(), cluster.copied.0), (1, 0));
        cluster.leader().1.hand_over();
        cluster.work(leader);
        cluster.exchange();
        assert_eq!(cluster.serving(), Some(other));
        assert_eq!(cluster.damaged.1, 1);
        // They still come from the node that has led before.
        cluster.pass();
        assert_eq!((cluster.copied, cluster.repaired), ((1, 0), 1));
        cluster.let_lead(bad);
        assert_eq!(cluster.serving(), Some(bad));
    }
}

/// It has started with whole files, and finds something later. Then another one goes on with all that was confirmed.
#[test]
fn a_broker_that_finds_damage_ends_and_another_node_leads() {
    for seed in seeds(0..10) {
        let (mut cluster, bad, _) = cluster_with_saved_files(350 + seed);
        (0..3).for_each(|_| cluster.write(bad));
        assert!(cluster.damage(bad));
        let (term, _) = lead(cluster.nodes[bad].as_ref().unwrap());
        cluster.find_damage(bad);
        let ticks = cluster.count_ticks();
        assert!((1..3).contains(&ticks), "seed {seed}: {ticks}");
        assert_ne!(cluster.leader().0, bad);
        assert_eq!((cluster.given_up, cluster.damaged.1), (0, 0));

        // It knows that, and gets good files.
        (0..4 * HEARTBEAT_TICKS).for_each(|_| cluster.pass());
        assert_eq!((cluster.repaired, cluster.copied), (1, (1, 0)));
        assert!(!cluster.is_damaged(bad));
        // Another thread of that broker can still find the damage. But these are other files.
        let node = cluster.nodes[bad].as_mut().unwrap();
        let version = node.version();
        node.files_are_damaged(term);
        assert_eq!((node.is_damaged(), node.version()), (false, version));
        cluster.let_lead(bad);
        assert_eq!(cluster.serving(), Some(bad));
        assert_eq!((cluster.given_up, cluster.damaged.1), (0, 0));
    }
}

/// The others have damaged files, too. So a new broker starts on the same node, but not before the files have all that the first one has
/// changed.
#[test]
fn a_broker_that_finds_damage_starts_again_if_no_other_node_can_lead() {
    let (mut cluster, leader, others) = cluster_with_saved_files(360);
    cluster.settle();
    for at in others {
        cluster.damage(at);
        cluster.nodes[at].as_mut().unwrap().condition = Condition::Damaged;
    }
    assert!(cluster.damage(leader));
    (0..3).for_each(|_| cluster.write(leader));
    cluster.find_damage(leader);
    let mut last = 0;
    for _ in 0..2 {
        // The leader asks the others about their files, and they answer. That it has new entries, nobody has heard yet.
        let is_about_files = |(message, _): &(Message, DataId)| {
            let kinds = [MessageType::MsgHeartbeat, MessageType::MsgHeartbeatResponse];
            kinds.contains(&message.get_msg_type())
        };
        cluster.network.retain(is_about_files);
        last = cluster.network.len();
        (0..last).for_each(|_| cluster.deliver(0));
    }
    assert_eq!(last, 2);
    let term = |cluster: &Cluster| cluster.nodes[leader].as_ref().unwrap().raft.raft.term;
    let before = term(&cluster);
    cluster.tick(leader);
    assert!(cluster.brokers.iter().all(Option::is_none));
    let ticks = cluster.count_ticks();
    assert!((1..3).contains(&ticks), "{ticks}");
    assert_eq!((cluster.serving(), term(&cluster)), (Some(leader), before));
    assert_eq!((cluster.given_up, cluster.damaged.1), (1, 0));
    cluster.settle();
}

/// Nobody else has the files. So it does not help to refuse them.
#[test]
fn a_node_alone_does_what_it_can() {
    let mut cluster = Cluster::new(1, 342);
    cluster.settle();
    (0..5).for_each(|_| cluster.write(0));
    cluster.settle();
    cluster.save_all(0);
    cluster.stop(0);
    cluster.damage(0);
    cluster.start(0);
    cluster.count_ticks();
    assert_eq!((cluster.given_up, cluster.damaged.1), (1, 0));
}

/// Lets time pass until one node gets all files of another one, and returns which one that is.
#[track_caller]
fn wait_for_copy(cluster: &mut Cluster) -> usize {
    for _ in 0..100 {
        if let Some(copy) = cluster.copies.first() {
            return copy.to;
        }
        (0..cluster.nodes.len()).for_each(|at| cluster.tick(at));
        cluster.exchange();
    }
    (0..cluster.nodes.len()).for_each(|at| cluster.print(at));
    panic!("no node gets all files");
}

/// Wherever a node is interrupted while it gets good files: it has them in the end, and does not forget what it has promised to keep.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_node_can_be_interrupted_while_it_gets_good_files() {
    let (mut without_files, mut with_new_ones) = (0, 0);
    let is_over = (0..2000).any(|changes| {
        let (mut cluster, _, [bad, _]) = cluster_with_saved_files(350);
        cluster.damage(bad);
        cluster.let_lead(bad);
        cluster.count_ticks();
        assert_eq!(wait_for_copy(&mut cluster), bad);
        let leader = cluster.leader().0;
        let log = cluster.nodes[bad].as_ref().unwrap().raft.store();
        let (start, last) = (log.state().start, log.last());
        let control = &cluster.disks[bad].1;
        control.stop_after(control.change_count() + changes);
        cluster.is_stopping[bad] = true;
        for _ in 0..HEARTBEAT_TICKS {
            cluster.write(leader);
            cluster.pass();
        }
        let is_over = cluster.nodes[bad].is_some();
        let (state, last_now) = cluster.look(bad, |log| (log.state().clone(), log.last()));
        assert_eq!(state.start, start, "{changes}");
        assert!(last_now.index >= last.index, "{changes}");
        if state.needs_files {
            without_files += 1;
        } else if !is_over {
            with_new_ones += 1;
        }
        cluster.settle();
        assert_eq!((cluster.given_up, cluster.disk_count), (0, 100));
        assert!(cluster.repaired > 0 || !state.needs_files, "{changes}");
        assert_eq!(cluster.files(bad), cluster.files(leader), "{changes}");
        is_over
    });
    println!("{without_files} times, the node was without files, and {with_new_ones} times with new ones");
    assert!(is_over && without_files > 40 && with_new_ones > 6);
}

/// While a node gets all files, it has none, and the one that sends them could be gone in that time. So enough others must have some.
#[test]
fn a_node_keeps_damaged_files_until_others_have_some() {
    for lacks_entries in [false, true] {
        let (mut cluster, good, [bad, other]) = cluster_with_saved_files(352);
        cluster.stop(other);
        while lacks_entries && !cluster.needs_all_files(other) {
            cluster.write(good);
            cluster.exchange();
            for at in [good, bad] {
                cluster.save(at);
            }
        }
        cluster.damage(bad);
        cluster.let_lead(bad);
        for _ in 0..200 {
            cluster.pass();
        }
        assert_eq!(cluster.serving(), Some(good));
        assert!(cluster.nodes[bad].as_ref().unwrap().is_damaged());
        assert_eq!((cluster.copied, cluster.is_damaged(bad)), ((0, 0), true));

        cluster.start(other);
        if lacks_entries {
            // Its files are too old for everybody, so it gets others first. The leader does not even make another offer before that.
            assert_eq!(wait_for_copy(&mut cluster), other);
            assert_eq!(cluster.copies.len(), 1);
            assert!(cluster.nodes[good].as_ref().unwrap().offers.is_empty());
            while !cluster.copies.is_empty() {
                cluster.go_on_copying(0);
            }
            cluster.exchange();
        }
        assert_eq!(wait_for_copy(&mut cluster), bad);
        cluster.pass();
        assert_eq!((cluster.copied.1, cluster.repaired), (0, 1));
        assert!(cluster.has_good_files(bad));
    }
}

/// One node has no files, and another one needs all of them, too. It has to wait, unless nothing works without it.
#[test]
fn a_node_keeps_old_files_while_another_one_has_none() {
    for is_there in [true, false] {
        let (mut cluster, good, [bad, other]) = cluster_with_saved_files(353);
        cluster.damage(bad);
        cluster.let_lead(bad);
        cluster.count_ticks();
        if cluster.leader().0 != good {
            cluster.let_lead(good);
        }
        assert_eq!(wait_for_copy(&mut cluster), bad);
        cluster.stop(other);
        while !cluster.needs_all_files(other) {
            cluster.write(good);
            cluster.exchange();
            cluster.save(good);
        }
        cluster.start(other);
        if !is_there {
            cluster.crash(bad);
        }
        for _ in 0..50 {
            (0..3).for_each(|at| cluster.tick(at));
            cluster.exchange();
        }
        // These two agree on everything, so there is no hurry.
        let copies: Vec<usize> = cluster.copies.iter().map(|copy| copy.to).collect();
        assert_eq!(copies, if is_there { vec![bad] } else { vec![] });
        if is_there {
            cluster.pass();
        } else {
            // Without the other one, nobody can agree on this.
            (0..2).for_each(|_| cluster.write(good));
        }
        assert_eq!(wait_for_copy(&mut cluster), other);
        cluster.settle();
        assert!((0..3).all(|at| cluster.has_good_files(at)));
        assert_eq!((cluster.given_up, cluster.disk_count), (0, 100));
    }
}

/// The one that has sent its files is gone. The other one has none now, but has entries that nobody else has. So it has to lead for a
/// moment, until the third one has them.
#[test]
fn a_node_without_files_lets_another_one_lead() {
    for (is_damaged, knows_it) in [(false, false), (true, false), (true, true)] {
        let (mut cluster, good, [bad, other]) = cluster_with_saved_files(351);
        cluster.damage(bad);
        cluster.let_lead(bad);
        cluster.count_ticks();
        if cluster.leader().0 != good {
            cluster.let_lead(good);
        }
        assert_eq!(wait_for_copy(&mut cluster), bad);
        if is_damaged {
            cluster.damage(other);
            let node = cluster.nodes[other].as_mut().unwrap();
            node.condition = Condition::at_first(knows_it);
        }
        cluster.broken.insert((good, other));
        let count = cluster.confirmed.len();
        for _ in 0..5 {
            cluster.write(good);
            cluster.exchange();
            cluster.go_on_copying(0);
        }
        assert!(cluster.confirmed.len() > count);
        let everything = cluster.confirmed.clone();
        cluster.crash(good);
        cluster.mend();
        assert!(!cluster.has_good_files(bad));
        let ticks = cluster.count_ticks();
        assert_eq!(cluster.leader().0, other);
        // First an election. Then the third one looks for good files, and before that also the one without files.
        let searches = usize::from(is_damaged) + usize::from(knows_it);
        let least = 100 * searches;
        assert!((least..least + 60).contains(&ticks), "{ticks}");
        assert_eq!(cluster.given_up, usize::from(is_damaged));
        assert!(is_damaged || cluster.confirmed == everything);

        // Now it gets the files from there.
        (0..4 * HEARTBEAT_TICKS).for_each(|_| cluster.pass());
        assert_eq!((cluster.copied, cluster.repaired), ((1, 1), 1));
        assert_eq!(cluster.files(bad), cluster.files(other));
        assert!(cluster.has_good_files(bad));
    }
}

/// Others may count on its entries and its votes. So it goes on with these while it gets good files.
#[test]
fn a_node_with_damaged_files_keeps_its_log() {
    let (mut cluster, at) = cluster_with_entries(13);
    cluster.save_all(at);
    let node = cluster.nodes[at].as_mut().unwrap();
    node.save_at_the_end().unwrap();
    node.condition = Condition::Damaged;
    let (term, last) = (node.raft.raft.term, node.raft.store().last());
    let mut state = node.raft.store().state().clone();
    let start = state.start.index;
    assert!(start > 1 && state.saved == last.index && node.is_up_to_date());
    let files = cluster.files(at);
    let offer = |cluster: &Cluster, index: u64, others_have: u64| Message {
        index: others_have,
        ..offer(cluster, at, term, (index, term))
    };

    // It keeps what it has if the others could need its files, or entries that it does not have any more. Raft does not know whether they do.
    let why = "another node may still need its files";
    for (others_have, answer) in [(0, Answer::HasThem), (start - 1, Answer::Refuses(why))] {
        let offer = offer(&cluster, last.index, others_have);
        let node = cluster.nodes[at].as_mut().unwrap();
        assert_eq!(take(node, offer), answer);
    }
    // These files are so old that it does not have all changes since then.
    let too_old = offer(&cluster, start - 1, last.index);
    let node = cluster.nodes[at].as_mut().unwrap();
    let why = "this node does not have all entries after them any more";
    assert_eq!(take(node, too_old), Answer::Refuses(why));
    assert_eq!(node.raft.store().state(), &state);

    // It may be interrupted, and then begins again. After that, it has no files that others could need.
    for others_have in [start, 0] {
        let [one, two] = [(); 2].map(|()| offer(&cluster, last.index - 3, others_have));
        let node = cluster.nodes[at].as_mut().unwrap();
        let version = node.version();
        assert_eq!(take(node, one), Answer::Takes);
        assert!(matches!(take(node, two), Answer::Refuses(why) if why.contains("already")));
        state.needs_files = true;
        assert_eq!(node.raft.store().state(), &state);
        assert_eq!(node.raft.store().last(), last);
        assert_eq!(node.version(), version + 1);
        assert!(!node.is_up_to_date());
        assert_eq!(node.ability(), Ability::GetsFiles);
        if others_have == start {
            cluster.crash(at);
            cluster.start(at);
            let node = cluster.nodes[at].as_ref().unwrap();
            assert_eq!(node.ability(), Ability::NeedsFiles);
            assert_eq!(node.raft.store().state(), &state);
        }
    }
    // It takes the next entries, but does not make their changes in files that are about to be replaced.
    let leader = cluster.leader().0;
    cluster.write(leader);
    cluster.exchange();
    let node = cluster.nodes[at].as_ref().unwrap();
    let last = cluster.nodes[leader].as_ref().unwrap().raft.store().last();
    assert_eq!((node.raft.store().last(), node.applied), (last, last.index));
    assert_eq!(cluster.files(at), files);
    assert!(cluster.nodes[at].as_mut().unwrap().next_save().is_none());

    // Here, the files are the old ones. They have what they had before, and get the rest. What the node had at its start does not count for
    // them any more.
    let node = cluster.nodes[at].as_mut().unwrap();
    assert!(node.last_change().index >= last.index - 1);
    let index = last.index - 2;
    let last_change = EntryId { index, ..last };
    node.end_copy(Some(last_change)).unwrap();
    assert_eq!(node.last_change(), last_change);
    let now = node.raft.store().state();
    assert_eq!((now.start, now.fits_at), (state.start, last_change));
    assert_eq!((now.saved, node.applied), (last.index - 4, last.index - 4));
}

/// Its log is too old, so it needs all files of the one that leads. But that one does not know yet whether they are good.
#[test]
fn all_files_come_from_a_leader_whose_broker_has_started() {
    for is_damaged in [false, true] {
        let (mut cluster, leader, [next, last]) = cluster_with_saved_files(343);
        cluster.stop(last);
        while !cluster.needs_all_files(last) {
            cluster.write(leader);
            cluster.exchange();
            for at in [leader, next] {
                cluster.save(at);
            }
        }
        if is_damaged {
            cluster.damage(next);
        }
        cluster.let_lead(next);
        cluster.start(last);
        cluster.pass();
        // With damaged files, the first one leads again.
        let from = if is_damaged { leader } else { next };
        for _ in 0..5 {
            cluster.pass();
        }
        assert_eq!(cluster.serving(), Some(from));
        let repaired = usize::from(is_damaged);
        assert_eq!((cluster.repaired, cluster.offered), (repaired, 0));
        assert_eq!(cluster.copied, (1 + repaired as u64, 0));
        assert!((0..3).all(|at| cluster.has_good_files(at)));
    }
}

/// The broker finds damage when Raft has just made an offer, or when the offer is on its way, or when another node is getting the files. That
/// one gets those of the next leader.
#[test]
fn nobody_gets_files_that_have_turned_out_to_be_damaged() {
    for moment in 0..3 {
        let (mut cluster, bad, [good, other]) = cluster_with_saved_files(344);
        cluster.stop(other);
        while !cluster.needs_all_files(other) {
            cluster.write(bad);
            cluster.exchange();
            for at in [bad, good] {
                cluster.save(at);
            }
        }
        cluster.start(other);
        let is_for = |at: usize| move |(message, _): &(Message, _)| place(message.to) == at;
        let has_offer = (0..50).any(|_| {
            cluster.tick(bad);
            while let Some(next) = cluster.network.iter().position(|it| !is_for(bad)(it)) {
                cluster.deliver(next);
            }
            // All answers arrive at the same time.
            let answers = std::mem::take(&mut cluster.network);
            let node = cluster.nodes[bad].as_mut().unwrap();
            for (message, disk) in answers {
                node.receive(message, disk);
            }
            let is_offer = |message: &Message| message.get_msg_type() == MessageType::MsgSnapshot;
            let has_offer = node.raft.raft.msgs.iter().any(is_offer);
            if !has_offer || moment > 0 {
                cluster.work(bad);
            }
            has_offer
        });
        assert!(has_offer);
        if moment == 2 {
            assert_eq!(wait_for_copy(&mut cluster), other);
            cluster.go_on_copying(0);
        }
        assert!(cluster.damage(bad));
        cluster.find_damage(bad);
        // Raft waits for the end of an offer, but only if it has gone out.
        let raft = &cluster.nodes[bad].as_ref().unwrap().raft.raft;
        let state = raft.prs().get(other as u64 + 1).unwrap().state;
        assert_eq!(state == ProgressState::Snapshot, moment > 0);
        (0..5 * HEARTBEAT_TICKS).for_each(|_| cluster.pass());
        assert_eq!(cluster.serving(), Some(good));
        let ended = usize::from(moment > 0);
        assert_eq!(
            (cluster.outdated, cluster.copied),
            (ended, (2, ended as u64))
        );
        assert!((0..3).all(|at| cluster.has_good_files(at)));
        assert_eq!((cluster.offered, cluster.given_up), (0, 0));
    }
}

/// Whatever has happened before: once just enough nodes are there and can reach each other, a broker starts soon. It cannot do that alone,
/// and the others may need all files first.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_broker_starts_as_soon_as_enough_nodes_are_there() {
    let mut most = [0; 2];
    let (mut given_up, mut more) = (0, 0);
    for seed in seeds(0..60) {
        let size = if seed % 3 == 0 { 5 } else { 3 };
        let mut cluster = Cluster::new(size, 500 + seed);
        cluster.has_fixed_members = true;
        cluster.has_damage = seed % 2 == 0;
        for _ in 0..10 {
            for _ in 0..cluster.below(2000) {
                cluster.step();
            }
            let mut here: Vec<usize> = (0..size).collect();
            while here.len() > size / 2 + 1 {
                let gone = cluster.below(here.len());
                here.swap_remove(gone);
            }
            for at in 0..size {
                let is_here = here.contains(&at);
                if !is_here || cluster.is_stopping[at] {
                    cluster.crash(at);
                }
                if is_here && cluster.nodes[at].is_none() {
                    cluster.start(at);
                }
            }
            // Seldom, none of them has files, because too many nodes were getting some at the same time.
            for at in 0..size {
                if !here.contains(&at) && !cluster.have_everything(&here) {
                    cluster.start(at);
                    here.push(at);
                    more += 1;
                }
            }
            assert!(cluster.have_everything(&here), "seed {seed}");
            cluster.mend();
            let most = &mut most[usize::from(cluster.has_damage)];
            *most = cluster.count_ticks().max(*most);
        }
        cluster.settle();
        given_up += cluster.given_up;
    }
    println!("it took at most {most:?} ticks, {given_up} had to give something up, and {more} more nodes were needed");
    assert!(most[0] < 150 && most[1] < 400, "{most:?}");
    assert!(given_up > 10, "{given_up}");
}

/// If the power fails while a node stores the first entry that it ever gets, this entry can be there without its term, which comes after it.
/// Raft ends the program if a node has entries and no term, as soon as another one without entries asks for a vote.
#[test]
fn a_node_that_has_lost_its_first_term_can_refuse_a_vote() {
    let (disk, _) = FaultFs::new(InMemoryFs::new());
    let list = first_members(3);
    let open = || Node::open(2, &disk, ManualClock::new(), &list, |_, _| {}).unwrap();
    drop(open());
    let mut log = open_log(&disk.subdir(RAFT_DIR).unwrap(), &ManualClock::new()).unwrap();
    let entry = Entry {
        index: 1,
        term: 1,
        ..Entry::default()
    };
    log.append(vec![entry]).unwrap();
    log.sync().unwrap();
    drop(log);

    let mut node = open();
    let mut request = Message {
        from: 3,
        to: 2,
        term: 1,
        ..Message::default()
    };
    request.set_msg_type(MessageType::MsgRequestPreVote);
    node.receive(request, disk_id(3));
    let mut answers = Vec::new();
    while node.work(&mut |message| answers.push(message)).unwrap() {}
    let [answer] = &answers[..] else {
        panic!("{answers:?}");
    };
    let kind = answer.get_msg_type();
    assert_eq!(kind, MessageType::MsgRequestPreVoteResponse);
    assert_eq!((answer.to, answer.reject, answer.term), (3, true, 1));
}

/// Whichever nodes have damaged files, and whichever one is gone: the one with good files gets the lead soon, if there is one.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn damaged_files_are_only_used_if_there_are_no_other_ones() {
    let (mut used, mut not_used) = (0, 0);
    for seed in seeds(0..200) {
        let size = if seed % 2 == 0 { 5 } else { 3 };
        let mut cluster = Cluster::new(size, 400 + seed);
        cluster.settle();
        for _ in 0..20 {
            let leader = cluster.leader().0;
            cluster.write(leader);
            cluster.exchange();
        }
        cluster.settle();
        let everything = cluster.confirmed.clone();
        let damaged: Vec<bool> = (0..size).map(|_| cluster.below(3) > 0).collect();
        // Not so many are gone that nobody could lead.
        let gone = cluster.below(size / 2 + 1);
        let is_gone = |at: usize| at < gone;
        for (at, is_damaged) in damaged.iter().enumerate() {
            cluster.save_all(at);
            cluster.stop(at);
            if *is_damaged {
                cluster.damage(at);
            }
        }
        (gone..size).for_each(|at| cluster.start(at));
        let ticks = cluster.count_ticks();
        let leader = cluster.leader().0;
        let has_good_ones = (0..size).any(|at| !is_gone(at) && !damaged[at]);
        assert_ne!(has_good_ones, damaged[leader], "seed {seed}");
        // An election, and whatever it takes to find out that all others are damaged, or do not answer. Seldom, two nodes begin with an
        // election in the same moment, so there is another one.
        let most = if has_good_ones || gone == 0 { 110 } else { 230 };
        assert!(ticks < most, "seed {seed}: {ticks}");
        if has_good_ones {
            assert_eq!((cluster.given_up, &cluster.confirmed), (0, &everything));
            not_used += 1;
        } else {
            assert_eq!(cluster.given_up, 1);
            used += 1;
        }
    }
    assert!(used > 30 && not_used > 100, "{used} {not_used}");
}

/// It may have good files, but its broker does not start for another reason.
#[test]
fn a_node_is_not_asked_to_lead_again_and_again() {
    let (mut cluster, first, [bad, gone]) = cluster_with_saved_files(330);
    cluster.damage(bad);
    cluster.let_lead(bad);
    cluster.crash(gone);
    cluster.cannot_start[first] = true;
    let count = cluster.leaders.len();
    let ticks = cluster.count_ticks();
    assert_eq!((cluster.leader().0, cluster.given_up), (bad, 1));
    let leaders: Vec<usize> = cluster.leaders.values().skip(count).copied().collect();
    let asked = leaders.iter().filter(|at| **at == first).count();
    assert_eq!(asked, 3, "{leaders:?}");
    // Each time, it says for a while that it cannot lead, and it could be able to do it after that.
    assert!((2 * YIELD_TICKS..500).contains(&ticks), "{ticks}");
}

/// A node hears something from another one that still has its first disk.
fn hear(node: &mut TestNode, message: Message) {
    let disk = disk_id(message.from);
    node.receive(message, disk);
}

/// A node gets an offer from another one that still has its first disk.
fn take(node: &mut TestNode, message: Message) -> Answer {
    let disk = disk_id(message.from);
    node.take_offer(message, disk).unwrap()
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
    let members = cluster.nodes[to].as_ref().unwrap().members();
    metadata.set_conf_state(conf_state(members));
    message.mut_snapshot().data = members.to_bytes().into();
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
        assert_eq!(take(node, message), Answer::Refuses(why), "{term} {last:?}");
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
        assert_eq!(take(node, message), Answer::HasThem);
        cluster.work(at);
        let (answer, _) = cluster.network.pop().unwrap();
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
    assert_eq!(take(node, message), Answer::HasThem);
    assert_eq!(node.raft.raft.raft_log.committed, last.0 + 1);
    assert_eq!(node.version(), 0);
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
    assert_eq!(take(node, one), Answer::Takes);
    assert!(matches!(take(node, two), Answer::Refuses(why) if why.contains("already")));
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
    let heartbeat = Message {
        commit: 5,
        index: last.0 + 1,
        ..message(MessageType::MsgHeartbeat)
    };
    hear(node, heartbeat);
    let entry = Entry {
        index: 1,
        term: 1,
        ..Entry::default()
    };
    let entries = Message {
        entries: vec![entry].into(),
        commit: 1,
        ..message(MessageType::MsgAppend)
    };
    hear(node, entries);
    hear(node, message(MessageType::MsgTimeoutNow));
    cluster.network.clear();
    cluster.work(at);
    let sent = cluster.network.drain(..);
    let kinds: Vec<_> = sent.map(|(message, _)| message.get_msg_type()).collect();
    assert_eq!(kinds, [MessageType::MsgHeartbeatResponse]);
    for _ in 0..3 * ELECTION_TICKS {
        cluster.tick(at);
    }
    assert!(cluster.network.is_empty());
    is_empty(cluster.nodes[at].as_ref().unwrap());
    let request = Message {
        term: term + 2,
        log_term: term + 1,
        index: last.0 + 1,
        ..message(MessageType::MsgRequestVote)
    };
    hear(cluster.nodes[at].as_mut().unwrap(), request);
    cluster.work(at);
    let (vote, _) = cluster.network.pop().unwrap();
    assert_eq!(vote.get_msg_type(), MessageType::MsgRequestVoteResponse);
    assert!(!vote.reject);

    // Then it goes on after them, also after a crash, and keeps its promises.
    let node = cluster.nodes[at].as_mut().unwrap();
    let heartbeat = Message {
        term: term + 2,
        index: last.0,
        ..message(MessageType::MsgHeartbeat)
    };
    hear(node, heartbeat);
    let (index, term) = last;
    let last_change = EntryId { term, index };
    node.end_copy(Some(last_change)).unwrap();
    // A copy can take long. What the leader has said before does not tell how much was missed in the meantime.
    assert!(!node.is_up_to_date());
    for _ in 0..2 {
        let node = cluster.nodes[at].as_ref().unwrap();
        let state = node.raft.store().state();
        assert_eq!(state.start, last_change);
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

/// The files of the other one have changed while they were copied. So it is not enough to have everything that all had agreed on when it
/// has said that.
#[test]
fn a_node_hears_after_a_copy_how_far_it_has_to_get() {
    // Once all nodes have agreed on the last change that can be in the files, and once on something else from a later term.
    for (last, has_later) in [(1001, 0), (1005, 1)] {
        let (mut cluster, at) = cluster_with_entries(23);
        let term = cluster.nodes[at].as_ref().unwrap().raft.raft.term;
        let offer = offer(&cluster, at, term + 1, (1000, term));
        let leader = offer.from;
        let node = cluster.nodes[at].as_mut().unwrap();
        assert_eq!(take(node, offer), Answer::Takes);
        let last_change = EntryId { index: last, term };
        node.end_copy(Some(last_change)).unwrap();
        let message = |msg_type, commit, index| Message {
            msg_type,
            from: leader,
            to: at as u64 + 1,
            term: term + 1,
            commit,
            index,
            log_term: term,
            ..Message::default()
        };
        // The leader is not sure yet what was agreed on, or says something that is older than the last changes in the files.
        for index in [0, 1000] {
            assert!(!node.is_up_to_date());
            hear(node, message(MessageType::MsgHeartbeat, 1000, index));
        }
        assert!(!node.is_up_to_date());
        assert_eq!(node.last_change(), last_change);
        let mut entries = message(MessageType::MsgAppend, 1001, 1000);
        entries.entries = vec![Entry {
            term: term + has_later,
            index: 1001,
            ..Entry::default()
        }]
        .into();
        hear(node, entries);
        cluster.work(at);
        let node = cluster.nodes[at].as_ref().unwrap();
        assert!(node.is_up_to_date(), "{last}");
        let (index, term) = (1001, term + has_later);
        assert_eq!(node.last_change(), EntryId { term, index });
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

/// A cluster of three in which one node has lost its disk, the place of the leader, and that of the new node. The others have not agreed
/// on anything yet.
fn cluster_with_new_disk(seed: u64) -> (Cluster, usize, usize) {
    let (mut cluster, at) = cluster_with_entries(seed);
    cluster.lose_disk(at);
    let leader = cluster.leader().0;
    (cluster, leader, at)
}

/// Lets time pass for the leader until it takes the new node in, and tells the other one.
fn take_in(cluster: &mut Cluster, leader: usize, at: usize) {
    let (id, data) = (at as u64 + 1, cluster.disk_ids[at]);
    for _ in 0..SILENT_TICKS {
        cluster.tick(leader);
    }
    let node = cluster.nodes[leader].as_mut().unwrap();
    node.take_in(id, data, |_| Some(true)).unwrap();
    cluster.work(leader);
    cluster.exchange();
}

/// These are the files of a broker that was alone before, for example. The others get them.
#[test]
fn a_cluster_can_begin_with_the_files_of_one_node() {
    for size in [1, 3] {
        let at = size - 1;
        let mut cluster = Cluster::begin(size, size, 19, Some(at));
        let journal = |cluster: &Cluster, at: usize| numbers(&cluster.files(at)["journal"]);
        assert_eq!(cluster.nodes[at].as_ref().unwrap().applied, 1);
        // It has its files also if it is interrupted before it leads.
        cluster.crash(at);
        cluster.settle();
        assert_eq!(cluster.leaders.values().next(), Some(&at));
        for other in 0..size {
            assert_eq!(journal(&cluster, other), [1, 2, 3, 4, 5]);
        }
        // All of them count now, so the first one is not needed any more.
        if size > 1 {
            cluster.lose_disk(at);
        }
        cluster.settle();
        let leader = cluster.leader().0;
        // The broker only waits for the second one.
        cluster.write(leader);
        cluster.write(leader);
        cluster.settle();
        assert_eq!(journal(&cluster, at), [1, 2, 3, 4, 5, 6, 7]);
    }
}

/// It has its files, but has forgotten what it has promised to the others.
#[test]
fn a_node_without_its_log_does_not_start() {
    let (mut cluster, at) = cluster_with_entries(20);
    cluster.stop(at);
    let raft = cluster.disks[at].0.subdir(RAFT_DIR).unwrap();
    for name in raft.list().unwrap() {
        raft.remove(&name).unwrap();
    }
    let mut lists = [(); 3].map(|()| first_members(3));
    // If only this one counts, it could be the first start of a cluster. But then nobody has agreed on anything yet.
    for (id, member) in &mut lists[1].nodes {
        member.counts = place(*id) == at;
    }
    lists[1].since = 7;
    // The files of the cluster are those of another node.
    for (id, member) in &mut lists[2].nodes {
        member.counts = place(*id) != at;
    }
    for list in lists {
        let (disk, clock) = (&cluster.disks[at].0, ManualClock::new());
        let Err(error) = Node::open(at as u64 + 1, disk, clock, &list, |_, _| {}) else {
            panic!("it starts with {list:?}");
        };
        assert!(matches!(error, NodeError::LogIsGone), "{error}");
    }
}

/// Its data directory is empty. The others agree that this is another node, and it gets everything.
#[test]
fn a_new_node_takes_the_place_of_one_that_has_lost_its_files() {
    let (mut cluster, leader, at) = cluster_with_new_disk(13);
    let (id, data) = (at as u64 + 1, cluster.disk_ids[at]);
    let third = 3 - leader - at;
    let end = |cluster: &Cluster| {
        let node = cluster.nodes[leader].as_ref().unwrap();
        node.raft.raft.raft_log.last_index()
    };
    let before = end(&cluster);
    // The one with these files was there a moment ago.
    let node = cluster.nodes[leader].as_mut().unwrap();
    assert!(node.take_in(id, data, |_| Some(true)).is_err());
    for _ in 0..SILENT_TICKS {
        cluster.tick(leader);
    }
    // Only the leader can do something, and only for another node with other files.
    cluster.nodes[third]
        .as_mut()
        .unwrap()
        .take_in(id, data, |_| Some(true))
        .unwrap();
    let node = cluster.nodes[leader].as_mut().unwrap();
    node.take_in(id, disk_id(id), |_| Some(true)).unwrap();
    let own_id = leader as u64 + 1;
    node.take_in(own_id, data, |_| Some(true)).unwrap();
    assert_eq!(node.members(), &first_members(3));
    cluster.exchange();
    assert_eq!(end(&cluster), before);

    take_in(&mut cluster, leader, at);
    cluster.tick(leader);
    cluster.exchange();
    for other in [leader, third] {
        let list = cluster.nodes[other].as_ref().unwrap().members();
        assert_eq!(list.since, before + 1);
        let expected = Member {
            data,
            counts: false,
        };
        assert_eq!(list.nodes[&id], expected);
        assert_eq!(list.cluster, disk_id(1));
    }
    // It asks again, because it has not heard of that yet.
    take_in(&mut cluster, leader, at);
    assert_eq!(end(&cluster), before + 1);

    // The other two do not wait for it.
    let count = cluster.confirmed.len();
    cluster.write(leader);
    cluster.write(leader);
    cluster.exchange();
    assert!(cluster.confirmed.len() > count);
    cluster.join(at, third);
    assert!(!cluster.nodes[at].as_ref().unwrap().is_up_to_date());
    // Nobody should rely on it before it counts, although it has everything a moment earlier.
    let mut waits = 0;
    for _ in 0..100 {
        let node = cluster.nodes[at].as_ref().unwrap();
        let counts = node.members().nodes[&id].counts;
        assert!(counts || !node.is_up_to_date());
        let has_all = node.goal.is_some_and(|goal| node.applied >= goal);
        waits += usize::from(has_all && !counts);
        cluster.tick(leader);
        cluster.exchange();
    }
    assert!(waits > 0);
    cluster.settle();
    assert!(cluster.nodes[at].as_ref().unwrap().is_up_to_date());
    assert_eq!(cluster.files(at), cluster.files(leader));

    // It counts now, so the next one can lose its disk.
    let leader = cluster.leader().0;
    cluster.lose_disk(leader);
    cluster.settle();
    assert!(cluster.disk_count == 102 && cluster.leader().0 != leader);
    assert_eq!(cluster.files(at), cluster.files(leader));
}

/// It gets everything first, and only counts after that.
#[test]
fn a_cluster_can_get_one_more_node() {
    for size in [1, 3] {
        let mut cluster = Cluster::begin(size, size + 1, 24, None);
        let leader = cluster.wait_for_broker();
        for _ in 0..30 {
            cluster.write(leader);
            cluster.exchange();
        }
        let (id, data) = (size as u64 + 1, cluster.disk_ids[size]);
        // Any of the others may lead later, and has to know where the new one is.
        let leader_id = leader as u64 + 1;
        let node = cluster.nodes[leader].as_mut().unwrap();
        for unknown in (1..id).filter(|other| *other != leader_id) {
            for (answer, text) in [
                (
                    Some(false),
                    format!("the settings of node {unknown} do not say where it is"),
                ),
                (None, format!("node {unknown} has to know where it is, too")),
            ] {
                let knows_it = |other| if other == unknown { answer } else { Some(true) };
                let problem = node.take_in(id, data, knows_it).unwrap_err();
                assert!(problem.contains(&text), "{problem}");
                assert!(!node.raft.raft.has_pending_conf());
            }
        }
        // The leader does not have to ask itself, or the new one.
        let knows_it = |other: u64| Some(other < id && other != leader_id);
        node.take_in(id, data, knows_it).unwrap();
        cluster.work(leader);
        cluster.exchange();
        let list = cluster.nodes[leader].as_ref().unwrap().members();
        let expected = Member {
            data,
            counts: false,
        };
        assert_eq!((list.nodes.len(), list.nodes[&id]), (size + 1, expected));

        // Nobody waits for it.
        let count = cluster.confirmed.len();
        cluster.write(leader);
        cluster.write(leader);
        cluster.exchange();
        assert!(cluster.confirmed.len() > count);
        cluster.settle();
        for at in 0..=size {
            let node = cluster.nodes[at].as_ref().unwrap();
            assert!(node.members().nodes[&id].counts && node.is_up_to_date());
            assert_eq!(cluster.files(at), cluster.files(leader));
        }

        // It can lead.
        let (leader, node) = cluster.leader();
        node.raft.transfer_leader(id);
        cluster.work(leader);
        cluster.exchange();
        assert!(cluster.brokers[size].is_some());
        // Two nodes need each other.
        cluster.crash(0);
        let count = cluster.confirmed.len();
        cluster.write(size);
        cluster.write(size);
        cluster.exchange();
        assert_eq!(cluster.confirmed.len() > count, size > 1);
        cluster.settle();
        assert_eq!(cluster.files(0), cluster.files(size));
    }
}

#[test]
fn a_cluster_has_a_limited_number_of_nodes() {
    // Only the first one counts, so it leads without the others.
    let mut list = first_members(MOST_NODES);
    for (id, member) in &mut list.nodes {
        member.counts = *id == 1;
    }
    let (disk, _) = FaultFs::new(InMemoryFs::new());
    let mut node = Node::open(1, &disk, ManualClock::new(), &list, |_, _| {}).unwrap();
    for _ in 0..1000 {
        node.tick().unwrap();
        node.work(&mut |_| {}).unwrap();
    }
    lead(&node);
    let problem = node.take_in(40, disk_id(40), |_| Some(true)).unwrap_err();
    assert!(problem.contains("up to 31 nodes"), "{problem}");
    assert!(!node.raft.raft.has_pending_conf());
    // Another one can still have the place of a member.
    node.take_in(31, disk_id(40), |_| Some(true)).unwrap();
    assert!(node.raft.raft.has_pending_conf());
}

/// Removes a node, and returns what the leader has said until that was done.
fn remove(cluster: &mut Cluster, at: usize) -> Vec<String> {
    let mut said = Vec::new();
    for _ in 0..1000 {
        let (leader, node) = cluster.leader();
        match node.remove(at as u64 + 1).unwrap() {
            Removal::Done => {
                cluster.is_removed[at] = true;
                return said;
            }
            Removal::Waits(reason) if said.last() == Some(&reason) => {}
            Removal::Waits(reason) => said.push(reason),
        }
        cluster.work(leader);
        if cluster.network.is_empty() {
            (0..cluster.disks.len()).for_each(|at| cluster.tick(at));
        } else {
            cluster.deliver(0);
        }
    }
    panic!("it is not removed: {said:?}");
}

/// The others go on without it, also if the one that has asked them for that fails in the next moment.
#[test]
fn a_cluster_can_lose_a_node_for_good() {
    for size in [2, 3, 4] {
        let mut cluster = Cluster::new(size, 25);
        cluster.settle();
        let leader = cluster.leader().0;
        let [id, leader_id] = [(leader + 1) % size, leader].map(|at| at as u64 + 1);
        for (at, node) in cluster.nodes.iter_mut().flatten().enumerate() {
            let (id, text) = if at == leader {
                (leader_id, "Start it again, so that another one does that")
            } else {
                (id, "does not serve the clients any more")
            };
            let problem = node.remove(id).unwrap_err();
            assert!(problem.contains(text), "{problem}");
        }
        let at = place(id);
        let said = remove(&mut cluster, at).join("; ");
        let has_new_list = |other: usize| {
            let list = cluster.lists[other].as_ref().unwrap();
            !list.nodes.contains_key(&id)
        };
        assert!(has_new_list(leader));
        let rest: Vec<usize> = (0..size).filter(|other| *other != at).collect();
        let count = rest.iter().filter(|other| has_new_list(**other)).count();
        assert!(count * 2 > rest.len(), "{size}: {said}");
        assert_eq!(said.contains("do not know it yet"), size > 2, "{said}");

        // It may not know it yet, but nobody listens to it.
        cluster.network.clear();
        for other in 0..size {
            cluster.broken.extend([(at, other), (other, at)]);
        }
        (0..4 * ELECTION_TICKS).for_each(|_| cluster.tick(at));
        let node = cluster.nodes[at].as_ref().unwrap();
        assert!(!node.is_up_to_date() && matches!(node.role(), Role::Follows(None)));
        cluster.lose_disk(at);
        cluster.crash(leader);
        if size < 4 {
            // One of two is not enough.
            cluster.start(leader);
        }
        let next = cluster.wait_for_broker();
        assert_eq!(next == leader, size == 2);
        let count = cluster.confirmed.len();
        cluster.write(next);
        cluster.write(next);
        cluster.exchange();
        assert!(cluster.confirmed.len() > count);
        // It can come back as a new one.
        cluster.settle();
        assert_eq!(cluster.files(at), cluster.files(next));
    }
}

/// Somebody may throw away the disk of the removed node then. If another one loses its power in that moment, it must not come back with the
/// list from before, because it could need the removed one then.
#[test]
fn a_node_only_says_that_it_knows_a_list_that_is_safe() {
    let mut count = 0;
    for changes in 0..60 {
        let mut cluster = Cluster::new(3, 28);
        cluster.settle();
        let leader = cluster.leader().0;
        let [at, third] = [1, 2].map(|more| (leader + more) % 3);
        let id = at as u64 + 1;
        let remove = |cluster: &mut Cluster| {
            let node = cluster.nodes[leader].as_mut().unwrap();
            let result = node.remove(id);
            let is_proposed = node.raft.raft.has_pending_conf();
            cluster.work(leader);
            (result == Ok(Removal::Done), is_proposed)
        };
        // The others have nearly everything.
        for _ in 0..3 * NEARLY_TICKS {
            cluster.tick(leader);
            cluster.exchange();
        }
        // The third node has a lot to do before it comes to the removal.
        (0..6).for_each(|_| cluster.write(leader));
        while !cluster.proposals.lock().unwrap().is_empty() {
            cluster.take_proposal();
        }
        assert_eq!(remove(&mut cluster), (false, true));
        // It has all that before the others have agreed on anything.
        let messages = std::mem::take(&mut cluster.network).into_iter();
        let is_for_third = |(message, _): &(Message, DataId)| place(message.to) == third;
        let (first, mut rest): (Vec<_>, Vec<_>) = messages.partition(is_for_third);
        for message in first {
            cluster.network.insert(0, message);
            cluster.deliver(0);
        }
        cluster.network.append(&mut rest);
        let control = cluster.disks[third].1.clone();
        control.stop_after(control.change_count() + changes);
        cluster.is_stopping[third] = true;
        for _ in 0..3 * NEARLY_TICKS {
            // Only a heartbeat tells the third node that all have agreed on it.
            let is_heard = |(message, _): &(Message, DataId)| {
                place(message.to) != third
                    || message.get_msg_type() != MessageType::MsgAppend
                    || !message.entries.is_empty()
            };
            while !cluster.network.is_empty() {
                cluster.network.retain(is_heard);
                if !cluster.network.is_empty() {
                    cluster.deliver(0);
                }
            }
            if remove(&mut cluster).0 {
                count += 1;
                cluster.crash(third);
                cluster.disks[third].0.inner().simulate_power_loss();
                for other in [leader, at] {
                    cluster.broken.extend([(third, other), (other, third)]);
                }
                cluster.start(third);
                let node = cluster.nodes[third].as_ref().unwrap();
                assert!(!node.members().nodes.contains_key(&id), "{changes}");
                break;
            }
            for at in [leader, at, third] {
                cluster.tick(at);
            }
        }
    }
    // Sometimes the disk has stopped too early for that.
    assert!((20..60).contains(&count), "{count}");
}

/// Without it, the others could not confirm anything until enough of them have everything.
#[test]
fn no_node_is_removed_while_the_others_need_it() {
    let (mut cluster, away) = cluster_with_entries(26);
    let leader = cluster.leader().0;
    let third = 3 - leader - away;
    let is_refused = |cluster: &mut Cluster| {
        for tick in 0..3 * NEARLY_TICKS {
            cluster.tick(leader);
            cluster.exchange();
            let node = cluster.leader().1;
            if tick > NEARLY_TICKS {
                let result = node.remove(third as u64 + 1);
                let text = format!("without node {}, most of the others", third + 1);
                let missing = format!("not yet: {}", away + 1);
                let waits = matches!(&result, Ok(Removal::Waits(reason)) if reason.starts_with(&text) && reason.ends_with(&missing));
                assert!(waits, "{result:?}");
            }
            assert!(!node.raft.raft.has_pending_conf());
        }
    };
    // It is not there, and there is nothing that it lacks.
    cluster.crash(away);
    is_refused(&mut cluster);
    // It is there, but gets all files.
    for _ in 0..60 {
        cluster.write(leader);
        cluster.exchange();
        cluster.save(leader);
    }
    cluster.start(away);
    for step in 0.. {
        assert!(step < 10_000);
        if !cluster.copies.is_empty() {
            break;
        } else if cluster.network.is_empty() {
            cluster.tick(leader);
        } else {
            cluster.deliver(0);
        }
    }
    is_refused(&mut cluster);
    while !cluster.copies.is_empty() {
        cluster.go_on_copying(0);
    }
    remove(&mut cluster, third);
    let count = cluster.confirmed.len();
    cluster.write(leader);
    cluster.write(leader);
    cluster.exchange();
    assert!(cluster.confirmed.len() > count);
    cluster.settle();
}

/// It is there and has good files, but it would need all files of another one before it could lead. So nobody waits for it.
#[test]
fn a_node_that_is_too_far_behind_is_no_help() {
    let (mut cluster, first, [second, away]) = cluster_with_saved_files(321);
    cluster.stop(away);
    while !cluster.needs_all_files(away) {
        cluster.write(first);
        cluster.exchange();
        for at in [first, second] {
            cluster.save(at);
        }
    }
    cluster.damage(first);
    cluster.damage(second);
    cluster.start(away);
    cluster.let_lead(second);
    let ticks = cluster.count_ticks();
    assert!(ticks < 10, "{ticks}");
    assert_eq!((cluster.given_up, cluster.damaged.1), (1, 2));
    cluster.settle();
}

/// Three of five nodes are there. One lacks its files, another one was away for so long that it needs all files before it can take any
/// entry, or has not even its log any more, and those of the third one are damaged. The nodes cannot agree on anything until the second one
/// has files, and only the third one can give it some.
#[test]
fn a_node_without_files_lets_one_with_damaged_files_lead() {
    for has_log in [false, true] {
        let mut cluster = Cluster::new(5, 31);
        cluster.settle();
        let good = cluster.leader().0;
        let [first, second, third, other] = [1, 2, 3, 4].map(|more| (good + more) % 5);
        cluster.stop(second);
        while !cluster.needs_all_files(second) {
            cluster.write(good);
            cluster.exchange();
            for at in [good, first, third, other] {
                cluster.save(at);
            }
        }
        cluster.damage(first);
        cluster.let_lead(first);
        for at in [first, second] {
            if at == second && has_log {
                break;
            } else if at == second {
                cluster.start(at);
            }
            cluster.count_ticks();
            assert_eq!(wait_for_copy(&mut cluster), at);
            cluster.break_copy(0);
            cluster.crash(at);
        }
        for (at, needs_files, has_log) in [(first, true, true), (second, !has_log, has_log)] {
            let found = cluster.look(at, |log| (log.state().needs_files, log.last().index > 0));
            assert_eq!(found, (needs_files, has_log));
        }
        cluster.damage(third);
        for at in [good, third, other] {
            cluster.crash(at);
        }
        // They do not know that anybody leads, so they vote for the first one that asks them.
        for at in [first, second, third] {
            cluster.start(at);
        }
        let leads = |cluster: &Cluster, at: usize| {
            let raft = &cluster.nodes[at].as_ref().unwrap().raft.raft;
            raft.state == StateRole::Leader
        };
        for (at, most) in [(first, 2 * ELECTION_TICKS), (third, ELECTION_TICKS + 1)] {
            for _ in 0..most {
                if !leads(&cluster, at) {
                    cluster.tick(first);
                    cluster.exchange();
                }
            }
            assert!(leads(&cluster, at) && cluster.serving().is_none());
        }
        let ticks = cluster.count_ticks();
        assert!(ticks < 300 && cluster.given_up > 0, "{ticks}");
        cluster.settle();
    }
}

/// It has all entries, but no files, so the others could not go on with it alone.
#[test]
fn no_node_is_removed_while_another_one_has_no_files() {
    let (mut cluster, _, [bad, _]) = cluster_with_saved_files(29);
    cluster.damage(bad);
    cluster.let_lead(bad);
    cluster.count_ticks();
    let leader = cluster.leader().0;
    let third = 3 - leader - bad;
    assert_eq!(wait_for_copy(&mut cluster), bad);
    for tick in 0..3 * NEARLY_TICKS {
        (0..3).for_each(|at| cluster.tick(at));
        cluster.exchange();
        if tick > NEARLY_TICKS {
            let result = cluster.leader().1.remove(third as u64 + 1);
            let missing = format!("not yet: {}", bad + 1);
            let waits = matches!(&result, Ok(Removal::Waits(reason)) if reason.ends_with(&missing));
            assert!(waits, "{result:?}");
        }
    }
    cluster.pass();
    remove(&mut cluster, third);
    assert!(cluster.has_good_files(bad));
}

/// As long as it could come back with good files, the damaged ones stay. An operator who knows that it does not come back says so.
#[test]
fn a_node_gets_good_files_when_one_that_is_gone_is_removed() {
    let (mut cluster, good, [bad, gone]) = cluster_with_saved_files(354);
    cluster.stop(gone);
    cluster.damage(bad);
    cluster.let_lead(bad);
    (0..200).for_each(|_| cluster.pass());
    assert_eq!((cluster.serving(), cluster.copied), (Some(good), (0, 0)));
    remove(&mut cluster, gone);
    assert_eq!(wait_for_copy(&mut cluster), bad);
    cluster.pass();
    assert_eq!((cluster.copied, cluster.repaired), ((1, 0), 1));
    assert!(cluster.has_good_files(bad));
}

/// The one before it has asked for that, but did not live to see it.
#[test]
fn a_new_leader_can_find_out_that_it_was_removed() {
    let (mut cluster, at) = cluster_with_entries(27);
    let leader = cluster.leader().0;
    let (third, id) = (3 - leader - at, at as u64 + 1);
    for step in 0.. {
        assert!(step < 100);
        cluster.tick(leader);
        cluster.exchange();
        let node = cluster.leader().1;
        node.remove(id).unwrap();
        if node.raft.raft.has_pending_conf() {
            break;
        }
    }
    cluster.work(leader);
    // The others get the entry, but not that all have agreed on it.
    (0..cluster.network.len()).for_each(|_| cluster.deliver(0));
    cluster.network.clear();
    cluster.crash(leader);
    let entries = |cluster: &Cluster, at: usize| {
        let node = cluster.nodes[at].as_ref().unwrap();
        (node.raft.raft.raft_log.last_index(), node.applied)
    };
    for other in [at, third] {
        let (last, applied) = entries(&cluster, other);
        assert_eq!(last, applied + 1);
    }
    (0..ELECTION_TICKS).for_each(|_| cluster.tick(third));
    let last = entries(&cluster, at).0;
    for _ in 0..2 * ELECTION_TICKS {
        cluster.tick(at);
        cluster.exchange();
        assert!(cluster.brokers[at].is_none());
        let node = cluster.nodes[at].as_ref().unwrap();
        let is_member = node.members().nodes.contains_key(&id);
        assert!(is_member || node.raft.raft.state == StateRole::Follower);
    }
    // It has led. Otherwise, there would not be another entry.
    let node = cluster.nodes[at].as_ref().unwrap();
    assert_eq!(node.members().since, last);
    assert_eq!(entries(&cluster, third), (last + 1, last + 1));
    cluster.start(leader);
    cluster.leaves = Some(id);
    cluster.settle();
}

/// It has not heard some of the others for long, because they have only talked to the leader before it.
#[test]
fn a_new_leader_does_not_take_the_others_for_silent() {
    let mut cluster = Cluster::new(3, 17);
    cluster.settle();
    let first = cluster.leader().0;
    let [one, two] = [(first + 1) % 3, (first + 2) % 3];
    cluster.broken.insert((one, two));
    cluster.nodes[first].as_mut().unwrap().hand_over();
    cluster.work(first);
    cluster.exchange();
    let (second, node) = cluster.leader();
    assert_ne!(second, first);
    let other = (one + two - second) as u64 + 1;
    let data = disk_id(100);
    for _ in 1..SILENT_TICKS {
        assert!(node.take_in(other, data, |_| Some(true)).is_err());
        node.tick().unwrap();
    }
    node.tick().unwrap();
    node.take_in(other, data, |_| Some(true)).unwrap();
    assert!(node.raft.raft.has_pending_conf());
}

/// The node before it had promised to keep entries that the new one does not have.
#[test]
fn what_a_node_says_only_counts_for_its_own_files() {
    let (mut cluster, leader, at) = cluster_with_new_disk(14);
    let (id, data) = (at as u64 + 1, cluster.disk_ids[at]);
    let last = cluster.leader().1.raft.raft.raft_log.last_index();
    let answer = Message {
        msg_type: MessageType::MsgAppendResponse,
        from: id,
        to: leader as u64 + 1,
        term: cluster.leader().1.raft.raft.term,
        index: last,
        ..Message::default()
    };
    let matched = |cluster: &mut Cluster| {
        let raft = &cluster.leader().1.raft.raft;
        raft.prs().get(id).unwrap().matched
    };
    assert_eq!(matched(&mut cluster), last);
    // The new one is no member yet.
    let node = cluster.leader().1;
    let heard = node.heard[&id];
    for _ in 0..3 {
        node.tick().unwrap();
    }
    node.receive(answer.clone(), data);
    assert_eq!(node.heard[&id], heard);
    take_in(&mut cluster, leader, at);
    assert_eq!(matched(&mut cluster), 0);
    // This was on its way since the disk was lost.
    cluster.leader().1.receive(answer.clone(), disk_id(id));
    assert_eq!(matched(&mut cluster), 0);
    cluster.leader().1.receive(answer, data);
    assert_eq!(matched(&mut cluster), last);
    // So does a change that was meant for the one before.
    let change = [(id, ConfChangeType::AddNode)];
    cluster.leader().1.propose_members(&change, disk_id(id));
    cluster.work(leader);
    cluster.exchange();
    for other in (0..3).filter(|other| *other != at) {
        let node = cluster.nodes[other].as_ref().unwrap();
        assert!(node.applied > last && !node.members().nodes[&id].counts);
    }
}

/// Otherwise, the others would have to wait until it has the rest.
#[test]
fn a_new_node_counts_when_it_has_nearly_everything() {
    let (mut cluster, leader, at) = cluster_with_new_disk(15);
    let (id, data) = (at as u64 + 1, cluster.disk_ids[at]);
    take_in(&mut cluster, leader, at);
    let last = |cluster: &mut Cluster| cluster.leader().1.raft.raft.raft_log.last_index();
    // It answers that it has all entries up to this one. Nothing is ever sent to it here.
    let has = |cluster: &mut Cluster, index: u64| {
        let answer = Message {
            msg_type: MessageType::MsgAppendResponse,
            from: id,
            to: leader as u64 + 1,
            term: cluster.leader().1.raft.raft.term,
            index,
            ..Message::default()
        };
        cluster.leader().1.receive(answer, data);
        cluster.work(leader);
        cluster.exchange();
    };
    let counts = |cluster: &mut Cluster| {
        cluster.tick(leader);
        cluster.exchange();
        cluster.leader().1.members().nodes[&id].counts
    };
    assert!(!counts(&mut cluster));
    let first = last(&mut cluster);
    cluster.write(leader);
    cluster.exchange();
    has(&mut cluster, first - 1);
    for _ in 0..NEARLY_TICKS {
        assert!(!counts(&mut cluster));
    }
    // There is much more now, as far as anybody knows.
    has(&mut cluster, first);
    assert!(!counts(&mut cluster));
    let second = last(&mut cluster);
    assert!(second > first);
    assert!(!counts(&mut cluster));

    // The one that serves the clients ends. The new one does not count yet, so it cannot go on for it, whatever it has.
    cluster.write(leader);
    cluster.take_proposal();
    cluster.network.clear();
    let all = last(&mut cluster);
    let answer = Message {
        msg_type: MessageType::MsgAppendResponse,
        from: id,
        to: leader as u64 + 1,
        term: cluster.leader().1.raft.raft.term,
        index: all,
        ..Message::default()
    };
    let node = cluster.leader().1;
    node.receive(answer, data);
    node.hand_over();
    let third = (3 - leader - at) as u64 + 1;
    assert_eq!(node.raft.raft.lead_transferee, Some(third));
    node.raft.raft.abort_leader_transfer();

    assert!(counts(&mut cluster));
    assert!(cluster.leader().1.is_up_to_date());
}

/// Another node could have become the leader with a list that this one does not know. It does not listen to it before that.
#[test]
fn every_node_takes_a_list_that_is_newer() {
    let mut cluster = Cluster::new(3, 16);
    cluster.settle();
    let leader = cluster.leader().0;
    let at = (leader + 1) % 3;
    let list = |since: u64, data: u64| {
        let mut list = first_members(3);
        list.since = since;
        let (data, counts) = (disk_id(data), since % 2 == 0);
        list.nodes
            .insert(3 - (leader + at) as u64 + 1, Member { data, counts });
        list
    };
    let node = cluster.nodes[at].as_mut().unwrap();
    // It asks for votes, and would count them with the old list.
    node.raft.raft.become_pre_candidate();
    node.take_members(list(1001, 101)).unwrap();
    assert_eq!(node.raft.raft.state, StateRole::Follower);
    let mut other = list(1003, 103);
    other.cluster = disk_id(2);
    for older in [first_members(3), list(1000, 100), list(1001, 109), other] {
        node.take_members(older).unwrap();
        assert_eq!(node.members(), &list(1001, 101));
    }
    // It counts now.
    node.take_members(list(1002, 101)).unwrap();
    assert_eq!(node.members(), &list(1002, 101));
    // The list of another node may lack one, or have a new one.
    let mut fewer = list(1004, 101);
    fewer.nodes.remove(&(3 - (leader + at) as u64 + 1));
    node.take_members(fewer.clone()).unwrap();
    assert_eq!(node.members(), &fewer);
    // It may tell a leader in the next moment that it has this list. So the list has to stay, although it is not in the other file yet.
    cluster.crash(at);
    cluster.disks[at].0.inner().simulate_power_loss();
    cluster.start(at);
    assert_eq!(cluster.nodes[at].as_ref().unwrap().members(), &fewer);

    // A node that leads has to know what it does. It notices soon that there is another one.
    let node = cluster.leader().1;
    node.take_members(list(1001, 101)).unwrap();
    node.work(&mut |_| {}).unwrap();
    assert_eq!(node.members(), &first_members(3));
    node.stop_leading();
    node.work(&mut |_| {}).unwrap();
    assert_eq!(node.members(), &list(1001, 101));

    // At a start, the file with the list can be newer than the log, or older.
    for from_file in [list(1006, 101), first_members(3)] {
        cluster.stop(at);
        cluster.lists[at] = Some(from_file);
        cluster.start(at);
        let node = cluster.nodes[at].as_ref().unwrap();
        assert_eq!(node.members(), &list(1006, 101));
    }
}

/// A cluster began with the files of one node. Another one was away since then, and nobody that counted before does now.
#[test]
fn a_node_can_have_missed_everything_about_the_members() {
    let at = 2;
    let mut cluster = Cluster::begin(3, 3, 25, Some(0));
    let node = cluster.nodes[at].as_mut().unwrap();
    let counts = |node: &TestNode| {
        let nodes = node.members().nodes.iter();
        let nodes = nodes.filter(|(_, member)| member.counts);
        nodes.map(|(id, _)| *id).collect::<Vec<_>>()
    };
    assert_eq!(counts(node), [1]);
    let mut list = first_members(3);
    list.since = 1000;
    let (data, is_new) = (disk_id(100), false);
    list.nodes.insert(
        1,
        Member {
            data,
            counts: is_new,
        },
    );
    node.take_members(list.clone()).unwrap();
    assert_eq!((node.members(), counts(node)), (&list, vec![2, 3]));
}

/// They belong to a list of the members. But the node may have heard of a newer one until it has all files.
#[test]
fn the_files_of_another_node_come_with_its_list() {
    for hears_newer in [false, true] {
        let (mut cluster, at) = cluster_with_entries(18);
        let list = |since: u64| {
            let mut list = first_members(3);
            list.since = since;
            let (data, counts) = (disk_id(since), false);
            let third = (at as u64 + 2) % 3 + 1;
            list.nodes.insert(third, Member { data, counts });
            list
        };
        let term = cluster.leader().1.raft.raft.term;
        let mut offer = offer(&cluster, at, term + 1, (1000, term));
        offer.mut_snapshot().data = list(900).to_bytes().into();
        let node = cluster.nodes[at].as_mut().unwrap();
        assert_eq!(take(node, offer), Answer::Takes);
        assert_eq!(node.members(), &first_members(3));
        if hears_newer {
            node.take_members(list(950)).unwrap();
        }
        let last_change = EntryId { index: 1000, term };
        node.end_copy(Some(last_change)).unwrap();
        let since = if hears_newer { 950 } else { 900 };
        assert_eq!(node.members(), &list(since));
    }
}

/// Whoever only has the disk of a node must not take its files for those of a broker before that.
#[test]
fn the_files_of_a_node_do_not_fit_together_until_it_has_caught_up() {
    let (mut cluster, leader, at) = cluster_with_new_disk(21);
    let look = |cluster: &Cluster| {
        let found = find(&cluster.disks[at].0);
        found.map(|found| numbers(&journal(&found.files)))
    };
    take_in(&mut cluster, leader, at);
    cluster.join(at, leader);
    assert!(matches!(look(&cluster), Err(FilesError::Nothing)));
    // The first entries are not there any more, so it has to get all files.
    while !cluster.saves[leader].is_empty() {
        cluster.save(leader);
    }
    assert!(cluster.leader().1.raft.store().state().start.index > 0);
    for step in 0.. {
        assert!(step < 10_000 && look(&cluster).is_err());
        if !cluster.copies.is_empty() {
            break;
        } else if cluster.network.is_empty() {
            cluster.tick(leader);
        } else {
            cluster.deliver(0);
        }
    }
    // The files change while they are copied.
    while !cluster.copies.is_empty() {
        assert!(matches!(look(&cluster), Err(FilesError::Incomplete)));
        cluster.write(leader);
        cluster.exchange();
        cluster.go_on_copying(0);
    }
    assert_eq!(cluster.copied, (1, 0));
    // It does not forget that. As soon as it has the entries for it, they are enough for whoever has the disk.
    cluster.crash(at);
    cluster.start(at);
    let last_change = cluster.leader().1.last_change();
    let has_all = |cluster: &Cluster| {
        let log = cluster.nodes[at].as_ref().unwrap().raft.store();
        assert_eq!(log.state().fits_at, last_change);
        log.last().index >= last_change.index
    };
    let mut waits = 0;
    while !has_all(&cluster) {
        assert!(matches!(look(&cluster), Err(FilesError::Incomplete)));
        assert!(!cluster.nodes[at].as_ref().unwrap().is_up_to_date());
        waits += 1;
        assert!(waits < 10_000);
        if cluster.network.is_empty() {
            cluster.tick(leader);
        } else {
            cluster.deliver(0);
        }
    }
    assert!(waits > 0);
    let all: Vec<u64> = (1..=cluster.count).collect();
    assert_eq!(look(&cluster).unwrap(), all);
    // After that, its log has what its files lack.
    for _ in 0..5 {
        cluster.write(leader);
        cluster.exchange();
    }
    cluster.crash(at);
    let safe = find(&cluster.disks[at].0).unwrap();
    assert_eq!(numbers(&journal(&safe.files)).len() as u64, cluster.count);
    let leader = cluster.leader().1.raft.store().last();
    assert_eq!(safe.last, Some(leader));
}

/// It has all entries that were agreed on, but the last ones could also be some that were not.
#[test]
fn a_new_leader_only_says_what_was_agreed_on_when_it_is_sure() {
    let (mut cluster, _) = cluster_with_entries(22);
    let (old, node) = cluster.leader();
    let agreed = node.applied;
    node.hand_over();
    cluster.work(old);
    let leads = |cluster: &Cluster, at: usize| {
        let node = cluster.nodes[at].as_ref().unwrap();
        node.raft.raft.state == StateRole::Leader
    };
    let new = loop {
        cluster.deliver(0);
        if let Some(new) = (0..3).find(|at| *at != old && leads(&cluster, *at)) {
            break new;
        }
    };
    for is_sure in [false, true] {
        cluster.network.clear();
        for _ in 0..HEARTBEAT_TICKS {
            cluster.tick(new);
        }
        let heartbeats = cluster.network.iter().map(|(message, _)| message);
        let heartbeats = heartbeats.filter(|it| it.get_msg_type() == MessageType::MsgHeartbeat);
        let said: Vec<_> = heartbeats.map(|it| it.index).collect();
        assert_eq!(said.len(), 2);
        let node = cluster.nodes[new].as_ref().unwrap();
        // The entry after the old ones is its own first one.
        assert_eq!(node.applied > agreed, is_sure);
        let expected = if is_sure { node.applied } else { 0 };
        assert!(said.iter().all(|index| *index == expected), "{said:?}");
        cluster.settle();
    }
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

/// After a crash, the files of a node can have later changes than those that are safe. So it does not say that they are what they should be
/// before it has made these again, not even after a message that was sent before them. The connections never bring one so late.
#[test]
fn a_node_knows_after_a_crash_what_its_files_can_have() {
    let (mut cluster, at) = cluster_with_entries(14);
    cluster.save_all(at);
    let leader = cluster.leader().0;
    let node = cluster.nodes[at].as_mut().unwrap();
    node.save_at_the_end().unwrap();
    let saved = node.applied;
    let old = Message {
        msg_type: MessageType::MsgHeartbeat,
        from: leader as u64 + 1,
        to: at as u64 + 1,
        term: node.raft.raft.term,
        commit: saved,
        index: saved,
        ..Message::default()
    };
    for _ in 0..5 {
        cluster.write(leader);
        cluster.exchange();
    }
    let files = cluster.files(at);
    let last = cluster.nodes[at].as_ref().unwrap().raft.store().last();
    cluster.nodes[at] = None;
    cluster.start(at);
    cluster.network.clear();
    assert_eq!(cluster.files(at), files);
    let node = cluster.nodes[at].as_mut().unwrap();
    assert!(node.applied == saved && saved < last.index);
    hear(node, old);
    cluster.tick(at);
    let node = cluster.nodes[at].as_ref().unwrap();
    assert!(!node.is_up_to_date() && node.figures().files.is_none());
    assert_eq!(node.last_change(), last);
    cluster.settle();
    let node = cluster.nodes[at].as_ref().unwrap();
    assert!(node.is_up_to_date() && node.applied >= last.index);
    assert_eq!(node.figures().files.unwrap().applied, node.applied);
    assert_eq!(node.last_change().index, node.applied);
}

/// After a crash, a leader can need another node before anybody can agree on something again, and that one may need all files first. They
/// can have later changes than those that the leader has made again, so the other one gets to know that.
#[test]
fn a_copy_after_a_crash_says_which_changes_can_be_in_it() {
    let (mut cluster, far) = cluster_with_entries(16);
    let leader = cluster.leader().0;
    cluster.stop(far);
    while !cluster.needs_all_files(far) {
        cluster.write(leader);
        cluster.exchange();
        cluster.save(leader);
    }
    for _ in 0..5 {
        cluster.write(leader);
        cluster.exchange();
    }
    let last = cluster.nodes[leader].as_ref().unwrap().last_applied();
    cluster.stop(3 - leader - far);
    (cluster.nodes[leader], cluster.brokers[leader]) = (None, None);
    cluster.start(leader);
    cluster.start(far);
    assert_eq!(wait_for_copy(&mut cluster), far);
    while !cluster.copies.is_empty() {
        cluster.go_on_copying(0);
    }
    assert_eq!(cluster.copied, (1, 0));
    assert!(cluster.nodes[leader].as_ref().unwrap().applied < last.index);
    // Whoever only has the disk of the other one has to know it, too.
    let log = cluster.nodes[far].as_ref().unwrap().raft.store();
    assert!(log.state().fits_at == last && log.last().index < last.index);
    let found = find(&cluster.disks[far].0);
    assert!(matches!(found, Err(FilesError::Incomplete)));
    cluster.settle();
    assert_eq!(cluster.files(far), cluster.files(leader));
}

/// A leader that has lost the others still makes entries, but nobody agrees on them. After a crash, it does not wait for them in vain.
#[test]
fn a_node_does_not_wait_for_entries_that_were_replaced() {
    let (mut cluster, _) = cluster_with_entries(15);
    let old = cluster.leader().0;
    for other in 0..3 {
        cluster.broken.extend([(old, other), (other, old)]);
    }
    for _ in 0..20 {
        cluster.write(old);
        cluster.exchange();
    }
    let last = cluster.nodes[old].as_ref().unwrap().raft.store().last();
    (cluster.nodes[old], cluster.brokers[old]) = (None, None);
    cluster.start(old);
    let new = cluster.wait_for_broker();
    let node = cluster.nodes[old].as_ref().unwrap();
    assert!(new != old && node.last_change() == last);
    cluster.mend();
    (0..2 * ELECTION_TICKS).for_each(|_| cluster.pass());
    assert_eq!(cluster.leader().0, new);
    let node = cluster.nodes[old].as_ref().unwrap();
    assert!(node.is_up_to_date() && node.applied < last.index);
    assert_eq!(node.last_change().index, node.applied);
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
    let numbers = journal(&cluster.dirs[0]);
    (cluster.nodes[0], cluster.brokers[0]) = (None, None);
    cluster.disks[0].0.inner().simulate_power_loss();
    cluster.start(0);
    assert_eq!(cluster.skipped, saved);
    cluster.settle();
    assert_eq!(journal(&cluster.dirs[0]), numbers);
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
    hear(node, message(MessageType::MsgPropose, Vec::new()));
    hear(node, message(MessageType::MsgHup, Vec::new()));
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
    for seed in seeds(0..20) {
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
    hear(node, take_over);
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
    let heartbeat = Message {
        msg_type: MessageType::MsgHeartbeat,
        from: other,
        to: id,
        term: term + 1,
        ..Message::default()
    };
    hear(node, heartbeat);
    assert!(matches!(node.role(), Role::Follows(Some(leader)) if leader == other));
    assert!(files.list().is_err());

    // The others are silent for too long.
    let mut cluster = Cluster::new(3, 4);
    cluster.settle();
    let (_, node) = cluster.leader();
    let (_, files) = lead(node);
    for _ in 0..2 * ELECTION_TICKS {
        assert!(files.list().is_ok() || matches!(node.role(), Role::Follows(None)));
        node.tick().unwrap();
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
