// SPDX-License-Identifier: MIT OR Apache-2.0
//! Several nodes in this program, which talk to each other over the network of this machine.

use super::super::node::FILES_DIR;
use super::super::restore::{restore, tests::backup};
use super::*;
use crate::replicated::free_addr;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::layout::{check_layout_marker, open_or_upgrade};
use std::io::{Read as _, Write as _};
use std::net::{Shutdown, SocketAddr};

mod repair;

const PATIENCE: Duration = Duration::from_secs(60);

type Disk = FaultFs<InMemoryFs>;

/// The nodes of a cluster, and what they have on their disks.
struct Machines {
    settings: Settings,
    disks: Vec<(Disk, FaultControl)>,
    running: Vec<Option<Cluster<Disk>>>,
    /// Where a node listens if there is a [`Way`] to it.
    behind: BTreeMap<u64, SocketAddr>,
}

/// All connections to a node go through here. If they are cut, it is as if its computer was gone: nothing gets there any more, but nobody
/// hears of that. The next connections work again.
struct Way {
    cuts: Arc<AtomicUsize>,
    is_over: Arc<AtomicBool>,
}

impl Way {
    /// The way from `address` to the node behind it.
    fn new(address: &str, node: SocketAddr) -> Way {
        let way = Way {
            cuts: Arc::default(),
            is_over: Arc::default(),
        };
        let (cuts, is_over) = (Arc::clone(&way.cuts), Arc::clone(&way.is_over));
        let listener = TcpListener::bind(address).unwrap();
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            while !is_over.load(Ordering::SeqCst) {
                let caller = listener.accept();
                let both = caller.and_then(|(caller, _)| {
                    caller.set_nonblocking(false)?;
                    let node = TcpStream::connect(node)?;
                    let forth = (caller.try_clone()?, node.try_clone()?);
                    Ok([forth, (node, caller)])
                });
                let Ok(both) = both else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                let before = cuts.load(Ordering::SeqCst);
                for (from, to) in both {
                    let (cuts, is_over) = (Arc::clone(&cuts), Arc::clone(&is_over));
                    let is_cut = move || cuts.load(Ordering::SeqCst) > before;
                    std::thread::spawn(move || pass_on(from, to, is_cut, &is_over));
                }
            }
        });
        way
    }

    fn cut(&self) {
        self.cuts.fetch_add(1, Ordering::SeqCst);
    }
}

impl Drop for Way {
    fn drop(&mut self) {
        self.is_over.store(true, Ordering::SeqCst);
    }
}

fn pass_on(
    mut from: TcpStream,
    mut to: TcpStream,
    is_cut: impl Fn() -> bool,
    is_over: &AtomicBool,
) {
    let short = Duration::from_millis(20);
    from.set_read_timeout(Some(short)).unwrap();
    crate::server::set_nodelay_best_effort(&to);
    let mut buf = [0; 10_000];
    while !is_over.load(Ordering::SeqCst) {
        let read = from.read(&mut buf);
        if is_cut() {
            // Neither side hears of an end before the test is over.
            std::thread::sleep(short);
            continue;
        }
        match read {
            Ok(len @ 1..) if to.write_all(&buf[..len]).is_ok() => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            _ => {
                let _ = to.shutdown(Shutdown::Both);
                return;
            }
        }
    }
}

/// The nodes to which this one has no connection, and why.
fn problems<F: Filesystem + Clone + 'static>(cluster: &Cluster<F>) -> BTreeMap<u64, String> {
    let others = cluster.status().others.into_iter();
    others
        .filter_map(|(node, problem)| Some((node, problem?)))
        .collect()
}

impl Machines {
    fn new(count: u64) -> Machines {
        let addresses = (1..=count).map(|node| (node, free_addr().to_string()));
        Machines {
            settings: Settings {
                secret: Some(Arc::new(PeerKey::from_secret_bytes(b"secret"))),
                // A leader that has no processor for 20 of them loses the lead, and that can happen on a busy machine.
                tick: Duration::from_millis(25),
                ..Settings::new(0, addresses.collect(), 0)
            },
            disks: (0..count)
                .map(|_| FaultFs::new(InMemoryFs::new()))
                .collect(),
            running: (0..count).map(|_| None).collect(),
            behind: BTreeMap::new(),
        }
    }

    /// Nodes to which there are [`Way`]s.
    fn with_ways(count: u64) -> (Machines, Vec<Way>) {
        let mut machines = Machines::new(count);
        let ways = (1..=count).map(|node| {
            let behind = free_addr();
            machines.behind.insert(node, behind);
            Way::new(&machines.settings.nodes[&node], behind)
        });
        let ways = ways.collect();
        (1..=count).for_each(|node| machines.start(node, |_| {}));
        (machines, ways)
    }

    fn all_started(count: u64) -> Machines {
        let mut machines = Machines::new(count);
        (1..=count).for_each(|node| machines.start(node, |_| {}));
        machines
    }

    fn cluster(&self, node: u64) -> &Cluster<Disk> {
        let running = &self.running[usize::try_from(node - 1).unwrap()];
        running.as_ref().unwrap()
    }

    fn start(&mut self, node: u64, change: impl FnOnce(&mut Settings)) {
        let at = usize::try_from(node - 1).unwrap();
        let mut settings = Settings {
            node,
            client_port: 7000 + u16::try_from(node).unwrap(),
            ..self.settings.clone()
        };
        let listener = match self.behind.get(&node) {
            Some(address) => TcpListener::bind(address),
            None => TcpListener::bind(settings.nodes[&node].as_str()),
        };
        let listener = listener.unwrap();
        change(&mut settings);
        let cluster = Cluster::start(&self.disks[at].0, ManualClock::new(), settings, listener);
        self.running[at] = Some(cluster.unwrap());
    }

    fn stop(&mut self, node: u64) {
        self.running[usize::try_from(node - 1).unwrap()] = None;
    }

    /// Waits until a node leads. Returns its number, the term, and the files for the broker.
    fn wait_for_leader(&self) -> (u64, u64, ReplicatedFs<Disk>) {
        let start = Instant::now();
        loop {
            for (node, cluster) in (1..).zip(&self.running) {
                match cluster
                    .as_ref()
                    .and_then(|it| it.next_event(Duration::from_millis(5)))
                {
                    Some(Event::Role(Role::Leads(term, files))) => {
                        self.cluster(node).broker_has_started(term);
                        return (node, term, files);
                    }
                    Some(Event::Failed(reason)) => panic!("node {node}: {reason}"),
                    _ => {}
                }
            }
            assert!(
                start.elapsed() < PATIENCE,
                "nobody leads: {:?}",
                self.problems()
            );
        }
    }

    fn problems(&self) -> Vec<BTreeMap<u64, String>> {
        let running = self.running.iter().flatten();
        running.map(problems).collect()
    }

    /// Waits until `node` says that it cannot work with `other` because of something with `text`.
    fn wait_for_problem(&self, node: u64, other: u64, text: &str) {
        let start = Instant::now();
        loop {
            let problems = problems(self.cluster(node));
            if problems
                .get(&other)
                .is_some_and(|found| found.contains(text))
            {
                return;
            }
            assert!(start.elapsed() < PATIENCE, "{text}: {problems:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn disk(&self, node: u64) -> &(Disk, FaultControl) {
        &self.disks[usize::try_from(node - 1).unwrap()]
    }

    /// Puts another disk into the machine of a node that is not running. Returns the one before.
    fn change_disk(&mut self, node: u64, disk: (Disk, FaultControl)) -> (Disk, FaultControl) {
        std::mem::replace(&mut self.disks[usize::try_from(node - 1).unwrap()], disk)
    }

    /// The files that all nodes have, on this one.
    fn files(&self, node: u64) -> Disk {
        self.disk(node).0.subdir(FILES_DIR).unwrap()
    }

    /// Waits until this is true.
    fn wait_until(&self, what: &str, mut is_true: impl FnMut() -> bool) {
        let start = Instant::now();
        while !is_true() {
            let problems = self.problems();
            assert!(start.elapsed() < PATIENCE, "{what}: {problems:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A cluster of three in which one node was away for so long that the others do not have everything any more that it lacks. It is
    /// not started again yet. Returns the leader, the files for the broker, and the node that is away.
    fn with_one_away() -> (Machines, u64, ReplicatedFs<Disk>, u64) {
        let mut machines = Machines::all_started(3);
        let (leader, _, files) = machines.wait_for_leader();
        // As a broker does.
        open_or_upgrade(&files).unwrap();
        write(&files, "old", b"old");
        let away = leader % 3 + 1;
        machines.wait_for_file(away, "old", b"old");
        machines.stop(away);
        files.remove("old").unwrap();
        // So the log is much smaller when these changes are gone.
        write(&files, "large", &vec![5; 3 << 20]);
        let mut number = 0;
        machines.wait_until("the nodes keep everything", || {
            number += 1;
            write(&files, &format!("small-{number}"), &[1; 100]);
            let others = (1..=3).filter(|node| *node != away);
            let mut logs = others.map(|node| machines.cluster(node).status().figures.log_bytes);
            logs.all(|bytes| bytes < 1 << 20)
        });
        (machines, leader, files, away)
    }

    /// Waits until a node has the same files as the leader.
    fn wait_for_all_files(&self, node: u64, files: &ReplicatedFs<Disk>) {
        let expected = content(files);
        assert!(expected.len() > 2 && !expected.contains_key("old"));
        let what = format!("node {node} does not have all files");
        self.wait_until(&what, || content(&self.files(node)) == expected);
        self.wait_until("the node does not say it", || {
            self.cluster(node).status().figures.is_up_to_date
        });
        check_layout_marker(&self.files(node)).unwrap();
    }

    /// Why a node did not get all files of the leader.
    fn copy_problem(&self, leader: u64, node: u64) -> Option<String> {
        lock(&self.cluster(leader).shared.lines[&node].copy_problem).clone()
    }

    /// How often the files of a node were removed or replaced since it was started.
    fn version(&self, node: u64) -> u64 {
        self.cluster(node).shared.version.load(Ordering::SeqCst)
    }

    /// Waits until a node has a file with this content.
    fn wait_for_file(&self, node: u64, name: &str, content: &[u8]) {
        self.wait_until(&format!("node {node}: {name}"), || {
            read(&self.files(node), name).as_deref() == Some(content)
        });
    }
}

/// The files in a directory.
fn content<F: Filesystem>(dir: &F) -> BTreeMap<String, Vec<u8>> {
    let names = dir.list().unwrap().into_iter();
    // One of them may just be removed.
    names
        .filter_map(|name| read(dir, &name).map(|content| (name, content)))
        .collect()
}

fn read<F: Filesystem>(dir: &F, name: &str) -> Option<Vec<u8>> {
    let file = dir.open(name).ok()?;
    let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
    // The node may just begin to write it again.
    file.read_exact_at(&mut bytes, 0).ok()?;
    Some(bytes)
}

/// Returns when a majority of the nodes has the file.
fn write<F: Filesystem>(dir: &F, name: &str, content: &[u8]) {
    let file = dir.create_new(name).unwrap();
    file.write_all_at(content, 0).unwrap();
    file.sync_all().unwrap();
}

/// Such as after all nodes were started again one after the other, and each of them has another address since then. The connections to them
/// from before lead nowhere, but their systems have not said so.
#[test]
fn nodes_find_each_other_again_when_all_connections_are_dead() {
    let (machines, ways) = Machines::with_ways(3);
    let (_, _, files) = machines.wait_for_leader();
    write(&files, "one", b"1");
    ways.iter().for_each(Way::cut);
    let (_, _, files) = machines.wait_for_leader();
    write(&files, "two", b"2");
    for node in 1..=3 {
        machines.wait_for_file(node, "one", b"1");
        machines.wait_for_file(node, "two", b"2");
    }
}

/// It has more messages than it can take in at the moment. For the others that is not the same as if it was gone.
#[test]
fn a_node_that_is_busy_keeps_its_connections() {
    let machines = Machines::all_started(3);
    let (leader, _, _) = machines.wait_for_leader();
    let busy = leader % 3 + 1;
    let problem = || problems(machines.cluster(leader)).remove(&busy);
    machines.wait_until("there is no connection", || problem().is_none());
    let room = &machines.cluster(busy).shared.room;
    room.take(RECEIVED_BYTES);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(9) {
        assert_eq!(problem(), None);
        std::thread::sleep(Duration::from_millis(5));
    }
    room.give_back(RECEIVED_BYTES);
}

#[test]
fn another_node_goes_on_when_the_leader_is_gone() {
    let mut machines = Machines::all_started(3);
    let (first, first_term, files) = machines.wait_for_leader();
    // More than fits into one message.
    let large = vec![5; 3 << 20];
    write(&files, "one", &large);
    for node in 1..=3 {
        machines.wait_for_file(node, "one", &large);
    }

    machines.stop(first);
    assert!(files.create_new("late").is_err());
    let (second, term, files) = machines.wait_for_leader();
    assert!(second != first && term > first_term);
    assert_eq!(read(&files, "one").unwrap(), large);
    write(&files, "two", b"two");

    // The first one gets what it has missed. After that, it is enough for a majority again.
    machines.start(first, |_| {});
    machines.wait_for_file(first, "two", b"two");
    let third = 6 - first - second;
    machines.stop(third);
    write(&files, "three", b"three");
    machines.wait_for_file(first, "three", b"three");
    assert!(read(&machines.disks[0].0, "late").is_none());
}

#[test]
fn a_leader_can_give_its_work_to_another_one() {
    let give_up: [fn(&Cluster<Disk>); 2] = [Cluster::stop_leading, |it| it.hand_over(PATIENCE)];
    for give_up in give_up {
        let machines = Machines::all_started(3);
        let (first, first_term, files) = machines.wait_for_leader();
        give_up(machines.cluster(first));
        let (second, term, new_files) = machines.wait_for_leader();
        assert!(second != first && term > first_term);
        assert!(files.list().is_err());
        write(&new_files, "one", b"one");
    }
}

/// Clients can come to any node, and each tells them where they have to go.
#[test]
fn every_node_knows_where_clients_find_the_leader() {
    let from_settings = |node| format!("node{node}.example:1");
    let from_node = |node| format!("127.0.0.1:{}", 7000 + node);
    for is_set in [false, true] {
        let mut machines = Machines::new(3);
        if is_set {
            let addresses = (1..=3).map(|node| (node, from_settings(node)));
            machines.settings.client_addresses = addresses.collect();
        }
        (1..=3).for_each(|node| machines.start(node, |_| {}));
        let (leader, _, _files) = machines.wait_for_leader();
        let expected = if is_set {
            from_settings(leader)
        } else {
            from_node(leader)
        };
        let start = Instant::now();
        for node in 1..=3 {
            let cluster = machines.cluster(node);
            // It says that only while another one leads.
            let expected = (node != leader).then(|| expected.clone());
            while cluster.leader() != Some(leader) || cluster.leader_address() != expected {
                assert!(start.elapsed() < PATIENCE, "{:?}", cluster.leader_address());
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

/// A disk that does not finish any sync, until this is dropped. So it works again at the end of a test, also if that fails. Otherwise,
/// the threads would never end.
struct Hanging(FaultControl);

impl Hanging {
    fn new(control: &FaultControl) -> Hanging {
        control.close_sync_gate();
        Hanging(control.clone())
    }
}

impl Drop for Hanging {
    fn drop(&mut self) {
        self.0.open_sync_gate();
    }
}

/// The other nodes notice that, but the thread of this one waits for the disk.
#[test]
fn a_node_whose_disk_hangs_does_not_lead() {
    let mut machines = Machines::new(3);
    machines.settings.disk_time = Duration::from_secs(1);
    (1..=3).for_each(|node| machines.start(node, |_| {}));
    let (first, _, files) = machines.wait_for_leader();
    write(&files, "one", b"one");
    let hanging = Hanging::new(&machines.disks[usize::try_from(first - 1).unwrap()].1);
    let (dir, start) = (files.clone(), Instant::now());
    // The broker waits for this.
    let writer = std::thread::spawn(move || {
        let file = dir.create_new("two").unwrap();
        file.write_all_at(b"two", 0).and_then(|()| file.sync_all())
    });
    while !matches!(
        machines.cluster(first).next_event(Duration::from_millis(5)),
        Some(Event::Role(Role::Follows(None)))
    ) {
        assert!(start.elapsed() < PATIENCE);
    }
    assert!(machines.cluster(first).is_stuck());
    assert_eq!(machines.cluster(first).leader(), None);
    assert!(writer.join().unwrap().is_err());
    assert!(files.list().is_err());
    let (second, _, files) = machines.wait_for_leader();
    assert_ne!(second, first);
    write(&files, "three", b"three");

    // It goes on as one of the others when it can.
    drop(hanging);
    machines.wait_for_file(first, "three", b"three");
    assert_eq!(machines.cluster(first).leader(), Some(second));
    assert!(!machines.cluster(first).is_stuck());
}

/// Nobody else could lead, so its broker waits, as it does without a cluster.
#[test]
fn a_node_without_others_waits_for_its_disk() {
    let mut machines = Machines::new(2);
    machines.start(1, |settings| {
        settings.nodes.remove(&2);
    });
    machines.wait_for_leader();
    machines.stop(1);
    // There is another one in its settings now, but the cluster does not have it yet.
    machines.settings.disk_time = Duration::from_millis(50);
    machines.start(1, |_| {});
    let (_, _, files) = machines.wait_for_leader();
    assert!(machines.cluster(1).status().others.is_empty());
    let start = Instant::now();
    machines.cluster(1).hand_over(PATIENCE);
    assert!(start.elapsed() < PATIENCE / 2);
    std::thread::scope(|threads| {
        let control = &machines.disks[0].1;
        let hanging = Hanging::new(control);
        threads.spawn(|| write(&files, "one", b"one"));
        control.wait_for_sync_gate_entered(1);
        let event = machines.cluster(1).next_event(Duration::from_millis(200));
        assert!(event.is_none() && machines.cluster(1).is_stuck());
        drop(hanging);
    });
    assert_eq!(read(&files, "one").unwrap(), b"one");
    // Nobody has called it.
    let shared = &machines.cluster(1).shared;
    assert_eq!(*lock(&shared.lines[&2].problem), None);
    // As a member, it could lead as soon as it counts.
    for counts in [false, true] {
        let data = DataId::default();
        lock(&shared.members)
            .nodes
            .insert(2, Member { data, counts });
        assert_eq!(shared.can_another_lead(), counts);
    }
}

#[test]
fn one_node_is_a_cluster_too() {
    let mut machines = Machines::new(1);
    machines.start(1, |_| {});
    write(&machines.wait_for_leader().2, "one", b"one");
    machines.stop(1);
    machines.disks[0].0.inner().simulate_power_loss();
    machines.start(1, |_| {});
    let (_, _, files) = machines.wait_for_leader();
    assert_eq!(read(&files, "one").unwrap(), b"one");
}

/// So the nodes find each other as soon as they are there.
#[test]
fn a_node_takes_a_connection_at_once() {
    let mut machines = Machines::new(1);
    machines.start(1, |_| {});
    crate::server::tests::takes_connections_at_once(|| {
        let mut stream = TcpStream::connect(machines.settings.nodes[&1].as_str()).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        // This is no greeting of a node, so the connection ends.
        stream.write_all(&[0; 38]).unwrap();
        if let Err(error) = stream.read_to_end(&mut Vec::new()) {
            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        }
    });
}

/// The others do not keep all changes for a node that is gone. When it comes back, it gets all files instead.
#[test]
fn a_node_that_was_away_for_long_gets_all_files() {
    let (mut machines, leader, files, away) = Machines::with_one_away();
    machines.start(away, |_| {});
    machines.wait_for_all_files(away, &files);
    // They were removed once, and are complete now.
    assert_eq!(machines.version(away), 2);
    assert_eq!(machines.copy_problem(leader, away), None);
    // The leader needs it now.
    let third = 6 - leader - away;
    machines.stop(third);
    write(&files, "new", b"new");
    machines.wait_for_all_files(away, &files);

    // It does not need another copy after its next start.
    machines.start(third, |_| {});
    machines.wait_for_all_files(third, &files);
    machines.stop(away);
    machines.disk(away).0.inner().simulate_power_loss();
    machines.start(away, |_| {});
    write(&files, "newer", b"newer");
    machines.wait_for_all_files(away, &files);
    assert_eq!(machines.version(away), 0);
}

/// Whatever goes wrong, the node has nothing then, and gets a new copy.
#[test]
fn a_copy_that_was_not_completed_begins_again() {
    let (mut machines, leader, files, away) = Machines::with_one_away();
    // Its old files cannot be removed.
    let control = machines.disk(away).1.clone();
    control.set_undeletable(Some("old"));
    machines.start(away, |_| {});
    machines.wait_until("there is no problem", || {
        machines.copy_problem(leader, away).is_some()
    });
    let problem = machines.copy_problem(leader, away).unwrap();
    assert!(!problem.contains("connection"), "{problem}");
    assert!(!machines.cluster(away).status().figures.is_up_to_date);
    assert!(check_layout_marker(&machines.files(away)).is_err());

    // The leader cannot read its files, so the next one stops in the middle.
    let reading = &machines.disk(leader).1.clone();
    reading.close_read_gate();
    control.set_undeletable(None);
    reading.wait_for_read_gate_entered(1);
    machines.wait_until("there are still files", || {
        content(&machines.files(away)).len() == 1
    });
    let copies = Arc::clone(&machines.cluster(away).shared.takes_files);
    assert_eq!(copies.load(Ordering::SeqCst), 1);
    let start = Instant::now();
    machines.stop(away);
    // It has not only given up. Nobody changes its files any more.
    assert!(start.elapsed() < STOP_TIME);
    assert_eq!(copies.load(Ordering::SeqCst), 0);
    machines.start(away, |_| {});
    assert!(check_layout_marker(&machines.files(away)).is_err());
    reading.open_read_gate();
    machines.wait_for_all_files(away, &files);
    assert_eq!(machines.version(away), 2);
    let line = &machines.cluster(leader).shared.lines[&away];
    machines.wait_until("the leader does not know that it is over", || {
        !line.gets_files.load(Ordering::SeqCst)
            && line.failed_copies.load(Ordering::SeqCst) == 0
            && machines.copy_problem(leader, away).is_none()
    });
}

/// The node that gets the files is needed for the election of a new leader, although it has nothing.
#[test]
fn a_copy_can_come_from_the_next_leader() {
    let (mut machines, leader, files, away) = Machines::with_one_away();
    let expected = content(&files);
    let reading = machines.disk(leader).1.clone();
    reading.close_read_gate();
    machines.start(away, |_| {});
    reading.wait_for_read_gate_entered(1);
    // Its old files are gone. If it was still sending those to another node, that would have to stop now.
    assert_eq!(content(&machines.files(away)).len(), 1);
    assert_eq!(machines.version(away), 1);
    machines.stop(leader);
    reading.open_read_gate();
    assert!(files.list().is_err());
    let (second, _, files) = machines.wait_for_leader();
    assert_eq!(second, 6 - leader - away);
    assert_eq!(content(&files), expected);
    machines.wait_for_all_files(away, &files);
    // Now these two are enough for everything.
    write(&files, "new", b"new");
    machines.wait_for_all_files(away, &files);
}

/// If a node gets all files of another one while it sends its own, those are not whole.
#[test]
fn a_node_does_not_pass_on_files_that_were_removed() {
    let machines = Machines::all_started(3);
    let (leader, term, files) = machines.wait_for_leader();
    open_or_upgrade(&files).unwrap();
    write(&files, "one", b"one");
    write(&files, "two", b"two");
    for node in 1..=3 {
        machines.wait_for_all_files(node, &files);
    }
    let other = leader % 3 + 1;
    let mut offer = Message {
        msg_type: MessageType::MsgSnapshot,
        from: leader,
        to: other,
        term,
        ..Message::default()
    };
    let metadata = offer.mut_snapshot().mut_metadata();
    (metadata.index, metadata.term) = (1 << 20, term);
    let shared = &machines.cluster(leader).shared;
    offer.mut_snapshot().data = shared.card().members.to_bytes().into();
    let line = &shared.lines[&other];
    // As if the leader had begun this copy, so it does not begin another one meanwhile.
    line.gets_files.store(true, Ordering::SeqCst);
    shared.start_copy(offer.clone());
    let version = machines.version(leader);
    // If that is known already, the other node keeps what it has.
    assert!(!shared.copy_to(line, &offer, version + 1));
    let problem = machines.copy_problem(leader, other);
    assert_eq!(problem.as_deref(), Some(copies::NOT_WHOLE));
    assert_eq!(line.failed_copies.load(Ordering::SeqCst), 0);
    check_layout_marker(&machines.files(other)).unwrap();
    // Here, only the node itself knows it, after everything was sent. Its thread does not take this back, because its own number is
    // lower.
    shared.version.store(version + 1, Ordering::SeqCst);
    let start = Instant::now();
    assert!(!shared.copy_to(line, &offer, version + 1));
    shared.version.store(version, Ordering::SeqCst);
    assert!(line.gets_files.load(Ordering::SeqCst));
    // The next one would not be better, so there is a pause before that.
    assert_eq!(line.failed_copies.load(Ordering::SeqCst), 1);
    assert!(start.elapsed() >= 2 * RETRY_TIME);
    let problem = machines.copy_problem(leader, other);
    assert_eq!(problem.as_deref(), Some(copies::NOT_WHOLE));
    assert!(check_layout_marker(&machines.files(other)).is_err());
    shared.copy_has_ended(line, other, false);
    // Nobody knows what is there of that copy. So the node gets another one, although the leader still has all changes since the beginning.
    write(&files, "three", b"three");
    machines.wait_for_all_files(other, &files);
    assert_eq!(machines.version(other), 3);

    // A node that has to stop does not go on removing its files.
    let (mut connection, ..) = shared.call(other).unwrap();
    shared.stop();
    assert!(shared.take_all_files(&mut connection).is_err());
    assert_eq!(read(&machines.files(leader), "two").unwrap(), b"two");
}

/// Something in the files turns out to be damaged while another node is getting them. It gets those of the next leader then.
#[test]
fn a_node_does_not_pass_on_damaged_files() {
    let (mut machines, first, files, away) = Machines::with_one_away();
    let expected = content(&files);
    let reading = machines.disk(first).1.clone();
    reading.close_read_gate();
    machines.start(away, |_| {});
    reading.wait_for_read_gate_entered(1);
    files.close();
    let cluster = machines.cluster(first);
    cluster.files_are_damaged(cluster.status().figures.term);
    // So the thread with the copy knows it before it has read everything.
    machines.wait_until("the threads do not hear of the damage", || {
        machines.version(first) == 1
    });
    reading.open_read_gate();
    let (second, _, files) = machines.wait_for_leader();
    assert_eq!(second, 6 - first - away);
    // The first copy was not completed. The second one was, and so was the one for the node with the damage.
    machines.wait_until("the copies have not ended", || {
        (machines.version(away), machines.version(first)) == (3, 3)
    });
    for node in [away, first] {
        machines.wait_for_all_files(node, &files);
        assert_eq!(content(&machines.files(node)), expected);
    }
    let problem = machines.copy_problem(first, away);
    assert_eq!(problem.as_deref(), Some(copies::NOT_WHOLE));
}

/// One node has the files, and the others get them.
#[test]
fn a_cluster_can_begin_with_a_backup() {
    let mut machines = Machines::new(3);
    let backup = backup();
    for node in [1, 2] {
        restore(&backup, &machines.disk(node).0, node, false).unwrap();
    }
    let expected = content(&machines.files(2));
    assert!(expected.len() > 2);
    // Nobody can say which of them the cluster has to begin with.
    (1..=3).for_each(|node| machines.start(node, |_| {}));
    for (node, other) in [(1, 2), (2, 1)] {
        machines.wait_for_problem(
            node,
            other,
            "both have files with which a cluster can begin",
        );
        assert_eq!(machines.cluster(node).status().phase, Phase::Waits);
    }
    machines.stop(1);
    machines.change_disk(1, FaultFs::new(InMemoryFs::new()));
    machines.start(1, |_| {});
    let (leader, _, files) = machines.wait_for_leader();
    assert_eq!(leader, 2);
    assert_eq!(content(&files), expected);
    write(&files, "one", b"one");
    for node in 1..=3 {
        machines.wait_for_all_files(node, &files);
    }
    // It is one like any other now.
    machines.stop(2);
    let (leader, _, files) = machines.wait_for_leader();
    assert_ne!(leader, 2);
    write(&files, "two", b"two");
    machines.start(2, |_| {});
    machines.wait_for_all_files(2, &files);
    assert!(expected
        .iter()
        .all(|(name, bytes)| content(&files)[name] == *bytes));
}

/// If its disk was replaced, a node has forgotten what it has promised to the others. It can only come back as a new one.
#[test]
fn a_node_that_has_lost_its_files_has_to_join_again() {
    let mut machines = Machines::all_started(3);
    let (leader, _, files) = machines.wait_for_leader();
    open_or_upgrade(&files).unwrap();
    write(&files, "one", b"one");
    let (other, third) = (leader % 3 + 1, (leader + 1) % 3 + 1);
    machines.stop(other);
    let old_disk = machines.change_disk(other, FaultFs::new(InMemoryFs::new()));
    machines.start(other, |_| {});
    let text = format!("node {other} does not have the files");
    machines.wait_for_problem(leader, other, &text);
    machines.wait_for_problem(other, leader, &text);
    // The other two are a majority.
    write(&files, "two", b"two");
    assert!(!machines.disk(other).0.subdir_exists(FILES_DIR).unwrap());
    assert_eq!(machines.cluster(other).status().phase, Phase::Waits);

    // Now it says that it is a new one.
    machines.stop(other);
    machines.start(other, |settings| settings.joins = true);
    machines.wait_for_all_files(other, &files);
    // It counts, so the leader does not need the third one any more.
    machines.stop(third);
    write(&files, "three", b"three");
    machines.wait_for_all_files(other, &files);
    // Without any of them, it would soon stop leading.
    machines.start(third, |_| {});
    machines.wait_for_all_files(third, &files);
    // It does not have to join again.
    machines.stop(other);
    machines.disk(other).0.inner().simulate_power_loss();
    machines.start(other, |_| {});
    write(&files, "four", b"four");
    machines.wait_for_all_files(other, &files);

    // The files are there again, but too late.
    machines.stop(other);
    let new_disk = machines.change_disk(other, old_disk);
    machines.start(other, |settings| settings.joins = true);
    let text = format!("another node has taken the place of node {other} in the cluster");
    for node in [leader, third] {
        machines.wait_for_problem(node, other, &text);
        machines.wait_for_problem(other, node, &text);
    }
    machines.stop(other);
    machines.change_disk(other, new_disk);
    machines.start(other, |_| {});
    write(&files, "five", b"five");
    machines.wait_for_all_files(other, &files);
}

/// All others have to know where it is. They can learn that one after the other, while the cluster goes on.
#[test]
fn a_cluster_can_get_one_more_node() {
    let without_4 = |settings: &mut Settings| {
        settings.nodes.remove(&4);
    };
    let mut machines = Machines::new(4);
    (1..=3).for_each(|node| machines.start(node, without_4));
    let (leader, _, files) = machines.wait_for_leader();
    open_or_upgrade(&files).unwrap();
    write(&files, "one", b"one");
    write(&files, "two", b"two");
    // It could be a mistake.
    machines.start(4, |_| {});
    let text = "the cluster has the nodes 1, 2, 3, and not 4. If it is to be one more of them";
    machines.wait_for_problem(4, leader, text);
    machines.stop(4);
    machines.start(4, |settings| settings.joins = true);
    let text = format!("the settings of node {leader} do not say where node 4 is");
    machines.wait_for_problem(4, leader, &text);

    for node in (1..=3).filter(|node| *node != leader) {
        machines.stop(node);
        machines.start(node, |_| {});
        machines.wait_until("it is not there again", || {
            machines.cluster(node).status().figures.is_up_to_date
        });
        // The new one is in its settings, but not in the cluster.
        assert_eq!(machines.cluster(node).status().others.len(), 2);
    }
    // The next leader knows it, but not from all others.
    machines.stop(leader);
    let (second, _, files) = machines.wait_for_leader();
    let line = &machines.cluster(second).shared.lines[&4];
    let text = format!("the settings of node {leader} do not say where it is");
    machines.wait_until("the new one is not refused", || {
        lock(&line.place_problem).as_deref() == Some(&text)
    });
    machines.start(leader, |_| {});
    assert_eq!(read(&files, "one").unwrap(), b"one");
    machines.wait_for_all_files(4, &files);
    let line = &machines.cluster(second).shared.lines[&4];
    assert_eq!(*lock(&line.place_problem), None);
    for node in 1..=4 {
        machines.wait_until("a node does not know the others", || {
            let status = machines.cluster(node).status();
            status.others.len() == 3 && status.others.values().all(Option::is_none)
        });
        let members = machines.cluster(node).shared.card().members;
        assert!(members.nodes.values().all(|member| member.counts));
    }

    // Three of four are a majority.
    let away = leader;
    machines.stop(away);
    write(&files, "three", b"three");
    machines.wait_for_all_files(4, &files);
    // Its settings do not decide who belongs to the cluster.
    machines.start(away, without_4);
    machines.wait_for_all_files(away, &files);
    machines.wait_for_problem(away, 4, "the settings of this node do not say where it is");
    // The new one is one like any other now.
    machines.stop(4);
    machines.start(4, |_| {});
    write(&files, "four", b"four");
    machines.wait_for_all_files(4, &files);
}

/// Somebody has started a second node with the same number by mistake.
#[test]
fn nobody_gets_the_place_of_a_node_that_is_there() {
    let machines = Machines::all_started(3);
    let (leader, _, files) = machines.wait_for_leader();
    let other = leader % 3 + 1;
    let settings = Settings {
        node: other,
        joins: true,
        ..machines.settings.clone()
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (disk, _) = FaultFs::new(InMemoryFs::new());
    let second = Cluster::start(&disk, ManualClock::new(), settings, listener).unwrap();
    let line = &machines.cluster(leader).shared.lines[&other];
    machines.wait_until("nobody has asked", || {
        lock(&line.place_problem).is_some() && second.status().phase == Phase::Asks
    });
    let problem = lock(&line.place_problem).clone().unwrap();
    assert!(problem.contains("is still there"), "{problem}");
    write(&files, "one", b"one");
    machines.wait_for_file(other, "one", b"one");
    for node in 1..=3 {
        let members = machines.cluster(node).shared.card().members;
        assert!(members.since == 0 && !members.has(other, second.shared.card().data));
    }
}

/// Whoever is called takes the newer list, and whoever calls does, too, because the other one may never call.
#[test]
fn both_sides_of_a_connection_know_the_newer_list_after_that() {
    let mut machines = Machines::all_started(3);
    let (leader, ..) = machines.wait_for_leader();
    let (away, third) = (leader % 3 + 1, (leader + 1) % 3 + 1);
    machines.stop(away);
    let card = machines.cluster(third).shared.card();
    let old = card.members.nodes[&away].data;
    let secret = machines.settings.secret.as_deref();
    let is_stopped = Arc::new(AtomicBool::new(false));
    // What the one that is away would say.
    let greeting = |since: u64, data: DataId| {
        let mut card = card.clone();
        (card.node, card.data) = (away, data);
        card.members.since = since;
        card.members.nodes.get_mut(&away).unwrap().data = data;
        Greeting {
            card,
            client_port: 0,
        }
    };
    let call = |greeting: &Greeting| {
        let stream = TcpStream::connect(machines.settings.nodes[&third].as_str()).unwrap();
        let called = Link::call(stream, greeting, third, secret, &is_stopped);
        assert!(matches!(called, Ok((_, _, Fit::Together))), "{called:?}");
    };
    let wait_for_list = |since: u64| {
        let members = || machines.cluster(third).shared.card().members;
        machines.wait_until("the list is not there", || members().since == since);
    };
    call(&greeting(1000, old));
    wait_for_list(1000);

    let listener = TcpListener::bind(machines.settings.nodes[&away].as_str()).unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut connection = None;
    machines.wait_until("the other one does not call", || {
        let Ok((stream, _)) = listener.accept() else {
            return false;
        };
        let called = Link::answer(stream, &greeting(2000, old), secret, &is_stopped);
        // The leader calls, too.
        let called = called.ok().filter(|(_, by, _)| by.card.node == third);
        connection = called.map(|(connection, ..)| connection);
        connection.is_some()
    });
    wait_for_list(2000);

    // From now on, the cluster has another node in this place. This connection leads to the one before.
    call(&greeting(3000, DataId::default()));
    wait_for_list(3000);
    let text = "one of them is not a member of the cluster any more";
    machines.wait_for_problem(third, away, text);
    drop(connection);
}

/// The two others go on without it, and nobody has to start them again for that. It can come back with an empty disk.
#[test]
fn a_node_can_be_removed() {
    let mut machines = Machines::all_started(3);
    let (leader, _, files) = machines.wait_for_leader();
    open_or_upgrade(&files).unwrap();
    let (node, third) = (leader % 3 + 1, (leader + 1) % 3 + 1);
    write(&files, "one", b"one");
    machines.wait_for_file(node, "one", b"one");
    let remove = |machines: &Machines, asked: u64, node: u64| {
        let RemoveNode(remove) = machines.cluster(asked).remover();
        remove(node)
    };
    for (asked, node, text) in [
        (leader, 9, "the cluster has the nodes 1, 2, 3, and not 9"),
        (leader, leader, "serves the clients at the moment"),
        (third, node, "does not serve the clients any more"),
    ] {
        let problem = remove(&machines, asked, node).unwrap_err();
        assert!(problem.contains(text), "{problem}");
    }

    // One more connection of the node that goes.
    let stream = TcpStream::connect(machines.settings.nodes[&leader].as_str()).unwrap();
    let (greeting, secret) = (
        machines.cluster(node).shared.greeting(),
        machines.settings.secret.as_deref(),
    );
    let called = Link::call(stream, &greeting, leader, secret, &Arc::default());
    let (mut connection, _, fit) = called.unwrap();
    assert_eq!(fit, Fit::Together);
    remove(&machines, leader, node).unwrap();
    // If that node does not know it yet, it says something at some time. It only hears of it when it has to call again.
    let message = Message {
        from: node,
        to: leader,
        ..Message::default()
    };
    connection.add(&message).unwrap();
    connection.flush().unwrap();
    let end = connection.next_request().map(drop).unwrap_err();
    let is_ended = |error: &io::Error| error.kind() != io::ErrorKind::TimedOut;
    assert!(
        matches!(&end, LinkError::Io(error) if is_ended(error)),
        "{end:?}"
    );

    // Whoever has not heard the answer asks again.
    remove(&machines, leader, node).unwrap();
    let others = |machines: &Machines, node: u64| {
        let others = machines.cluster(node).status().others;
        others.into_keys().collect::<Vec<_>>()
    };
    assert_eq!(others(&machines, leader), [third]);
    machines.wait_until("the third one does not know it", || {
        others(&machines, third) == [leader]
    });
    // They have no problem with that, but the one that was removed has one with both.
    for other in [leader, third] {
        machines.wait_for_problem(node, other, "was removed from the cluster. If it is");
    }
    machines.wait_until("it does not notice that nobody leads", || {
        let status = machines.cluster(node).status();
        status.leader.is_none() && !status.figures.is_up_to_date
    });
    assert_eq!(problems(machines.cluster(leader)), BTreeMap::new());
    assert_eq!(problems(machines.cluster(third)), BTreeMap::new());
    write(&files, "two", b"two");
    assert!(read(&machines.files(node), "two").is_none());

    // Its old directory is of no use any more.
    machines.stop(node);
    machines.start(node, |settings| settings.joins = true);
    machines.wait_for_problem(node, leader, "it needs an empty data directory");
    machines.stop(node);
    machines.change_disk(node, FaultFs::new(InMemoryFs::new()));
    machines.start(node, |settings| settings.joins = true);
    machines.wait_for_all_files(node, &files);
}

/// The copy would only cost time, and might never end.
#[test]
fn a_node_that_was_removed_gets_no_more_files() {
    let (mut machines, leader, _files, away) = Machines::with_one_away();
    let reading = machines.disk(leader).1.clone();
    reading.close_read_gate();
    machines.start(away, |_| {});
    reading.wait_for_read_gate_entered(1);
    let cluster = machines.cluster(leader);
    let RemoveNode(remove) = cluster.remover();
    remove(away).unwrap();
    assert!(cluster.shared.lines[&away]
        .gets_files
        .load(Ordering::SeqCst));
    reading.open_read_gate();
    machines.wait_until("the copy goes on", || {
        let problem = machines.copy_problem(leader, away);
        problem.is_some_and(|text| text.contains("one of them is not a member of the cluster"))
    });
    assert_eq!(problems(cluster), BTreeMap::new());
}

#[test]
fn a_node_with_other_settings_does_not_belong_to_the_cluster() {
    let mut machines = Machines::new(3);
    machines.start(1, |_| {});
    machines.start(2, |settings| {
        settings.secret = Some(Arc::new(PeerKey::from_secret_bytes(b"other")));
    });
    machines.start(3, |settings| {
        settings.nodes.insert(4, settings.nodes[&3].clone());
    });
    machines.wait_for_problem(1, 2, "different cluster secrets");
    machines.wait_for_problem(2, 1, "different cluster secrets");
    machines.wait_for_problem(1, 3, "their settings do not fit");
    machines.wait_for_problem(3, 4, "node 3 answers at the address of node 4");
    // They have all been there, but there is no cluster.
    for cluster in machines.running.iter().flatten() {
        assert!(cluster.next_event(Duration::ZERO).is_none());
    }
    let settings = Settings::new(4, machines.settings.nodes.clone(), 0);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let clock = ManualClock::new();
    assert!(Cluster::start(&InMemoryFs::new(), clock, settings, listener).is_err());
}
