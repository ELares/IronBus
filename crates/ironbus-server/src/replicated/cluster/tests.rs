// SPDX-License-Identifier: MIT OR Apache-2.0
//! Several nodes in this program, which talk to each other over the network of this machine.

use super::super::node::FILES_DIR;
use super::*;
use crate::cluster::free_addr;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;

const PATIENCE: Duration = Duration::from_secs(60);

type Disk = FaultFs<InMemoryFs>;

/// The nodes of a cluster, and what they have on their disks.
struct Machines {
    settings: Settings,
    disks: Vec<(Disk, FaultControl)>,
    running: Vec<Option<Cluster<Disk>>>,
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
        }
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
        let listener = TcpListener::bind(settings.nodes[&node].as_str()).unwrap();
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
                    Some(Event::Role(Role::Leads(term, files))) => return (node, term, files),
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
        running.map(Cluster::problems).collect()
    }

    /// Waits until `node` says that it cannot work with `other` because of something with `text`.
    fn wait_for_problem(&self, node: u64, other: u64, text: &str) {
        let start = Instant::now();
        loop {
            let problems = self.cluster(node).problems();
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

    /// Waits until a node has a file with this content.
    fn wait_for_file(&self, node: u64, name: &str, content: &[u8]) {
        let start = Instant::now();
        let disk = &self.disks[usize::try_from(node - 1).unwrap()].0;
        while read(&disk.subdir(FILES_DIR).unwrap(), name).as_deref() != Some(content) {
            assert!(start.elapsed() < PATIENCE, "node {node}: {name}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn read<F: Filesystem>(dir: &F, name: &str) -> Option<Vec<u8>> {
    let file = dir.open(name).ok()?;
    let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
    file.read_exact_at(&mut bytes, 0).unwrap();
    Some(bytes)
}

/// Returns when a majority of the nodes has the file.
fn write<F: Filesystem>(dir: &F, name: &str, content: &[u8]) {
    let file = dir.create_new(name).unwrap();
    file.write_all_at(content, 0).unwrap();
    file.sync_all().unwrap();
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
    let mut machines = Machines::new(1);
    machines.settings.disk_time = Duration::from_millis(50);
    machines.start(1, |_| {});
    let (_, _, files) = machines.wait_for_leader();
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

/// If its disk was replaced, a node has forgotten what it has promised to the others.
#[test]
fn a_node_cannot_come_back_without_its_files() {
    let mut machines = Machines::all_started(3);
    let (leader, _, files) = machines.wait_for_leader();
    let other = leader % 3 + 1;
    machines.stop(other);
    machines.disks[usize::try_from(other - 1).unwrap()] = FaultFs::new(InMemoryFs::new());
    machines.start(other, |_| {});
    let text = format!("node {other} does not have the files");
    machines.wait_for_problem(leader, other, &text);
    machines.wait_for_problem(other, leader, &text);
    // The other two are a majority.
    write(&files, "one", b"one");
    let disk = &machines.disks[usize::try_from(other - 1).unwrap()].0;
    assert!(!disk.subdir_exists(FILES_DIR).unwrap());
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
