// SPDX-License-Identifier: MIT OR Apache-2.0
//! Several nodes in this program, which talk to each other over the network of this machine.

use super::super::node::FILES_DIR;
use super::*;
use crate::cluster::free_addr;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::replicated::ReplicatedFs;

const PATIENCE: Duration = Duration::from_secs(60);

/// The nodes of a cluster, and what they have on their disks.
struct Machines {
    settings: Settings,
    disks: Vec<InMemoryFs>,
    running: Vec<Option<Cluster<InMemoryFs>>>,
}

impl Machines {
    fn new(count: u64) -> Machines {
        let addresses = (1..=count).map(|node| (node, free_addr().to_string()));
        Machines {
            settings: Settings {
                secret: Some(Arc::new(PeerKey::from_secret_bytes(b"secret"))),
                tick: Duration::from_millis(10),
                ..Settings::new(0, addresses.collect())
            },
            disks: (0..count).map(|_| InMemoryFs::new()).collect(),
            running: (0..count).map(|_| None).collect(),
        }
    }

    fn start(&mut self, node: u64, change: impl FnOnce(&mut Settings)) {
        let at = usize::try_from(node - 1).unwrap();
        let mut settings = Settings {
            node,
            ..self.settings.clone()
        };
        let listener = TcpListener::bind(settings.nodes[&node].as_str()).unwrap();
        change(&mut settings);
        let cluster = Cluster::start(&self.disks[at], ManualClock::new(), settings, listener);
        self.running[at] = Some(cluster.unwrap());
    }

    fn stop(&mut self, node: u64) {
        self.running[usize::try_from(node - 1).unwrap()] = None;
    }

    /// Waits until a node leads. Returns its number, the term, and the files for the broker.
    fn wait_for_leader(&self) -> (u64, u64, ReplicatedFs<InMemoryFs>) {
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
        let cluster = self.running[usize::try_from(node - 1).unwrap()].as_ref();
        loop {
            let problems = cluster.unwrap().problems();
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
        let disk = &self.disks[usize::try_from(node - 1).unwrap()];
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
    let mut machines = Machines::new(3);
    for node in 1..=3 {
        machines.start(node, |_| {});
    }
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
    assert!(read(&machines.disks[0], "late").is_none());
}

#[test]
fn a_leader_can_give_its_work_to_another_one() {
    let mut machines = Machines::new(3);
    for node in 1..=3 {
        machines.start(node, |_| {});
    }
    let (first, first_term, files) = machines.wait_for_leader();
    let cluster = machines.running[usize::try_from(first - 1).unwrap()].as_ref();
    cluster.unwrap().stop_leading();
    let (_, term, new_files) = machines.wait_for_leader();
    assert!(term > first_term);
    assert!(files.list().is_err());
    write(&new_files, "one", b"one");
}

#[test]
fn one_node_is_a_cluster_too() {
    let mut machines = Machines::new(1);
    machines.start(1, |_| {});
    write(&machines.wait_for_leader().2, "one", b"one");
    machines.stop(1);
    machines.disks[0].simulate_power_loss();
    machines.start(1, |_| {});
    let (_, _, files) = machines.wait_for_leader();
    assert_eq!(read(&files, "one").unwrap(), b"one");
}

/// If its disk was replaced, a node has forgotten what it has promised to the others.
#[test]
fn a_node_cannot_come_back_without_its_files() {
    let mut machines = Machines::new(3);
    for node in 1..=3 {
        machines.start(node, |_| {});
    }
    let (leader, _, files) = machines.wait_for_leader();
    let other = leader % 3 + 1;
    machines.stop(other);
    machines.disks[usize::try_from(other - 1).unwrap()] = InMemoryFs::new();
    machines.start(other, |_| {});
    let text = format!("node {other} does not have the files");
    machines.wait_for_problem(leader, other, &text);
    machines.wait_for_problem(other, leader, &text);
    // The other two are a majority.
    write(&files, "one", b"one");
    let disk = &machines.disks[usize::try_from(other - 1).unwrap()];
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
    let settings = Settings::new(4, machines.settings.nodes.clone());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let clock = ManualClock::new();
    assert!(Cluster::start(&InMemoryFs::new(), clock, settings, listener).is_err());
}
