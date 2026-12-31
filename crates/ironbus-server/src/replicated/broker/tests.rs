// SPDX-License-Identifier: MIT OR Apache-2.0
//! Several nodes in this program, and clients that use them like any broker.

use super::super::cluster::Settings;
use super::*;
use crate::actor::spawn_actor;
use crate::clock::SystemClock;
use crate::engine::{Engine, EngineConfig};
use crate::replicated::free_addr;
use ironbus_client::{Client, ClientConfig, ClientError};
use ironbus_core::clock::ManualClock;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_proto::message::PubBody;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::{InMemoryFile, RandomAccessFile as _};
use ironbus_storage::naming::{hex_encode, segment_file_name};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::thread::JoinHandle;
use std::time::Instant;

pub(crate) const PATIENCE: Duration = Duration::from_secs(60);

pub(crate) type Disk = FaultFs<InMemoryFs>;

/// The nodes of a cluster, and what they have on their disks.
pub(crate) struct Nodes {
    /// Where they find each other.
    members: BTreeMap<u64, String>,
    /// Where they take clients.
    addresses: Vec<SocketAddr>,
    disks: Vec<(Disk, FaultControl)>,
    running: Vec<Option<Running>>,
    start: Arc<Start<Disk, SystemClock>>,
    /// How long after a check of its files a node begins the next one.
    check_time: Duration,
}

struct Running {
    node: Arc<ClusterBroker<Disk, SystemClock>>,
    is_stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<Result<(), String>>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.is_stopped.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The settings of node number `node`.
fn settings(node: u64, nodes: &BTreeMap<u64, String>, client_port: u16) -> Settings {
    Settings {
        // A leader that has no processor for 20 of them loses the lead, and that can happen on a busy machine.
        tick: Duration::from_millis(25),
        ..Settings::new(node, nodes.clone(), client_port)
    }
}

pub(crate) fn start_broker(
    files: ReplicatedFs<Disk>,
) -> Result<Broker<Disk, SystemClock>, StartError> {
    let config = EngineConfig {
        max_in_flight: 1000,
        ..crate::server::tests::config()
    };
    let engine = Engine::open(AnyPlace::Cluster(files), SystemClock::new(), config);
    let engine = engine.map_err(|error| StartError {
        reason: error.to_string(),
        is_damage: error.is_damage(),
    });
    Ok(spawn_actor(engine?, 64).0)
}

/// A start that has failed, but not because of the files.
pub(crate) fn other_error(reason: &str) -> StartError {
    StartError {
        reason: reason.to_owned(),
        is_damage: false,
    }
}

impl Nodes {
    /// The nodes look for damage in their files when they have started, and not after that.
    pub(crate) fn new(count: u64, start: Arc<Start<Disk, SystemClock>>) -> Nodes {
        Nodes::with_checks(count, start, PATIENCE * 10)
    }

    fn with_checks(
        count: u64,
        start: Arc<Start<Disk, SystemClock>>,
        check_time: Duration,
    ) -> Nodes {
        let mut nodes = Nodes {
            members: (1..=count)
                .map(|node| (node, free_addr().to_string()))
                .collect(),
            addresses: (0..count).map(|_| free_addr()).collect(),
            disks: (0..count)
                .map(|_| FaultFs::new(InMemoryFs::new()))
                .collect(),
            running: (0..count).map(|_| None).collect(),
            start,
            check_time,
        };
        (0..nodes.addresses.len()).for_each(|at| nodes.start(at));
        nodes
    }

    /// Starts the node with this place in the lists. Its number is one more.
    fn start(&mut self, at: usize) {
        let node = at as u64 + 1;
        let settings = Settings {
            check_time: self.check_time,
            ..settings(node, &self.members, self.addresses[at].port())
        };
        let listener = TcpListener::bind(self.members[&node].as_str()).unwrap();
        let clock = SystemClock::new();
        let cluster = Cluster::start(&self.disks[at].0, clock.clone(), settings, listener);
        let node = Arc::new(ClusterBroker::new(cluster.unwrap()));
        let is_stopped = Arc::<AtomicBool>::default();
        let listener = TcpListener::bind(self.addresses[at]).unwrap();
        let (its_node, its_end) = (Arc::clone(&node), Arc::clone(&is_stopped));
        let start = Arc::clone(&self.start);
        let thread = std::thread::spawn(move || {
            its_node.run(&Service {
                listener: &listener,
                clients: &Clients::new(100),
                clock: &clock,
                progress: &LivenessBeacon::new(0),
                start,
                is_stopped: &its_end,
                stop_time: Some(PATIENCE),
            })
        });
        self.running[at] = Some(Running {
            node,
            is_stopped,
            thread: Some(thread),
        });
    }

    /// Stops a node as an operator would, and returns what it says.
    pub(crate) fn stop(&mut self, at: usize) -> Result<(), String> {
        let mut running = self.running[at].take().unwrap();
        running.is_stopped.store(true, Ordering::SeqCst);
        running.thread.take().unwrap().join().unwrap()
    }

    pub(crate) fn node(&self, at: usize) -> &ClusterBroker<Disk, SystemClock> {
        &self.running[at].as_ref().unwrap().node
    }

    /// Goes on waiting, unless this has taken too long. Then it says what all nodes do.
    #[track_caller]
    fn wait(&self, start: Instant) {
        if start.elapsed() < PATIENCE {
            return std::thread::sleep(Duration::from_millis(5));
        }
        for running in self.running.iter().flatten() {
            let what = match running.node.here() {
                Here::Nothing => "no broker".to_owned(),
                Here::Starting => "a broker that starts".to_owned(),
                Here::Broker(_) => "a broker".to_owned(),
                Here::Failed(error) => format!("{error:?}"),
            };
            println!("{what}: {:?}", running.node.cluster().status());
        }
        panic!("this takes too long");
    }

    /// Waits until a broker runs, and returns the place of its node.
    pub(crate) fn wait_for_broker(&self) -> usize {
        let start = Instant::now();
        loop {
            let runs = |running: &Option<Running>| {
                let running = running.as_ref();
                running.is_some_and(|it| matches!(it.node.here(), Here::Broker(_)))
            };
            if let Some(at) = self.running.iter().position(runs) {
                return at;
            }
            assert!(start.elapsed() < PATIENCE, "no broker runs");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Waits until all nodes have looked for damage in their files. So nobody finds what gets damaged after that before somebody needs it.
    fn wait_for_checks(&self) {
        let start = Instant::now();
        for running in self.running.iter().flatten() {
            while running.node.cluster().status().checks.ended.is_none() {
                self.wait(start);
            }
        }
    }

    /// Where the disk of a node has the messages of the stream "numbers", if they are there.
    fn numbers(&self, at: usize) -> Option<Arc<InMemoryFile>> {
        let mut dir = self.disks[at].0.inner().clone();
        for name in ["files", "streams", &hex_encode(b"numbers")] {
            dir = dir.existing_subdir(name).unwrap()?;
        }
        dir.open(&segment_file_name(0)).ok()
    }

    /// Connects to the broker, wherever it is.
    fn client(&self) -> Client {
        client(&self.addresses)
    }
}

fn client(addresses: &[SocketAddr]) -> Client {
    let config = ClientConfig {
        connect_timeout: Some(PATIENCE),
        read_timeout: Some(PATIENCE),
        ..ClientConfig::default()
    };
    Client::connect_with(addresses, &config).unwrap()
}

/// Whether the connection has ended, and nothing else.
fn is_end(error: &ClientError) -> bool {
    matches!(error, ClientError::Io(_) | ClientError::Closed)
}

/// A client that publishes numbers, whatever happens to the nodes.
struct Producer {
    /// How many were confirmed.
    count: Arc<AtomicUsize>,
    is_over: Arc<AtomicBool>,
    thread: JoinHandle<Vec<u64>>,
}

impl Producer {
    fn start(addresses: &[SocketAddr]) -> Producer {
        let count = Arc::<AtomicUsize>::default();
        let is_over = Arc::<AtomicBool>::default();
        let (addresses, its_count) = (addresses.to_vec(), Arc::clone(&count));
        let its_end = Arc::clone(&is_over);
        let publish = move || publish_numbers(&addresses, &its_count, &its_end);
        Producer {
            count,
            is_over,
            thread: std::thread::spawn(publish),
        }
    }

    /// Waits until some more numbers are confirmed.
    fn wait_for_more(&self) {
        let (start, count) = (Instant::now(), self.count.load(Ordering::SeqCst));
        while self.count.load(Ordering::SeqCst) < count + 10 {
            let goes_on = !self.thread.is_finished() && start.elapsed() < PATIENCE;
            assert!(goes_on, "the producer does not go on");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Returns all numbers that were confirmed.
    fn stop(self) -> Vec<u64> {
        self.is_over.store(true, Ordering::SeqCst);
        self.thread.join().unwrap()
    }
}

/// Publishes numbers until `is_over` is set. Returns those that were confirmed, and `count` says how many there are.
fn publish_numbers(
    addresses: &[SocketAddr],
    count: &AtomicUsize,
    is_over: &AtomicBool,
) -> Vec<u64> {
    let mut client = client(addresses);
    let mut confirmed = Vec::new();
    let mut number = 0_u64;
    while !is_over.load(Ordering::SeqCst) {
        let message = PubBody {
            payload: &number.to_le_bytes(),
            ..message(b"")
        };
        match client.publish_to("numbers", &message) {
            Ok(_) => {
                confirmed.push(number);
                count.store(confirmed.len(), Ordering::SeqCst);
            }
            Err(error) if is_end(&error) => client = self::client(addresses),
            Err(error) => panic!("{error:?}"),
        }
        number += 1;
    }
    confirmed
}

fn message(payload: &[u8]) -> PubBody<'_> {
    PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
}

/// All numbers in the stream, in their order.
fn read_numbers(client: &mut Client) -> Vec<u64> {
    let mut numbers = Vec::new();
    read_more(client, &mut numbers).unwrap();
    numbers
}

/// Adds the numbers that the group has not confirmed yet.
fn read_more(client: &mut Client, numbers: &mut Vec<u64>) -> Result<(), ClientError> {
    client.subscribe_to("numbers", "reader")?;
    loop {
        let fetched = client.fetch(3)?.messages;
        if fetched.is_empty() {
            return Ok(());
        }
        for message in fetched {
            numbers.push(u64::from_le_bytes(message.payload.try_into().unwrap()));
            assert!(client.ack(message.offset, message.generation)?);
        }
    }
}

/// Every node is stopped and started again, one after the other, and one of them breaks down. Clients only have to connect again. All the
/// time, the nodes look for damage in their files. There is none.
#[test]
fn nothing_that_was_confirmed_is_lost_when_nodes_come_and_go() {
    let mut nodes = Nodes::with_checks(3, Arc::new(start_broker), Duration::ZERO);
    nodes.client().declare_stream("numbers").unwrap();
    let producer = Producer::start(&nodes.addresses);
    producer.wait_for_more();
    for at in [0, 1, 2] {
        nodes.wait_for_broker();
        nodes.stop(at).unwrap();
        nodes.wait_for_broker();
        nodes.start(at);
    }
    producer.wait_for_more();
    let broken = nodes.wait_for_broker();
    let control = nodes.disks[broken].1.clone();
    control.stop_after(control.change_count());
    let start = Instant::now();
    while nodes.wait_for_broker() == broken {
        assert!(start.elapsed() < PATIENCE);
        std::thread::sleep(Duration::from_millis(5));
    }
    producer.wait_for_more();
    let confirmed = producer.stop();
    let stored = read_numbers(&mut nodes.client());
    assert!(
        stored.windows(2).all(|pair| pair[0] < pair[1]),
        "{stored:?}"
    );
    let lost: Vec<_> = confirmed
        .iter()
        .filter(|number| stored.binary_search(number).is_err())
        .collect();
    assert!(lost.is_empty(), "{lost:?}");
    // It cannot look at its files any more, so nobody waits for that.
    assert!(nodes.stop(broken).is_err());
    nodes.wait_for_checks();
    for running in nodes.running.iter().flatten() {
        let checks = running.node.cluster().status().checks;
        assert_eq!((checks.repaired, checks.damaged), (0, 0));
    }
}

/// The broker saves everything before it ends.
#[test]
fn a_planned_stop_costs_nothing() {
    let mut nodes = Nodes::new(3, Arc::new(start_broker));
    let mut client = nodes.client();
    for number in 0..10_u8 {
        client.produce(&message(&[number])).unwrap();
    }
    client.subscribe("group").unwrap();
    for message in client.fetch(4).unwrap().messages {
        assert!(client.ack(message.offset, message.generation).unwrap());
    }
    let first = nodes.wait_for_broker();
    nodes.stop(first).unwrap();
    let mut client = nodes.client();
    client.subscribe("group").unwrap();
    let rest = client.fetch(100).unwrap().messages;
    let rest: Vec<_> = rest.iter().map(|message| message.payload[0]).collect();
    assert_eq!(rest, [4, 5, 6, 7, 8, 9]);
}

#[test]
fn a_node_whose_broker_cannot_start_lets_another_one_lead() {
    let is_first = AtomicBool::new(true);
    let start = move |files| {
        if is_first.swap(false, Ordering::SeqCst) {
            return Err(other_error("not here"));
        }
        start_broker(files)
    };
    let nodes = Nodes::new(3, Arc::new(start));
    let at = nodes.wait_for_broker();
    nodes.client().produce(&message(b"one")).unwrap();
    let why = other_error("not here");
    let failed = |at: &usize| matches!(nodes.node(*at).here(), Here::Failed(error) if error == why);
    let failed: Vec<_> = (0..3).filter(failed).collect();
    assert!(failed.len() == 1 && failed != [at], "{failed:?} {at}");
}

/// The disk damages something while the broker runs. A client that reads there hears of a lost connection, and gets everything from another
/// node. The first one gets good files from there.
#[test]
fn a_broker_that_finds_damage_hands_over() {
    let nodes = Nodes::new(3, Arc::new(start_broker));
    let mut client = nodes.client();
    client.declare_stream("numbers").unwrap();
    for number in 0..10_u64 {
        let message = &number.to_le_bytes();
        client
            .publish_to("numbers", &self::message(message))
            .unwrap();
    }
    nodes.wait_for_checks();
    let bad = nodes.wait_for_broker();
    let file = nodes.numbers(bad).unwrap();
    let good = file.snapshot();
    // This is in one of the messages in the middle.
    let end = good.iter().rposition(|byte| *byte != 0).unwrap();
    let place = SEGMENT_HEADER_LEN + (end - SEGMENT_HEADER_LEN) / 2;
    file.write_all_at(&[!good[place]], place as u64).unwrap();

    let mut numbers = Vec::new();
    let error = read_more(&mut client, &mut numbers).unwrap_err();
    assert!(is_end(&error), "{error:?}");
    assert!((1..10).contains(&numbers.len()), "{numbers:?}");
    let start = Instant::now();
    while numbers.last() != Some(&9) {
        nodes.wait(start);
        if let Err(error) = read_more(&mut nodes.client(), &mut numbers) {
            assert!(is_end(&error), "{error:?}");
        }
    }
    // The group may not know which ones it had confirmed.
    numbers.sort_unstable();
    numbers.dedup();
    assert_eq!(numbers, (0..10).collect::<Vec<_>>());
    assert_ne!(nodes.wait_for_broker(), bad);
    let is_good = || {
        let file = nodes.numbers(bad).map(|file| file.snapshot());
        file.is_some_and(|bytes| bytes[..=end] == good[..=end])
    };
    while !is_good() || !matches!(nodes.node(bad).here(), Here::Nothing) {
        nodes.wait(start);
    }
}

/// Changes something in the middle of a message, as a disk does it.
fn damage_message(nodes: &Nodes, at: usize, number: u64) {
    let file = nodes.numbers(at).unwrap();
    let bytes = file.snapshot();
    let number = [b"number ", &number.to_le_bytes()[..]].concat();
    let mut places = bytes.windows(number.len());
    let place = places.position(|bytes| *bytes == number).unwrap();
    file.write_all_at(&[!bytes[place]], place as u64).unwrap();
}

/// Publishes ten messages with numbers. Returns the node with the broker when all others have them, too.
fn publish_ten(nodes: &Nodes, client: &mut Client) -> usize {
    client.declare_stream("numbers").unwrap();
    // Then this file is not empty, and both copies of what is in it are there.
    for pattern in ["one", "two"] {
        client.bind_subject("numbers", pattern).unwrap();
    }
    for number in 0..10_u64 {
        let payload = &number.to_le_bytes();
        let message = PubBody {
            key: b"number ",
            ..message(payload)
        };
        client.publish_to("numbers", &message).unwrap();
    }
    let leader = nodes.wait_for_broker();
    let start = Instant::now();
    let content = |at| nodes.numbers(at).map(|file| file.snapshot());
    while !(0..3).all(|at| content(at) == content(leader)) {
        nodes.wait(start);
    }
    nodes.wait_for_checks();
    leader
}

type Errors = Arc<Mutex<Vec<StartError>>>;

/// How the nodes start their brokers, and why some of them did not start: their files were damaged.
fn with_errors() -> (Errors, Arc<Start<Disk, SystemClock>>) {
    let errors = Errors::default();
    let all_errors = Arc::clone(&errors);
    let start = move |files| {
        let result = start_broker(files);
        // Another node can also take over before the broker has started.
        let error = result.as_ref().err().filter(|error| error.is_damage);
        all_errors.lock().unwrap().extend(error.cloned());
        result
    };
    (errors, Arc::new(start))
}

/// Nobody has seen the damage before a broker starts with the file. If it is in a message, the node repairs that. Nobody can do that for
/// the file with the subjects, so the node needs all files of another one.
#[test]
fn a_node_with_damaged_files_gets_good_ones() {
    for needs_all in [false, true] {
        let (errors, start_with) = with_errors();
        let mut nodes = Nodes::new(3, start_with);
        let mut client = nodes.client();
        let good = publish_ten(&nodes, &mut client);
        let [damaged, gone] = [(good + 1) % 3, (good + 2) % 3];
        let start = Instant::now();
        let file = nodes.numbers(damaged).unwrap();
        if needs_all {
            let dir = nodes.disks[damaged].0.inner().existing_subdir("files");
            let bindings = dir.unwrap().unwrap().open("bindings.ckpt").unwrap();
            let bytes: Vec<u8> = bindings.snapshot().iter().map(|byte| !byte).collect();
            bindings.write_all_at(&bytes, 0).unwrap();
        } else {
            damage_message(&nodes, damaged, 0);
        }
        nodes.stop(gone).unwrap();

        let hand_over_until = |nodes: &Nodes, is_enough: &dyn Fn() -> bool| {
            while !is_enough() {
                nodes.wait(start);
                // The first time, that can be the one that is gone.
                let cluster = nodes.node(good).cluster();
                cluster.hand_over(Duration::from_millis(500));
            }
        };
        hand_over_until(&nodes, &|| !errors.lock().unwrap().is_empty());
        let reason = errors.lock().unwrap().remove(0).reason;
        assert!(reason.contains("damaged"), "{reason}");
        let mut client = nodes.client();
        assert_eq!(nodes.wait_for_broker(), good);
        assert_eq!(read_numbers(&mut client), (0..10).collect::<Vec<_>>());

        let is_good = |nodes: &Nodes| matches!(nodes.node(damaged).here(), Here::Nothing);
        if needs_all {
            let files = |nodes: &Nodes| nodes.node(damaged).cluster().status().figures.files;
            while files(&nodes).map_or(true, |it| it.is_in_repair) {
                nodes.wait(start);
            }
            // Nobody could repair them. If the node leads once more, somebody has to look at them again.
            let version = |nodes: &Nodes| files(nodes).map(|it| it.version);
            let before = version(&nodes);
            hand_over_until(&nodes, &|| version(&nodes) != before);
            // It keeps its files until enough others have some.
            std::thread::sleep(Duration::from_secs(1));
            assert!(!is_good(&nodes));
            nodes.start(gone);
        }
        let content = |at| nodes.numbers(at).map(|file| file.snapshot());
        while content(damaged) != content(good) || !is_good(&nodes) {
            nodes.wait(start);
        }
        let now = nodes.numbers(damaged).unwrap();
        assert_eq!(Arc::ptr_eq(&file, &now), !needs_all);
        // Otherwise, that one could lead as well.
        if needs_all {
            nodes.stop(gone).unwrap();
        }
        let leads = || matches!(nodes.node(damaged).here(), Here::Broker(_));
        hand_over_until(&nodes, &leads);
        let mut client = nodes.client();
        let last = &10_u64.to_le_bytes();
        client.publish_to("numbers", &message(last)).unwrap();
        // It may not know how far the group had got.
        assert!(read_numbers(&mut client).ends_with(&[10]));
        assert_eq!(*errors.lock().unwrap(), []);
    }
}

/// One of three is gone, and the two others have damaged files, but not at the same place. No broker can start with these files. But each
/// node has good bytes for the other one.
#[test]
fn nodes_with_different_damage_help_each_other() {
    let (errors, start_with) = with_errors();
    let mut nodes = Nodes::new(3, start_with);
    let mut client = nodes.client();
    let first = publish_ten(&nodes, &mut client);
    let [second, gone] = [(first + 1) % 3, (first + 2) % 3];
    nodes.stop(gone).unwrap();
    damage_message(&nodes, second, 7);
    damage_message(&nodes, first, 2);

    let mut numbers = Vec::new();
    let start = Instant::now();
    // The first broker finds something in the middle, so its clients lose it.
    while numbers.last() != Some(&9) {
        nodes.wait(start);
        if let Err(error) = read_more(&mut nodes.client(), &mut numbers) {
            assert!(is_end(&error), "{error:?}");
        }
    }
    // The group may not know which ones it had confirmed.
    numbers.sort_unstable();
    numbers.dedup();
    assert_eq!(numbers, (0..10).collect::<Vec<_>>());
    let content = |at| nodes.numbers(at).map(|file| file.snapshot());
    while content(first) != content(second) {
        nodes.wait(start);
    }
    for error in &*errors.lock().unwrap() {
        assert!(error.reason.contains("damaged"), "{error:?}");
    }
}

/// An operator can change some settings while the node runs, whether its broker is there at that moment or not.
#[test]
fn a_change_counts_for_the_broker_that_runs_and_for_later_ones() {
    let nodes = Nodes::new(1, Arc::new(start_broker));
    let (seen, all_seen) = std::sync::mpsc::channel();
    let adjust = |name: &'static str| {
        let seen = seen.clone();
        nodes.node(0).adjust(Arc::new(move |broker| {
            // It has to be a running one.
            let is_healthy = broker.with(|engine| engine.is_healthy());
            seen.send((name, is_healthy.unwrap_or(false))).unwrap();
        }));
    };
    // Whether the first broker is there already or not.
    adjust("first");
    assert_eq!(all_seen.recv_timeout(PATIENCE), Ok(("first", true)));
    nodes.wait_for_broker();
    adjust("second");
    assert_eq!(all_seen.try_recv(), Ok(("second", true)));
    // Another one starts soon, because there is no other node.
    nodes.node(0).cluster().stop_leading();
    assert_eq!(all_seen.recv_timeout(PATIENCE), Ok(("second", true)));
    nodes.wait_for_broker();
    assert!(all_seen.try_recv().is_err());
}

/// Its log would refuse all messages when its files are closed. But that is only said to those who look into the broker's log.
#[test]
fn clients_only_hear_that_the_connection_has_ended() {
    let nodes = Nodes::new(3, Arc::new(start_broker));
    for _ in 0..3 {
        let leader = nodes.wait_for_broker();
        let mut consumer = nodes.client();
        consumer.subscribe("group").unwrap();
        std::thread::scope(|threads| {
            let producers = [(); 4].map(|()| {
                let mut client = nodes.client();
                threads.spawn(move || loop {
                    if let Err(error) = client.produce(&message(b"message")) {
                        break error;
                    }
                })
            });
            let consumer = threads.spawn(move || loop {
                // It has seen all of them soon, and waits for more.
                match consumer.fetch_batch(100, 1 << 20, Duration::from_secs(20), false) {
                    Ok(fetched) => {
                        for message in fetched.messages {
                            if let Err(error) = consumer.ack(message.offset, message.generation) {
                                return error;
                            }
                        }
                    }
                    Err(error) => return error,
                }
            });
            std::thread::sleep(Duration::from_millis(50));
            nodes.node(leader).cluster().stop_leading();
            for thread in producers.into_iter().chain([consumer]) {
                let error = thread.join().unwrap();
                assert!(is_end(&error), "{error:?}");
            }
        });
        let start = Instant::now();
        while matches!(nodes.node(leader).here(), Here::Broker(_)) {
            assert!(start.elapsed() < PATIENCE);
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// A broker with many messages can need minutes to start. Whoever looks whether the node is stuck must not restart it because of that.
#[test]
fn a_start_can_take_long() {
    let disk = InMemoryFs::new();
    let nodes = BTreeMap::from([(1, free_addr().to_string())]);
    let listener = TcpListener::bind(nodes[&1].as_str()).unwrap();
    let clock = Arc::new(ManualClock::new());
    let cluster = Cluster::start(&disk, Arc::clone(&clock), settings(1, &nodes, 0), listener);
    let node = ClusterBroker::new(cluster.unwrap());
    let start = |files: ReplicatedFs<InMemoryFs>| {
        while files.sync_dir().is_ok() {
            std::thread::sleep(Duration::from_millis(1));
        }
        Err(other_error("the files are closed"))
    };
    let progress = LivenessBeacon::new(0);
    let is_stopped = AtomicBool::new(false);
    let service = Service {
        listener: &TcpListener::bind("127.0.0.1:0").unwrap(),
        clients: &Clients::new(1),
        clock: &clock,
        progress: &progress,
        start: Arc::new(start),
        is_stopped: &is_stopped,
        stop_time: None,
    };
    std::thread::scope(|threads| {
        let run = threads.spawn(|| node.run(&service));
        let begin = Instant::now();
        let mut is_marked = false;
        while begin.elapsed() < PATIENCE && !is_marked {
            std::thread::sleep(Duration::from_millis(5));
            if matches!(node.here(), Here::Starting) {
                clock.advance_millis(3_600_000);
                std::thread::sleep(4 * LOOK_TIME);
                is_marked = progress.since_progress_nanos(clock.now_monotonic_nanos()) == 0;
            }
        }
        let is_starting = matches!(node.here(), Here::Starting);
        is_stopped.store(true, Ordering::SeqCst);
        assert_eq!(run.join().unwrap(), Ok(()));
        assert!(is_marked && is_starting);
    });
}
