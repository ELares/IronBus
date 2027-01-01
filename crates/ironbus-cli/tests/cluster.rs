// SPDX-License-Identifier: MIT OR Apache-2.0
//! Real brokers that are a cluster (`ironbus serve --cluster-id`), each a process with a directory of its own (#1378).
#![cfg(unix)]

mod broker;
mod commands;

use broker::{free_port, http_get, ironbus, message, random, refused, Broker, PATIENCE};
use commands::files;
use ironbus_client::proto::{PubBody, PubDedup};
use ironbus_client::{Client, ClientConfig, ClientError};
use std::io::ErrorKind;
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Its token is `token-of-ops`.
const USERS: &str = r#"
[[identity]]
name = "ops"
scopes = ["publish", "subscribe", "admin"]
token_hashes = ["f5b8221f952b0fd34964e3812afb5758afe04d8a8dc6d2b4ddec17fa40dd6200"]
"#;

/// The brokers of a cluster, and what they need to start again.
struct Cluster {
    /// `None` while a broker is gone. First in this list, so that they end before their directories go.
    running: Vec<Option<(Broker, String)>>,
    dir: tempfile::TempDir,
    /// Where clients reach them.
    ports: Vec<u16>,
    /// What all of them get.
    flags: Vec<String>,
}

impl Drop for Cluster {
    /// If a test has failed, what the brokers say is the best hint.
    fn drop(&mut self) {
        if std::thread::panicking() {
            for (at, running) in self.running.iter().enumerate() {
                let log = running.iter().flat_map(|(broker, _)| broker.log.try_iter());
                let log: Vec<_> = log.collect();
                eprintln!("node {}:\n{}", at + 1, log.join("\n"));
            }
        }
    }
}

impl Cluster {
    /// Starts this many brokers, which have to be there together at the first time.
    fn start(count: usize, flags: &[&str]) -> Cluster {
        let mut cluster = Cluster::new(count, flags);
        (0..count).for_each(|at| cluster.start_again(at));
        cluster
    }

    /// None of them is running yet, or has a data directory.
    fn new(count: usize, flags: &[&str]) -> Cluster {
        let peers = (1..=count).flat_map(|node| {
            let peer = format!("{node}=127.0.0.1:{}", free_port());
            ["--cluster-peer".to_owned(), peer]
        });
        Cluster {
            running: (0..count).map(|_| None).collect(),
            dir: tempfile::tempdir().unwrap(),
            ports: (0..count).map(|_| free_port()).collect(),
            flags: peers.chain(flags.iter().map(ToString::to_string)).collect(),
        }
    }

    /// Starts the broker with this place in the lists. Its number is one more.
    fn start_again(&mut self, at: usize) {
        self.start_with(at, &[]);
    }

    /// Starts it with some more flags than usual.
    fn start_with(&mut self, at: usize, more: &[&str]) {
        let addr = format!("127.0.0.1:{}", self.ports[at]);
        let node = (at + 1).to_string();
        let mut flags = vec!["--addr", &addr, "--cluster-id", &node];
        flags.extend(self.flags.iter().map(String::as_str));
        flags.extend(more);
        let started = Broker::start_with_health(&self.data(at), &flags);
        self.running[at] = Some(started);
    }

    /// Starts a new cluster with a backup of what is in the directory `data`. The broker with this place gets it first.
    fn begin_with(&mut self, data: &Path, at: usize) {
        let (data, own) = (data.display(), self.data(at));
        let backup = self.dir.path().join("backup");
        let (backup, node) = (backup.display(), at + 1);
        let restore = format!(
            "restore --from {backup} --data-dir {} --cluster-id {node} --force",
            own.display()
        );
        for command in [format!("backup --data-dir {data} --out {backup}"), restore] {
            let (code, out, err) = self.run(&command);
            assert_eq!(code, Some(0), "{command}: {out} {err}");
        }
        (0..self.running.len()).for_each(|at| self.start_again(at));
        assert_eq!(self.wait_for_leader(), at);
        self.wait_until_all_is_well();
    }

    /// Waits until all brokers that are running say that nothing is wrong.
    fn wait_until_all_is_well(&self) {
        for (_, health) in self.running.iter().flatten() {
            self.wait_for(&format!("server check --health-addr {health}"), 0, "");
        }
    }

    fn data(&self, at: usize) -> PathBuf {
        self.dir.path().join(format!("node-{}", at + 1))
    }

    /// All addresses for clients, as a command takes them.
    fn addresses(&self) -> String {
        let addresses = self.ports.iter().map(|port| format!("127.0.0.1:{port}"));
        addresses.collect::<Vec<_>>().join(",")
    }

    fn client(&self) -> Client {
        client(&self.addresses())
    }

    /// Waits until one of them serves clients, and returns its place.
    fn wait_for_leader(&self) -> usize {
        let start = Instant::now();
        loop {
            let leads = |running: &Option<(Broker, String)>| {
                running.as_ref().is_some_and(|(_, health)| {
                    let (_, metrics) = http_get(health, "/metrics");
                    metrics.contains("\nironbus_cluster_leads 1\n")
                })
            };
            if let Some(at) = self.running.iter().position(leads) {
                return at;
            }
            assert!(start.elapsed() < PATIENCE, "nobody leads");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Ends a broker like a crash does.
    fn kill(&mut self, at: usize) {
        self.running[at] = None;
    }

    /// Stops a broker as an operator does, and returns its log.
    fn stop(&mut self, at: usize) -> Vec<String> {
        let log = self.running[at].take().unwrap().0.stop();
        let says = |text| log.iter().any(|event| event.contains(text));
        assert!(says("the broker stops"), "{log:?}");
        assert!(says("the broker has stopped"), "{log:?}");
        log
    }

    /// Waits until this number is not 0 any more in the metrics of a broker.
    fn wait_for_metric(&self, at: usize, name: &str) {
        let (_, health) = self.running[at].as_ref().unwrap();
        let start = Instant::now();
        loop {
            let (_, metrics) = http_get(health, "/metrics");
            let mut lines = metrics.lines().filter_map(|line| line.split_once(' '));
            if lines.any(|(found, number)| found == name && number != "0") {
                return;
            }
            assert!(start.elapsed() < PATIENCE, "{name}: {metrics}");
        }
    }

    /// Waits until a broker has looked for damage in all its files. It does that after its start, and not again for a day.
    fn wait_for_check(&self, at: usize) {
        self.wait_for_metric(at, "ironbus_cluster_last_check_timestamp_seconds");
    }

    /// Where a broker has the messages of the default stream.
    fn messages(&self, at: usize) -> PathBuf {
        self.data(at).join("files/seg-0000000000000000.log")
    }

    /// Changes one bit of one of these messages.
    fn damage(&self, at: usize, text: &[u8]) {
        let path = self.messages(at);
        let bytes = std::fs::read(&path).unwrap();
        let place = bytes.windows(text.len()).position(|found| found == text);
        let place = place.unwrap();
        // The broker may be running.
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.write_all_at(&[bytes[place] ^ 1], place as u64)
            .unwrap();
    }

    /// Runs a command again and again, until it ends with this exit code and prints this text.
    fn wait_for(&self, command: &str, code: i32, text: &str) {
        let start = Instant::now();
        loop {
            let (got, out, err) = self.run(command);
            if got == Some(code) && out.contains(text) {
                return;
            }
            assert!(start.elapsed() < PATIENCE, "{command}: {got:?} {out} {err}");
        }
    }

    /// Runs a command, and returns its exit code, what it prints, and what it complains about.
    fn run(&self, command: &str) -> (Option<i32>, String, String) {
        ironbus(
            self.dir.path(),
            &self.dir.path().join("contexts.toml"),
            command,
        )
    }
}

/// Connects to the broker of the cluster that leads. If no broker is there at all, a client does not wait for one, so this tries it again.
fn client(addresses: &str) -> Client {
    let config = ClientConfig {
        connect_timeout: Some(PATIENCE),
        read_timeout: Some(PATIENCE),
        ..ClientConfig::default()
    };
    let addresses = ironbus_client::resolve(addresses).unwrap();
    let start = Instant::now();
    loop {
        match Client::connect_with(&addresses[..], &config) {
            Err(ClientError::Io(error))
                if error.kind() == ErrorKind::ConnectionRefused && start.elapsed() < PATIENCE =>
            {
                std::thread::sleep(Duration::from_millis(20));
            }
            client => return client.unwrap(),
        }
    }
}

/// Publishes numbers to `stream` until `is_over` is set, whatever happens to the brokers. Returns those that were confirmed, and
/// `count` says how many there are.
fn publish_numbers(
    addresses: &str,
    stream: &str,
    count: &AtomicUsize,
    is_over: &AtomicBool,
) -> Vec<u32> {
    let mut client = client(addresses);
    let mut confirmed = Vec::new();
    for number in 0.. {
        if is_over.load(Ordering::SeqCst) {
            break;
        }
        let bytes = number.to_string();
        let body = message(bytes.as_bytes());
        let answer = if stream.is_empty() {
            client.produce(&body)
        } else {
            client.publish_to(stream, &body)
        };
        match answer {
            Ok(_) => {
                confirmed.push(number);
                count.store(confirmed.len(), Ordering::SeqCst);
            }
            // It is not known whether the message is there.
            Err(ClientError::Io(_) | ClientError::Closed) => client = self::client(addresses),
            Err(error) => panic!("{stream}: {error:?}"),
        }
    }
    confirmed
}

/// Waits until each of the producers has got some more confirmations.
fn wait_for_more(counts: &[AtomicUsize]) {
    let start = Instant::now();
    for count in counts {
        let enough = count.load(Ordering::SeqCst) + 20;
        while count.load(Ordering::SeqCst) < enough {
            assert!(start.elapsed() < PATIENCE, "a producer does not go on");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// The numbers that the group "reader" gets of a stream, and confirms.
fn read_numbers(client: &mut Client, stream: &str) -> Vec<u32> {
    read_as("reader", client, stream)
}

/// The numbers that a group gets of a stream, and confirms.
fn read_as(group: &str, client: &mut Client, stream: &str) -> Vec<u32> {
    let mut numbers = Vec::new();
    read_more(group, client, stream, &mut numbers).unwrap();
    numbers
}

fn read_more(
    group: &str,
    client: &mut Client,
    stream: &str,
    numbers: &mut Vec<u32>,
) -> Result<(), ClientError> {
    client.subscribe_to(stream, group)?;
    loop {
        let messages = client.fetch(500)?.messages;
        if messages.is_empty() {
            return Ok(());
        }
        for message in messages {
            let text = String::from_utf8(message.payload).unwrap();
            numbers.push(text.parse().unwrap());
            assert!(client.ack(message.offset, message.generation)?);
        }
    }
}

/// Only the broker that serves the clients copies messages from another one. If it is gone, the next one goes on with that.
#[test]
fn a_cluster_goes_on_with_its_links() {
    let data = tempfile::tempdir().unwrap();
    let source = Broker::start(data.path(), &[]);
    let mut cluster = Cluster::new(3, &[]);
    let path = cluster.dir.path().join("links.toml");
    let text = format!(
        "[[link]]\nname = \"site\"\nstreams = [\"orders\"]\nfrom = {{ addr = \"{}\" }}\nto = {{ addr = \"{}\" }}\n",
        source.addr(),
        cluster.addresses()
    );
    std::fs::write(&path, text).unwrap();
    let path = path.to_str().unwrap().to_owned();
    cluster.flags.extend(["--links-file".to_owned(), path]);
    (0..3).for_each(|at| cluster.start_again(at));

    let is_over = AtomicBool::new(false);
    let count = AtomicUsize::new(0);
    let published = std::thread::scope(|threads| {
        let (addr, count, is_over) = (source.addr(), &count, &is_over);
        let producer = threads.spawn(move || publish_numbers(addr, "orders", count, is_over));
        let crashes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for _ in 0..2 {
                wait_for_copy(&cluster, count);
                let leader = cluster.wait_for_leader();
                cluster.kill(leader);
                assert_ne!(cluster.wait_for_leader(), leader);
                cluster.start_again(leader);
            }
        }));
        is_over.store(true, Ordering::SeqCst);
        let published = producer.join().unwrap();
        crashes.unwrap();
        published
    });
    wait_for_copy(&cluster, &count);
    let copied = read_numbers(&mut cluster.client(), "orders");
    assert_eq!(copied, published);

    let leader = cluster.wait_for_leader();
    for (at, running) in cluster.running.iter().enumerate() {
        let (_, metrics) = http_get(&running.as_ref().unwrap().1, "/metrics");
        let is_up = metrics.contains("\nironbus_link_up{link=\"site\",stream=\"orders\"} 1\n");
        assert_eq!(is_up, at == leader);
        assert_eq!(metrics.contains("ironbus_link_"), at == leader);
    }
}

/// Waits until the copy in the cluster has all messages that the source has now.
fn wait_for_copy(cluster: &Cluster, count: &AtomicUsize) {
    let start = Instant::now();
    let there = count.load(Ordering::SeqCst) as u64;
    let mut client = cluster.client();
    while client.stream_info("orders").unwrap().head < there {
        assert!(start.elapsed() < PATIENCE, "messages are missing");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The broker that leads is killed, and comes back, again and again.
#[test]
fn nothing_that_was_confirmed_is_lost_when_brokers_crash() {
    let mut cluster = Cluster::start(3, &[]);
    cluster.client().declare_stream("orders").unwrap();
    let addresses = cluster.addresses();
    let is_over = AtomicBool::new(false);
    let counts = [AtomicUsize::new(0), AtomicUsize::new(0)];
    let mut confirmed = std::thread::scope(|threads| {
        let producers = [("", &counts[0]), ("orders", &counts[1])].map(|(stream, count)| {
            let (addresses, is_over) = (&addresses, &is_over);
            threads.spawn(move || publish_numbers(addresses, stream, count, is_over))
        });
        let crashes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for _ in 0..3 {
                wait_for_more(&counts);
                let leader = cluster.wait_for_leader();
                cluster.kill(leader);
                assert_ne!(cluster.wait_for_leader(), leader);
                cluster.start_again(leader);
            }
            wait_for_more(&counts);
        }));
        is_over.store(true, Ordering::SeqCst);
        let confirmed = producers.map(|producer| producer.join().unwrap());
        crashes.unwrap();
        confirmed
    });
    let mut client = cluster.client();
    for (stream, confirmed) in ["", "orders"].into_iter().zip(&mut confirmed) {
        let stored = read_numbers(&mut client, stream);
        assert!(
            stored.windows(2).all(|pair| pair[0] < pair[1]),
            "{stored:?}"
        );
        confirmed.retain(|number| stored.binary_search(number).is_err());
        assert_eq!(*confirmed, [], "{stream}");
    }
}

/// Not only the messages are there, but also who has confirmed them, open transactions, subjects, and what was published twice.
#[test]
fn the_next_broker_goes_on_where_the_last_one_has_stopped() {
    let mut cluster = Cluster::start(3, &[]);
    let mut client = cluster.client();
    client.declare_stream("orders").unwrap();
    client.bind_subject("orders", "orders.*").unwrap();
    client.declare_partitioned_stream("parts", 2).unwrap();
    client.declare_priority_stream("levels", 2).unwrap();
    client
        .publish_subject("orders.new", &message(b"0"))
        .unwrap();
    let numbered = PubBody {
        dedup: Some(PubDedup {
            producer_id: b"shop",
            epoch: 0,
            msg_id: b"",
            seq: Some(0),
        }),
        ..message(b"1")
    };
    client.publish_to_dedup("orders", &numbered).unwrap();
    let transaction = client.prepare("orders", &message(b"2")).unwrap();
    client.publish_to("parts", &message(b"3")).unwrap();
    client
        .publish_to_with_priority("levels", 1, &message(b"4"))
        .unwrap();
    client.subscribe_to("orders", "reader").unwrap();
    let first = client.fetch(1).unwrap().messages.remove(0);
    assert!(client.ack(first.offset, first.generation).unwrap());

    let leader = cluster.wait_for_leader();
    cluster.stop(leader);
    let mut client = cluster.client();
    assert_ne!(cluster.wait_for_leader(), leader);
    let again = client.publish_to_dedup("orders", &numbered).unwrap();
    assert!(again.duplicate, "{again:?}");
    client.commit(&transaction).unwrap();
    client
        .publish_subject("orders.old", &message(b"5"))
        .unwrap();
    assert_eq!(read_numbers(&mut client, "orders"), [1, 2, 5]);
    assert_eq!(read_numbers(&mut client, "levels"), [4]);
    let mut parts = Vec::new();
    for part in 0..2 {
        client.subscribe_to_partition("parts", part, "all").unwrap();
        parts.extend(client.fetch(10).unwrap().messages);
    }
    assert_eq!(parts.len(), 1);
}

/// A computer can stand still for a while, for example because it is moved to another host. Its broker does not notice that it has
/// lost the lead meanwhile, and must not confirm anything any more.
#[test]
fn a_broker_that_stands_still_is_replaced() {
    let mut cluster = Cluster::start(3, &[]);
    let leader = cluster.wait_for_leader();
    let mut old_client = cluster.client();
    old_client.produce(&message(b"0")).unwrap();
    let (broker, health) = cluster.running[leader].take().unwrap();
    broker.signal(libc::SIGSTOP);
    std::thread::sleep(Duration::from_millis(200));
    let too_late = std::thread::spawn(move || old_client.produce(&message(b"1")));
    let next = cluster.wait_for_leader();
    let mut client = client(&format!("127.0.0.1:{}", cluster.ports[next]));
    client.produce(&message(b"2")).unwrap();

    broker.signal(libc::SIGCONT);
    let answer = too_late.join().unwrap();
    let is_end = matches!(answer, Err(ClientError::Io(_) | ClientError::Closed));
    assert!(is_end, "{answer:?}");
    let follows = format!("ready: node {} of the cluster leads", next + 1);
    let start = Instant::now();
    loop {
        let (_, text) = http_get(&health, "/readyz");
        if text == follows {
            break;
        }
        assert!(start.elapsed() < PATIENCE, "{text}");
        std::thread::sleep(Duration::from_millis(20));
    }
    client.produce(&message(b"3")).unwrap();
    assert_eq!(read_numbers(&mut client, ""), [0, 2, 3]);
}

/// Every broker says how the cluster is, and a command finds the one that leads. Here, the brokers and the clients have to prove who
/// they are, as on a network.
#[test]
fn commands_can_ask_every_broker() {
    let secrets = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| {
        let path = secrets.path().join(name);
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, PermissionsExt::from_mode(0o600)).unwrap();
        path.into_os_string().into_string().unwrap()
    };
    let users = write("users.toml", USERS);
    let secret = write(
        "secret",
        "a secret with more than 32 bytes, the same for all of them",
    );
    let token = write("token", "token-of-ops");
    let flags = [
        "--auth-config",
        &users,
        "--cluster-secret-file",
        &secret,
        "--enable-admin",
    ];
    let mut cluster = Cluster::start(3, &flags);
    let leader = cluster.wait_for_leader();
    let follower = (leader + 1) % 3;
    let addr = |at: usize| format!("--addr 127.0.0.1:{}", cluster.ports[at]);
    let run = |code: i32, command: &str| {
        let (got, out, err) = cluster.run(command);
        assert_eq!(got, Some(code), "{command}: {out} {err}");
        out + &err
    };
    let login = format!("--token-file {token}");
    let refusal = run(70, &format!("pub {} message", addr(follower)));
    assert!(refusal.contains("Authorization Violation"), "{refusal}");
    run(0, &format!("pub {} {login} message", addr(follower)));
    let all = cluster.addresses();
    let received = run(0, &format!("sub --addr {all} {login} --ack"));
    assert!(received.contains("payload=message"), "{received}");
    for (addr, expected) in [
        (addr(follower), "created stream \"jobs\" with 2 partitions"),
        (
            addr(leader),
            "stream \"jobs\" with 2 partitions already exists",
        ),
    ] {
        let said = run(
            0,
            &format!("stream create jobs --partitions 2 {addr} {login}"),
        );
        assert!(said.contains(expected), "{said}");
    }

    let health = |at: usize| {
        let (_, health) = cluster.running[at].as_ref().unwrap();
        format!("--health-addr {health}")
    };
    let (leads, follows) = (health(leader), health(follower));
    for check in [&leads, &follows] {
        // The others are ready when they know that they have everything, which takes a moment.
        cluster.wait_for(&format!("server check {check}"), 0, "");
    }
    let elsewhere = format!("the broker runs on node {} of the cluster", leader + 1);
    for command in ["report streams", "report recovery", "top --once", "admin"] {
        run(0, &format!("{command} {leads}"));
        let text = run(5, &format!("{command} {follows}"));
        assert!(text.contains(&elsewhere), "{command}: {text}");
    }
    cluster.kill(follower);
    let missing = format!("there is no connection to node {} of the", follower + 1);
    cluster.wait_for(&format!("server check {leads}"), 3, &missing);
}

/// The other two go on without it. Then an operator says that it is a new one, and after that it counts like the others.
#[test]
fn a_broker_that_has_lost_its_disk_gets_everything_from_the_others() {
    let mut cluster = Cluster::start(3, &[]);
    let leader = cluster.wait_for_leader();
    let mut client = cluster.client();
    for number in 0..100_u32 {
        let text = number.to_string();
        client.produce(&message(text.as_bytes())).unwrap();
    }
    let lost = (leader + 1) % 3;
    cluster.kill(lost);
    let old = cluster.dir.path().join("old");
    std::fs::rename(cluster.data(lost), old).unwrap();

    // It could be that the disk is only not there at the moment.
    let check = |cluster: &Cluster| {
        let (_, health) = cluster.running[lost].as_ref().unwrap();
        format!("server check --health-addr {health}")
    };
    cluster.start_again(lost);
    cluster.wait_for(&check(&cluster), 3, "the log says which are missing");
    let start = Instant::now();
    let hint = "start it with --cluster-join";
    let (broker, _) = cluster.running[lost].as_ref().unwrap();
    while !broker.log.recv_timeout(PATIENCE).unwrap().contains(hint) {
        assert!(start.elapsed() < PATIENCE);
    }
    cluster.stop(lost);

    cluster.start_with(lost, &["--cluster-join"]);
    cluster.wait_for(&check(&cluster), 0, "");
    cluster.stop(lost);
    let data = cluster.data(lost).display().to_string();
    let (code, records, err) = cluster.run(&format!("dump --data-dir {data}"));
    assert_eq!(code, Some(0), "{err}");
    let count = records.lines().filter(|line| line.contains("offset="));
    assert_eq!(count.count(), 100, "{records}");

    cluster.start_again(lost);
    cluster.wait_for(&check(&cluster), 0, "");
    cluster.kill(leader);
    let mut client = cluster.client();
    client.produce(&message(b"100")).unwrap();
    let numbers: Vec<u32> = (0..=100).collect();
    assert_eq!(read_numbers(&mut client, ""), numbers);
}

/// Two of three have the same damaged message. While the third one starts again, they wait for it instead of going on without this message.
/// Then they get its files, so nobody needs it any more. Only if there is no good file left, one of them goes on with what there is.
#[test]
fn a_broker_with_damaged_files_gets_good_ones() {
    let flags = ["--compression", "none", "--damaged-segments", "accept"];
    let mut cluster = Cluster::start(3, &flags);
    let mut client = cluster.client();
    let mut numbers: Vec<u32> = (1_000_000..1_000_010).collect();
    for number in &numbers {
        let text = number.to_string();
        client.produce(&message(text.as_bytes())).unwrap();
    }
    let good = cluster.wait_for_leader();
    let others = [(good + 1) % 3, (good + 2) % 3];
    cluster.wait_until_all_is_well();
    for at in others {
        cluster.wait_for_check(at);
        cluster.damage(at, b"1000003");
    }
    // They do not know it yet.
    cluster.wait_until_all_is_well();

    cluster.stop(good);
    // Each of them is asked to serve the clients, and finds out. Otherwise, one of them could go on with its old damage.
    for at in others {
        let (_, health) = cluster.running[at].as_ref().unwrap();
        let check = format!("server check --health-addr {health}");
        cluster.wait_for(&check, 3, "damaged");
    }
    cluster.start_again(good);
    assert_eq!(read_as("first", &mut cluster.client(), ""), numbers);
    assert_eq!(cluster.wait_for_leader(), good);
    cluster.wait_until_all_is_well();
    cluster.kill(good);
    assert_eq!(read_as("second", &mut cluster.client(), ""), numbers);

    for at in others {
        cluster.stop(at);
        cluster.damage(at, b"1000007");
    }
    for at in others {
        cluster.start_again(at);
    }
    numbers.remove(7);
    assert_eq!(read_as("third", &mut cluster.client(), ""), numbers);
}

/// The disk of a broker that does not serve the clients damages a message. The broker finds that by itself, and gets the good bytes from
/// another one.
#[test]
fn a_broker_looks_for_damage() {
    let mut cluster = Cluster::start(3, &["--compression", "none"]);
    let mut client = cluster.client();
    for number in 1_000_000..1_000_010 {
        let text = number.to_string();
        client.produce(&message(text.as_bytes())).unwrap();
    }
    let leader = cluster.wait_for_leader();
    let bad = (leader + 1) % 3;
    cluster.wait_until_all_is_well();
    cluster.stop(bad);
    cluster.damage(bad, b"1000003");
    let messages = |cluster: &Cluster, at| std::fs::read(cluster.messages(at)).unwrap();
    assert!(messages(&cluster, bad) != messages(&cluster, leader));

    cluster.start_again(bad);
    cluster.wait_for_metric(bad, "ironbus_cluster_repairs_total");
    cluster.wait_for_check(bad);
    assert!(messages(&cluster, bad) == messages(&cluster, leader));
    cluster.wait_until_all_is_well();
    let log = cluster.stop(bad).join("\n");
    assert!(
        log.contains("replaced by the good ones of another node"),
        "{log}"
    );
}

/// Its disk damages a message while it serves the clients. Whoever reads that gets it from another broker, and so does the first one.
#[test]
fn a_broker_hands_over_when_it_finds_damage() {
    let mut cluster = Cluster::start(3, &["--compression", "none"]);
    let mut client = cluster.client();
    let numbers: Vec<u32> = (1_000_000..1_000_010).collect();
    for number in &numbers {
        let text = number.to_string();
        client.produce(&message(text.as_bytes())).unwrap();
    }
    let bad = cluster.wait_for_leader();
    cluster.wait_until_all_is_well();
    cluster.wait_for_check(bad);
    cluster.damage(bad, b"1000003");
    let mut got = Vec::new();
    let start = Instant::now();
    while got.last() != numbers.last() {
        assert!(start.elapsed() < PATIENCE, "{got:?}");
        // The first client loses its connection.
        let _ = read_more("reader", &mut client, "", &mut got);
        client = cluster.client();
    }
    got.sort_unstable();
    got.dedup();
    assert_eq!(got, numbers);

    // It gets good files.
    cluster.wait_until_all_is_well();
    let other = cluster.wait_for_leader();
    assert_ne!(other, bad);
    let log = cluster.stop(bad).join("\n");
    assert!(log.contains("are damaged, so its broker ends"), "{log}");
    let messages = |at| std::fs::read(cluster.messages(at)).unwrap();
    assert!(messages(bad) == messages(other));
}

/// As in Kubernetes, where nobody adds the flag for one start: all have it from the beginning, and each time.
#[test]
fn brokers_can_always_have_the_flag_for_new_ones() {
    let mut cluster = Cluster::start(3, &["--cluster-join"]);
    cluster.client().produce(&message(b"0")).unwrap();
    cluster.wait_until_all_is_well();

    let lost = cluster.wait_for_leader();
    cluster.kill(lost);
    std::fs::remove_dir_all(cluster.data(lost)).unwrap();
    cluster.start_again(lost);
    cluster.wait_until_all_is_well();

    // Now, the new one is needed.
    let other = (lost + 1) % 3;
    cluster.stop(other);
    let mut client = cluster.client();
    client.produce(&message(b"1")).unwrap();
    assert_eq!(read_numbers(&mut client, ""), [0, 1]);
    cluster.start_again(other);
    cluster.wait_until_all_is_well();
}

/// It begins with one broker. Two more come while a client publishes, and then it goes on without the first one.
#[test]
fn a_cluster_can_get_more_brokers() {
    let mut cluster = Cluster::new(3, &[]);
    let new_ones = cluster.flags.split_off(2);
    cluster.start_again(0);
    let addresses = cluster.addresses();
    let (counts, is_over) = ([AtomicUsize::new(0)], AtomicBool::new(false));
    let mut confirmed = std::thread::scope(|threads| {
        let producer = threads.spawn(|| publish_numbers(&addresses, "", &counts[0], &is_over));
        let changes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            wait_for_more(&counts);
            // It has to know where they are.
            cluster.stop(0);
            cluster.flags.extend(new_ones);
            cluster.start_again(0);
            for at in 1..3 {
                cluster.start_with(at, &["--cluster-join"]);
            }
            cluster.wait_until_all_is_well();
            wait_for_more(&counts);
            cluster.kill(0);
            wait_for_more(&counts);
        }));
        is_over.store(true, Ordering::SeqCst);
        let confirmed = producer.join().unwrap();
        changes.unwrap();
        confirmed
    });
    assert_ne!(cluster.wait_for_leader(), 0);
    let stored = read_numbers(&mut cluster.client(), "");
    confirmed.retain(|number| !stored.contains(number));
    assert_eq!(confirmed, []);
}

/// One of three goes while a client publishes, and comes back later. Nobody has to start the others again for that.
#[test]
fn a_broker_can_be_removed() {
    let mut cluster = Cluster::start(3, &[]);
    let addresses = cluster.addresses();
    let (counts, is_over) = ([AtomicUsize::new(0)], AtomicBool::new(false));
    let mut confirmed = std::thread::scope(|threads| {
        let producer = threads.spawn(|| publish_numbers(&addresses, "", &counts[0], &is_over));
        let changes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            wait_for_more(&counts);
            let leader = cluster.wait_for_leader();
            let other = (leader + 1) % 3;
            let [stays, goes] = [leader, other].map(|at| {
                let command = format!("cluster remove {} --addr {addresses}", at + 1);
                cluster.run(&command)
            });
            assert_eq!(stays.0, Some(1), "{stays:?}");
            let reason = "serves the clients at the moment. Start it again";
            assert!(stays.2.contains(reason), "{stays:?}");
            assert_eq!(goes.0, Some(0), "{goes:?}");
            let text = format!("broker {} does not belong to the cluster now", other + 1);
            assert!(goes.1.contains(&text), "{goes:?}");

            // It may only hear of it when it connects to the others again.
            let (_, health) = cluster.running[other].as_ref().unwrap();
            let check = format!("server check --health-addr {health}");
            let text = format!("node {} was removed from the cluster", other + 1);
            cluster.wait_for(&check, 3, &text);
            let log = cluster.stop(other).join("\n");
            assert!(log.contains(&text), "{log}");
            std::fs::remove_dir_all(cluster.data(other)).unwrap();
            cluster.wait_until_all_is_well();
            wait_for_more(&counts);

            cluster.start_with(other, &["--cluster-join"]);
            cluster.wait_until_all_is_well();
            cluster.kill(leader);
            wait_for_more(&counts);
        }));
        is_over.store(true, Ordering::SeqCst);
        let confirmed = producer.join().unwrap();
        changes.unwrap();
        confirmed
    });
    let stored = read_numbers(&mut cluster.client(), "");
    confirmed.retain(|number| !stored.contains(number));
    assert_eq!(confirmed, []);
}

/// A broker was alone until now, and goes on as a cluster, by way of a backup.
#[test]
fn a_cluster_can_begin_with_what_a_single_broker_has() {
    let mut cluster = Cluster::new(3, &[]);
    let data = cluster.dir.path().join("alone");
    let alone = Broker::start(&data, &[]);
    let mut client = client(alone.addr());
    client.declare_stream("orders").unwrap();
    for number in 0..10_u32 {
        let text = number.to_string();
        let message = message(text.as_bytes());
        client.produce(&message).unwrap();
        client.publish_to("orders", &message).unwrap();
        if number == 3 {
            assert_eq!(read_numbers(&mut client, "orders"), [0, 1, 2, 3]);
        }
    }
    drop(client);
    alone.stop();
    cluster.begin_with(&data, 1);
    // The others have everything now, too.
    cluster.kill(1);
    let mut client = cluster.client();
    let numbers: Vec<u32> = (0..10).collect();
    assert_eq!(read_numbers(&mut client, ""), numbers);
    assert_eq!(read_numbers(&mut client, "orders"), numbers[4..]);
}

/// Nobody can agree with the brokers that are left then. But a new cluster can begin with the one that has the newest changes.
#[test]
fn a_new_cluster_can_begin_when_most_disks_are_lost() {
    let mut cluster = Cluster::start(3, &[]);
    let mut client = cluster.client();
    let (sender, confirmed) = mpsc::channel();
    let producer = std::thread::spawn(move || {
        for number in 0..u32::MAX {
            if client
                .produce(&message(number.to_string().as_bytes()))
                .is_err()
            {
                break;
            }
            sender.send(number).unwrap();
        }
    });
    let mut numbers: Vec<_> = (0..50)
        .map(|_| confirmed.recv_timeout(PATIENCE).unwrap())
        .collect();
    (0..3).for_each(|at| cluster.kill(at));
    producer.join().unwrap();
    numbers.extend(confirmed);

    let ends = [0, 1, 2].map(|at| {
        let backup = cluster.dir.path().join(format!("backup-{at}"));
        let (data, backup) = (cluster.data(at), backup.display());
        let command = format!("backup --data-dir {} --out {backup} --json", data.display());
        let (code, out, err) = cluster.run(&command);
        assert_eq!(code, Some(0), "{out} {err}");
        let number = |name: &str| {
            let (_, rest) = out.split_once(&format!("\"{name}\":")).unwrap();
            rest.split(',').next().unwrap().parse::<u64>().unwrap()
        };
        (number("term"), number("change"), at)
    });
    let (_, _, left) = ends.into_iter().max().unwrap();
    for at in (0..3).filter(|at| *at != left) {
        std::fs::remove_dir_all(cluster.data(at)).unwrap();
    }
    cluster.begin_with(&cluster.data(left), left);
    let mut client = cluster.client();
    let stored = read_numbers(&mut client, "");
    numbers.retain(|number| !stored.contains(number));
    assert_eq!(numbers, [], "{ends:?}");
}

/// An operator changes the file with the settings, and tells all brokers. That counts wherever the broker of the cluster runs then.
#[test]
fn a_change_of_the_settings_counts_for_the_next_broker() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ironbus.toml");
    std::fs::write(&file, "").unwrap();
    let path = file.to_str().unwrap();
    let mut cluster = Cluster::start(3, &["--config", path, "--max-segment-bytes", "4096"]);
    let leader = cluster.wait_for_leader();
    let mut client = cluster.client();
    let publish = |client: &mut Client| {
        for number in 0..20 {
            client.produce(&message(&random(number)[..1000])).unwrap();
        }
        client.stream_info("").unwrap()
    };
    assert_eq!(publish(&mut client).earliest, 0);
    std::fs::write(&file, "[retention]\nmax_messages = 5\n").unwrap();
    for (broker, _) in cluster.running.iter().flatten() {
        broker.signal(libc::SIGHUP);
        let end = Instant::now() + PATIENCE;
        loop {
            let line = broker.log.recv_timeout(end - Instant::now()).unwrap();
            if line.starts_with("config reload applied (re-read ") {
                assert!(line.contains("max_messages=5"), "{line}");
                break;
            }
        }
    }
    let info = publish(&mut client);
    assert!(info.head == 40 && info.earliest > 20, "{info:?}");
    cluster.stop(leader);
    let info = publish(&mut cluster.client());
    assert!(info.head == 60 && info.earliest > 40, "{info:?}");
}

/// The commands that work without a broker find what a node has stored. But they do not change it, because the other nodes would not do
/// the same.
#[test]
fn commands_without_a_broker_only_look_at_a_node() {
    let mut cluster = Cluster::start(3, &[]);
    let mut client = cluster.client();
    client.declare_stream("orders").unwrap();
    client.bind_subject("orders", "orders.*").unwrap();
    for number in 0..5 {
        let body = number.to_string();
        client.produce(&message(body.as_bytes())).unwrap();
        client
            .publish_to("orders", &message(body.as_bytes()))
            .unwrap();
    }
    assert_eq!(read_numbers(&mut client, "orders"), [0, 1, 2, 3, 4]);
    let leader = cluster.wait_for_leader();
    let data = cluster.data(leader);
    let run = |cluster: &Cluster, code: i32, command: &str| {
        let command = format!("{command} --data-dir {}", data.display());
        let (got, out, err) = cluster.run(&command);
        assert_eq!(got, Some(code), "{command}: {out} {err}");
        out + &err
    };
    let copy = cluster.dir.path().join("copy");
    let backup = format!("backup --out {}", copy.display());
    let text = run(&cluster, 5, &backup);
    assert!(text.contains("stop the broker first"), "{text}");
    cluster.stop(leader);

    let before = files(&data);
    for (command, expected) in [
        ("verify", "(2 segment(s) CRC-valid, 1 cursor(s) in range"),
        ("scrub", "(2 segment(s) scanned"),
        ("repair", "(2 segment(s) scanned"),
        ("migrate", "can read the format of all 2 segment(s)"),
        ("peek", "offset=4 "),
        ("dump", "offset=4 "),
        ("top --once", "durable_head=5"),
        ("stream ls", "stream \"orders\" records=5"),
        ("stream info orders", "subject \"orders.*\""),
        ("group ls --stream orders", "committed=5"),
        ("group info reader --stream orders", "committed=5"),
        ("dlq ls", "0 dead-letter record(s)"),
    ] {
        let text = run(&cluster, 0, command);
        assert!(text.contains(expected), "{command}: {text}");
    }
    run(&cluster, 0, &backup);
    for command in [
        "repair --apply --force",
        "group reset reader --to earliest --stream orders",
        "group rm reader --force --stream orders",
        "stream create more",
        "stream unbind orders.* orders",
        "stream purge orders --force",
        "dlq purge --force",
    ] {
        let text = run(&cluster, 1, command);
        assert!(text.contains("a node of a cluster"), "{command}: {text}");
    }
    let restore = format!("restore --from {}", copy.display());
    run(&cluster, 1, &format!("{restore} --force"));
    assert!(files(&data) == before, "a command has changed something");

    // This is the way out of a cluster.
    let alone = cluster.dir.path().join("alone");
    let (code, out, err) = cluster.run(&format!("{restore} --data-dir {}", alone.display()));
    assert_eq!(code, Some(0), "{out} {err}");
    let broker = Broker::start(&alone, &[]);
    let mut client = self::client(broker.addr());
    assert_eq!(read_numbers(&mut client, ""), [0, 1, 2, 3, 4]);
    client
        .publish_subject("orders.new", &message(b"5"))
        .unwrap();
    assert_eq!(read_numbers(&mut client, "orders"), [5]);
}

/// The other nodes do not have what a broker has stored before, so its directory cannot become the one of a node. And a node has more in
/// its directory than a broker expects.
#[test]
fn a_directory_belongs_to_one_node_or_to_one_broker() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("broker");
    Broker::start(&data, &[]).stop();
    let peers = [1, 2].map(|node| format!("{node}=127.0.0.1:{}", free_port()));
    let node = |node: usize| {
        let peer = &peers[node - 1];
        [
            ["--cluster-id", ["1", "2"][node - 1]],
            ["--cluster-peer", peer],
        ]
        .concat()
    };
    let text = refused(&data, &node(1));
    assert!(
        text.contains("a node needs a directory of its own"),
        "{text}"
    );

    let data = dir.path().join("node");
    let broker = Broker::start(&data, &node(1));
    // It is a cluster on its own.
    let mut client = client(broker.addr());
    client.produce(&message(b"0")).unwrap();
    broker.stop();
    for data in [&data, &data.join("files")] {
        let text = refused(data, &[]);
        assert!(text.contains("belongs to a node of a cluster"), "{text}");
    }
    let text = refused(&data.join("files"), &node(1));
    assert!(text.contains("belongs to a node of a cluster"), "{text}");
    let text = refused(&data, &node(2));
    assert!(text.contains("node 1"), "{text}");
    let broker = Broker::start(&data, &node(1));
    assert_eq!(read_numbers(&mut self::client(broker.addr()), ""), [0]);
    broker.stop();

    // Without this file, nobody knows whose directory it is.
    let config = dir.path().join("contexts.toml");
    let verify = format!("verify --data-dir {}", data.display());
    let verify = || ironbus(dir.path(), &config, &verify);
    assert_eq!(verify().0, Some(0));
    let file = data.join("node.ckpt");
    let bytes = std::fs::read(&file).unwrap().len();
    std::fs::write(&file, vec![0xff; bytes]).unwrap();
    let (code, out, err) = verify();
    assert_eq!(code, Some(3), "{out} {err}");
    assert!(out.contains("node.ckpt: damaged or missing"), "{out}");
    let text = refused(&data, &node(1));
    assert!(text.contains("node.ckpt is damaged"), "{text}");
}
