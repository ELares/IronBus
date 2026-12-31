// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironbus pub` and `ironbus sub` with named streams and subjects, at a real broker.
#![cfg(unix)]

mod broker;

use broker::{ironbus, message, Broker, PATIENCE};
use ironbus_client::proto::PubBody;
use ironbus_client::Client;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// A broker, and commands that talk to it.
struct Rig {
    broker: Broker,
    dir: TempDir,
}

impl Rig {
    fn start(flags: &[&str]) -> Rig {
        let dir = tempfile::tempdir().unwrap();
        let broker = Broker::start(&dir.path().join("data"), flags);
        Rig { broker, dir }
    }

    /// Runs `command`, and returns its exit code and what it prints.
    fn run(&self, command: &str) -> (i32, String) {
        let (verb, rest) = command.split_once(' ').unwrap_or((command, ""));
        let command = format!("{verb} --addr {} {rest}", self.broker.addr());
        let (code, out, err) = ironbus(self.dir.path(), &self.dir.path().join("none"), &command);
        (code.unwrap(), out + &err)
    }

    /// The payloads that `ironbus sub` prints.
    #[track_caller]
    fn read(&self, flags: &str) -> Vec<String> {
        let (code, text) = self.run(&format!("sub {flags}"));
        assert_eq!(code, 0, "{flags}: {text}");
        let (messages, end) = text.trim_end().rsplit_once('\n').unwrap_or(("", &text));
        let messages: Vec<_> = messages.lines().filter_map(payload).collect();
        let count = format!("fetched {} message(s)", messages.len());
        assert_eq!(end.trim_end(), count, "{flags}: {text}");
        messages
    }

    /// Starts `ironbus sub --follow`.
    fn follow(&self, flags: &str) -> Follower {
        Follower::start(self.dir.path(), self.broker.addr(), flags)
    }
}

/// The payload that a line shows.
fn payload(line: &str) -> Option<String> {
    let (_, payload) = line.split_once(" payload=")?;
    Some(payload.to_string())
}

/// A command that prints messages as they come.
struct Follower {
    process: Child,
    lines: Receiver<String>,
}

impl Follower {
    fn start(dir: &Path, addr: &str, flags: &str) -> Follower {
        let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args(["sub", "--addr", addr, "--follow"])
            .args(flags.split_whitespace())
            .env("IRONBUS_CONFIG", dir.join("none"))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let (tx, lines) = channel();
        let out = process.stdout.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        Follower { process, lines }
    }

    /// The next message, which can still be on its way.
    #[track_caller]
    fn next(&self) -> String {
        loop {
            let line = self.lines.recv_timeout(PATIENCE).unwrap();
            if let Some(payload) = payload(&line) {
                return payload;
            }
        }
    }

    /// All other lines that it prints until it ends by itself.
    #[track_caller]
    fn rest(&self) -> Vec<String> {
        let mut lines = Vec::new();
        loop {
            match self.lines.recv_timeout(PATIENCE) {
                Ok(line) => lines.push(line),
                Err(RecvTimeoutError::Disconnected) => return lines,
                Err(RecvTimeoutError::Timeout) => panic!("it does not end: {lines:?}"),
            }
        }
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Waits until this many groups are there that a command has made for itself.
#[track_caller]
fn wait_for_own_groups(health: &str, count: usize) {
    let started = Instant::now();
    loop {
        let (_, metrics) = broker::http_get(health, "/metrics");
        let consumed = "ironbus_group_consumed_total{group=\"ironbus-sub-";
        if metrics.matches(consumed).count() == count {
            return;
        }
        assert!(started.elapsed() < PATIENCE, "{metrics}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_named_stream_can_be_written_and_read() {
    let rig = Rig::start(&[]);
    assert_eq!(rig.run("pub --stream orders one"), (0, "0\n".to_string()));
    assert_eq!(rig.run("pub --stream orders two"), (0, "1\n".to_string()));
    assert_eq!(rig.run("pub --stream other three"), (0, "0\n".to_string()));
    assert_eq!(rig.run("pub four"), (0, "0\n".to_string()));

    // A look at it changes nothing for the next one, and for no group that has a name.
    for _ in 0..2 {
        assert_eq!(rig.read("--stream orders"), ["one", "two"]);
    }
    assert_eq!(rig.read("--stream orders --max 1"), ["one"]);
    assert_eq!(
        rig.read("--stream orders --group workers --max 1 --ack"),
        ["one"]
    );
    assert_eq!(rig.read("--stream orders --group workers --ack"), ["two"]);
    assert_eq!(rig.read("--stream orders --group workers --ack"), [""; 0]);
    assert_eq!(rig.read("--stream orders"), ["one", "two"]);
    assert_eq!(rig.read("--stream other"), ["three"]);
    assert_eq!(rig.read("--ack"), ["four"]);
    rig.broker.stop();
}

#[test]
fn a_look_reads_more_than_the_broker_hands_out_at_once() {
    let rig = Rig::start(&["--max-in-flight", "3", "--max-deliver", "1"]);
    let mut client = rig.broker.connect();
    let all: Vec<_> = (0..10).map(|number| number.to_string()).collect();
    for payload in &all {
        client
            .publish_to("orders", &message(payload.as_bytes()))
            .unwrap();
    }
    for _ in 0..3 {
        assert_eq!(rig.read("--stream orders --max 100"), all);
    }
    rig.broker.stop();
}

#[test]
fn messages_have_subjects() {
    let rig = Rig::start(&[]);
    let mut client = rig.broker.connect();
    client.bind_subject("orders", "orders.>").unwrap();
    for (offset, subject) in ["orders.eu.paid", "orders.us", "orders.eu.new"]
        .iter()
        .enumerate()
    {
        let command = format!("pub --subject {subject} {subject}");
        assert_eq!(rig.run(&command), (0, format!("{offset}\n")));
    }
    assert_eq!(
        rig.read("--subject orders.eu.*"),
        ["orders.eu.paid", "orders.eu.new"]
    );
    assert_eq!(rig.read("--subject orders.us"), ["orders.us"]);
    assert_eq!(rig.read("--subject orders.>").len(), 3);
    // Whoever reads all messages hears which is which. The last one has no subject.
    assert_eq!(rig.run("pub --stream orders --key k last").0, 0);
    let (code, text) = rig.run("sub --stream orders");
    let said: Vec<_> = text
        .lines()
        .filter_map(|line| line.split_once(" key="))
        .map(|(_, rest)| rest)
        .collect();
    let expected = [
        " subject=orders.eu.paid payload=orders.eu.paid",
        " subject=orders.us payload=orders.us",
        " subject=orders.eu.new payload=orders.eu.new",
        "k payload=last",
    ];
    assert_eq!((code, &said[..]), (0, &expected[..]), "{text}");
    let ours = "--subject orders.eu.* --group europe --ack";
    assert_eq!(rig.read(ours), ["orders.eu.paid", "orders.eu.new"]);
    assert_eq!(rig.read(ours), [""; 0]);

    // The message goes to the stream that the command names, although the subject belongs to another one.
    client.declare_priority_stream("levels", 2).unwrap();
    for flags in ["--stream others", "--stream levels --priority 1"] {
        let command = format!("pub {flags} --subject orders.us new");
        assert_eq!(rig.run(&command), (0, "0\n".to_owned()));
        let stream = flags.split(' ').nth(1).unwrap();
        let (code, text) = rig.run(&format!("sub --stream {stream} --group g"));
        let is_there = text.contains(" subject=orders.us payload=new");
        assert!(code == 0 && is_there, "{code}: {text}");
    }
    assert_eq!(rig.read("--subject orders.us"), ["orders.us"]);
    rig.broker.stop();
}

#[test]
fn a_stream_can_have_partitions_or_levels() {
    let rig = Rig::start(&[]);
    let mut client = rig.broker.connect();
    client.declare_partitioned_stream("parts", 3).unwrap();
    client.declare_priority_stream("levels", 3).unwrap();
    for number in 0..6 {
        let command = format!("pub --stream parts --key k{number} {number}");
        assert_eq!(rig.run(&command).0, 0);
    }
    let mut all: Vec<_> = (0..3)
        .flat_map(|partition| {
            rig.read(&format!(
                "--stream parts --partition {partition} --group g --ack"
            ))
        })
        .collect();
    all.sort();
    assert_eq!(all, ["0", "1", "2", "3", "4", "5"]);
    for flags in ["", " --partition 0", " --group g"] {
        let (code, text) = rig.run(&format!("sub --stream parts{flags}"));
        assert!(code == 70 && text.contains("partition"), "{code}: {text}");
        let is_told = text.contains("needs `--partition` and `--group`");
        assert_eq!(is_told, !flags.contains("group"), "{text}");
    }

    for (level, payload) in [("0", "low"), ("2", "high"), ("1", "middle")] {
        let command = format!("pub --stream levels --priority {level} {payload}");
        assert_eq!(rig.run(&command).0, 0);
    }
    assert_eq!(
        rig.read("--stream levels --group g"),
        ["high", "middle", "low"]
    );
    rig.broker.stop();
}

#[test]
fn what_is_not_there_is_not_found() {
    let rig = Rig::start(&[]);
    let (stream, subject) = (
        "stream \"orders\" does not exist",
        "no stream is bound for subject",
    );
    for (command, reason) in [
        ("sub --stream orders", stream),
        ("sub --stream orders --group workers", stream),
        ("sub --subject orders.*", subject),
        ("pub --subject orders.eu x", subject),
    ] {
        let (code, text) = rig.run(command);
        assert!(
            code == 2 && text.contains(reason),
            "{command}: {code}: {text}"
        );
    }
    rig.broker.stop();
}

/// No message can have such a subject, so that is a mistake in the command and says nothing about the broker.
#[test]
fn a_subject_has_to_be_valid() {
    let rig = Rig::start(&[]);
    for command in [
        "pub --subject orders..eu x",
        "pub --subject orders.* x",
        "pub --stream orders --subject orders. x",
        "sub --subject orders..eu",
        "sub --subject orders.>.eu --group workers",
    ] {
        let (code, text) = rig.run(command);
        let is_right = code == 1 && text.contains("invalid subject \"orders.");
        assert!(is_right, "{command}: {code}: {text}");
    }
    rig.broker.stop();
}

#[test]
fn what_is_read_can_be_json() {
    let rig = Rig::start(&[]);
    let mut client = rig.broker.connect();
    for payload in [&b"one\ntwo"[..], &[0xff, 0xfe]] {
        let timestamp_ms = 5;
        let body = PubBody {
            timestamp_ms,
            ..message(payload)
        };
        client.produce(&body).unwrap();
    }
    let (code, text) = rig.run("sub --json --group g --ack");
    let lines: Vec<&str> = text.lines().collect();
    let settled = |offset| {
        format!(
            r#"{{"settled":{{"offset":{offset},"gen":0,"disposition":"ack","ack_status":"committed"}}}}"#
        )
    };
    let expected = [
        r#"{"offset":0,"gen":0,"ts_ms":5,"payload":"one\ntwo"}"#.to_owned(),
        settled(0),
        r#"{"offset":1,"gen":0,"ts_ms":5,"payload_base64":"//4="}"#.to_owned(),
        settled(1),
        r#"{"fetched":2}"#.to_owned(),
    ];
    assert_eq!(
        (code, &lines[..]),
        (0, &expected.each_ref().map(String::as_str)[..])
    );

    // The global flag makes one object of all that a command prints. So the command has to end.
    let global = |rest: &str| {
        let command = format!("--json sub --addr {} {rest}", rig.broker.addr());
        ironbus(rig.dir.path(), &rig.dir.path().join("none"), &command)
    };
    let (code, text, _) = global("--group h --max 1");
    assert_eq!(code, Some(0));
    assert!(text.contains(r##""lines":["#0 gen="##), "{text}");
    let (code, text, _) = global("--group h --follow --ack");
    assert_eq!(code, Some(1));
    assert!(text.contains("goes on until it is stopped"), "{text}");
    rig.broker.stop();
}

#[test]
fn a_command_can_wait_for_messages() {
    let rig = Rig::start(&[]);
    let mut client = rig.broker.connect();
    let publish = |client: &mut Client, stream: &str, payload: &str| {
        client
            .publish_to(stream, &message(payload.as_bytes()))
            .unwrap();
    };
    publish(&mut client, "orders", "old");
    let all = rig.follow("--stream orders");
    assert_eq!(all.next(), "old");
    let two = rig.follow("--stream orders --group workers --ack --max 2");
    assert_eq!(two.next(), "old");
    for number in 0..5 {
        publish(&mut client, "orders", &number.to_string());
        assert_eq!(all.next(), number.to_string());
    }
    // This one has enough.
    let rest = two.rest();
    let last = rest.last().map(String::as_str);
    assert_eq!(last, Some("fetched 2 message(s)"), "{rest:?}");
    assert_eq!(rest.iter().filter_map(|line| payload(line)).count(), 1);
    assert_eq!(
        rig.read("--stream orders --group workers --ack"),
        ["1", "2", "3", "4"]
    );

    publish(&mut client, "", "first");
    let default = rig.follow("--ack");
    assert_eq!(default.next(), "first");
    publish(&mut client, "", "second");
    assert_eq!(default.next(), "second");
    rig.broker.stop();
}

#[test]
fn a_look_leaves_no_group_behind() {
    let dir = tempfile::tempdir().unwrap();
    let (broker, health) = Broker::start_with_health(&dir.path().join("data"), &[]);
    let mut client = broker.connect();
    client.publish_to("orders", &message(b"one")).unwrap();
    let follower = Follower::start(dir.path(), broker.addr(), "--stream orders --max 2");
    assert_eq!(follower.next(), "one");
    wait_for_own_groups(&health, 1);
    client.publish_to("orders", &message(b"two")).unwrap();
    assert_eq!(follower.next(), "two");
    wait_for_own_groups(&health, 0);
    broker.stop();
}
