// SPDX-License-Identifier: MIT OR Apache-2.0
//! An update to this version, and the way back to an older one (#1072).
//!
//! `IRONBUS_OLD_BIN` says where the program of the older version is. Without it, nothing is tested here. The CI does this with version
//! 0.1.0 and with the last release.
#![cfg(unix)]

mod broker;

use broker::{message, random, Broker, PATIENCE};
use ironbus_client::proto::{PubBody, PubDedup};
use ironbus_client::publish::Destination;
use ironbus_client::{Client, Message, TxnId};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The program of this version.
const NEW: &str = env!("CARGO_BIN_EXE_ironbus");

fn old_program() -> Option<PathBuf> {
    let old = std::env::var_os("IRONBUS_OLD_BIN").map(PathBuf::from);
    if old.is_none() {
        println!("nothing is tested here, because IRONBUS_OLD_BIN does not name the program of an older version");
    }
    old
}

/// Whether this is version 0.1.0, which could do less than all later ones.
fn is_first_release(program: &Path) -> bool {
    run(program, &["version"]) == (Some(0), "ironbus 0.1.0\n".to_string())
}

/// Runs a command of `program` that has to end soon. Returns its exit code, and everything that it prints.
fn run(program: &Path, arguments: &[&str]) -> (Option<i32>, String) {
    let mut process = Command::new(program)
        .env_clear()
        .env("IRONBUS_CONFIG", "/nonexistent/contexts.toml")
        .args(arguments)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    while process.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = process.kill();
    let output = process.wait_with_output().unwrap();
    let printed = [output.stdout, output.stderr].concat();
    (output.status.code(), String::from_utf8(printed).unwrap())
}

/// A message that fails twice becomes a dead letter, and each confirmation is saved at once.
const OPTIONS: [&str; 4] = ["--max-deliver", "2", "--checkpoint-interval", "1"];

fn offsets(messages: &[Message]) -> Vec<u64> {
    let is_right = |m: &Message| m.payload == m.offset.to_string().as_bytes();
    assert!(messages.iter().all(is_right), "{messages:?}");
    messages.iter().map(|m| m.offset).collect()
}

/// What the brokers leave behind for each other in a stream.
#[derive(Default)]
struct Left {
    /// The end of the stream.
    end: u64,
    /// The messages that the group still has to get.
    open: Vec<u64>,
    /// How many messages are dead letters.
    dead: u64,
}

impl Left {
    /// The broker goes on in this stream where another one has stopped, and leaves more behind. If one of them `forgets` something, as older
    /// versions do, a message that was confirmed can come again, but only if one before it was not.
    fn go_on(&mut self, client: &mut Client, stream: &str, forgets: bool) {
        client.subscribe_to(stream, "workers").unwrap();
        // What was not confirmed comes again, and nothing else.
        let again = client.fetch(100).unwrap().messages;
        let mut expected = offsets(&again);
        if forgets && !self.open.is_empty() {
            assert_eq!(expected[0], self.open[0], "{stream}");
            expected.retain(|offset| self.open.contains(offset));
        }
        assert_eq!(expected, self.open, "{stream}: {again:?}");
        for m in &again {
            assert!(client.ack(m.offset, m.generation).unwrap());
        }
        let first = self.end;
        for offset in first..first + 14 {
            let payload = offset.to_string();
            let published = client.publish_to(stream, &message(payload.as_bytes()));
            assert_eq!(published.unwrap(), offset, "{stream}");
        }
        self.end = first + 14;
        // The last one stays in the stream. Of the others, some are confirmed, and those between them are still open.
        let new = client.fetch(13).unwrap().messages;
        assert_eq!(offsets(&new), Vec::from_iter(first..first + 13), "{stream}");
        for at in [0, 1, 3, 5, 7, 9, 11] {
            assert!(client.ack(new[at].offset, new[at].generation).unwrap());
        }
        self.open = [2, 4, 6, 8, 10, 13].map(|at| first + at).to_vec();
        // One fails until it is a dead letter.
        let mut failing = new[12].clone();
        loop {
            let nacked = client.nack(failing.offset, failing.generation, Some(0));
            assert!(nacked.unwrap(), "{stream}");
            // The last one of the stream can come instead. It stays open.
            let next = client.fetch(1).unwrap().messages.pop();
            let Some(next) = next.filter(|m| m.offset != first + 13) else {
                break;
            };
            assert_eq!(next.offset, failing.offset);
            assert!(next.generation > failing.generation);
            failing = next;
        }
        self.dead += 1;
    }
}

/// The commands for the files of a stopped broker find everything, too.
fn check_files(data: &Path, left: &[Left]) {
    let data = data.to_str().unwrap();
    let (code, printed) = run(Path::new(NEW), &["dlq", "ls", "--data-dir", data]);
    assert_eq!(code, Some(0), "{printed}");
    let names = ["default stream", "stream \"orders\""];
    for (name, left) in names.into_iter().zip(left) {
        let line = format!("  {name}: {0} record(s), {0} not redriven\n", left.dead);
        assert!(printed.contains(&line), "{printed}");
    }
    let (code, printed) = run(Path::new(NEW), &["verify", "--data-dir", data]);
    assert_eq!(code, Some(0), "{printed}");
}

/// A message with a number. The broker stores each number of a producer once.
fn numbered(number: u64) -> PubBody<'static> {
    let dedup = PubDedup {
        producer_id: b"p",
        epoch: 1,
        msg_id: b"",
        seq: Some(number),
    };
    PubBody {
        dedup: Some(dedup),
        ..message(b"numbered")
    }
}

/// A producer that numbers its messages can go on after an update, and on the way back.
#[test]
fn each_version_goes_on_with_the_numbers_of_the_producers() {
    let Some(old) = old_program() else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let programs = [&old, Path::new(NEW), &old, Path::new(NEW), Path::new(NEW)];
    let mut stored = 0;
    for (round, program) in (0..).zip(programs) {
        let broker = Broker::start_program(program, data.path(), &OPTIONS);
        let mut client = broker.connect();
        // Its producer has not heard that the last message of the round before is stored.
        for number in round * 3..=round * 3 + 3 {
            let answer = client.produce_dedup(&numbered(number)).unwrap();
            let is_repeated = round > 0 && number == round * 3;
            // Version 0.1.0 does not look at the numbers that a later one has saved. So it takes any number as the first one.
            let is_known = is_repeated && !(round == 2 && is_first_release(&old));
            assert_eq!(answer.duplicate, is_known, "{round}: {number}");
            stored += u64::from(!is_known);
            assert_eq!(answer.offset, stored - 1, "{round}: {number}");
        }
        drop(client);
        broker.stop();
    }
}

/// A subject still leads to its stream after an update, and after the way back and another update.
#[test]
fn a_newer_version_knows_the_subjects_of_the_streams() {
    let Some(old) = old_program() else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    // Version 0.1.0 cannot read messages that have a subject. It would take the first one for the end of the stream.
    let last = if is_first_release(&old) { 2 } else { 4 };
    let programs = [&old, Path::new(NEW), &old, Path::new(NEW)];
    for (round, program) in (0..last).zip(programs) {
        let broker = Broker::start_program(program, data.path(), &OPTIONS);
        let mut client = broker.connect();
        // It also forgot them when it stopped.
        if round < 1 || last == 2 {
            assert!(client
                .publish_subject("order.new", &message(b"new"))
                .is_err());
            client.bind_subject("orders", "order.*").unwrap();
        }
        let published = client.publish_subject("order.new", &message(b"new"));
        assert_eq!(published.unwrap(), round);
        drop(client);
        broker.stop();
    }
}

/// A transaction that began before an update can end after it.
#[test]
fn a_transaction_survives_an_update() {
    let Some(old) = old_program() else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start_program(&old, data.path(), &OPTIONS);
    let mut client = broker.connect();
    let [committed, rolled_back, open] = [b"one", b"two", b"six"].map(|id| {
        let id = TxnId::new(id);
        client
            .prepare_with_id(&id, "orders", &message(b"new"))
            .unwrap();
        id
    });
    assert_eq!(client.commit(&committed).unwrap(), 0);
    client.rollback(&rolled_back).unwrap();
    drop(client);
    broker.stop();
    let broker = Broker::start(data.path(), &OPTIONS);
    let mut client = broker.connect();
    assert_eq!(client.commit(&open).unwrap(), 1);
    // It also knows how the others have ended.
    assert_eq!(client.commit(&committed).unwrap(), 0);
    assert!(client.commit(&rolled_back).is_err());
    broker.stop();
}

/// The commands of each version work with a broker of the other one.
#[test]
fn the_commands_work_with_a_broker_of_the_other_version() {
    let Some(old) = old_program() else {
        return;
    };
    for (broker, commands) in [(&*old, Path::new(NEW)), (Path::new(NEW), &old)] {
        let data = tempfile::tempdir().unwrap();
        let broker = Broker::start_program(broker, data.path(), &[]);
        let addr = broker.addr();
        for (offset, payload) in ["one", "two"].iter().enumerate() {
            let published = run(commands, &["pub", "--addr", addr, payload]);
            assert_eq!(published, (Some(0), format!("{offset}\n")));
        }
        let consume = [
            "sub", "--addr", addr, "--group", "workers", "--max", "10", "--ack",
        ];
        let (code, printed) = run(commands, &consume);
        assert_eq!(code, Some(0), "{printed}");
        for part in ["payload=one", "payload=two", "fetched 2 message(s)"] {
            assert!(printed.contains(part), "{printed}");
        }
        let (code, printed) = run(commands, &consume);
        assert_eq!(code, Some(0), "{printed}");
        assert!(printed.contains("fetched 0 message(s)"), "{printed}");
        broker.stop();
    }
}

/// Version 0.1.0 has no streams with partitions. It creates one without them and says that all is well, so the command has to look.
#[test]
fn a_stream_without_its_partitions_is_noticed() {
    let Some(old) = old_program() else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start_program(&old, data.path(), &[]);
    let create = |arguments: &str, code: i32, expected: &str| {
        let command = ["stream", "create", "--addr", broker.addr()];
        let arguments: Vec<&str> = arguments.split(' ').collect();
        let (found, printed) = run(Path::new(NEW), &[&command, &arguments[..]].concat());
        assert_eq!(found, Some(code), "{arguments:?}: {printed}");
        assert!(printed.contains(expected), "{arguments:?}: {printed}");
    };
    if is_first_release(&old) {
        let expected =
            "\"orders\", but without partitions or priority levels, so it is probably too old";
        create("orders --partitions 3", 70, expected);
        let expected = "\"orders\" already exists, without partitions or priority levels";
        create("orders --partitions 3", 1, expected);
    } else {
        create(
            "orders --partitions 3",
            0,
            "created stream \"orders\" with 3 partitions",
        );
        create(
            "orders --partitions 3",
            0,
            "\"orders\" with 3 partitions already exists",
        );
    }
    create("mail", 0, "created stream \"mail\" (");
    create("mail", 0, "\"mail\" already exists");
    broker.stop();
}

/// A data directory goes from one version to the other and back, again and again.
#[test]
fn each_version_goes_on_where_the_other_one_has_stopped() {
    let Some(old) = old_program() else {
        return;
    };
    let new = Path::new(NEW);
    // Version 0.1.0 saved no positions for streams with a name.
    let streams = if is_first_release(&old) {
        &[""][..]
    } else {
        &["", "orders"]
    };
    for is_killed in [false, true] {
        let data = tempfile::tempdir().unwrap();
        let mut left: Vec<_> = streams.iter().map(|_| Left::default()).collect();
        let mut before = new;
        for program in [&old, new, &old, new, new] {
            let broker = Broker::start_program(program, data.path(), &OPTIONS);
            let mut client = broker.connect();
            for (stream, left) in streams.iter().zip(&mut left) {
                if !stream.is_empty() {
                    client.declare_stream(stream).unwrap();
                }
                left.go_on(&mut client, stream, [before, program] != [new; 2]);
            }
            before = program;
            drop(client);
            if is_killed {
                drop(broker);
            } else {
                broker.stop();
            }
            check_files(data.path(), &left);
        }
    }
}

/// Publishes messages of every kind to `to`, and returns what they have in common with those that a consumer gets.
fn publish_all_kinds(client: &mut Client, to: Destination<'_>) -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let kinds = [
        (&b""[..], &b""[..], Vec::new()),
        (b"key", b"", b"payload".to_vec()),
        (b"", b"headers", Vec::new()),
        (b"key", b"headers", b"payload".to_vec()),
        // A broker makes this one smaller, but not the last one, which is longer than 64 KiB.
        (b"", b"", vec![b'x'; 50_000]),
        (b"key", b"headers", random(1)),
    ];
    let publish = |(key, headers, payload): (&[u8], &[u8], Vec<u8>)| {
        let message = PubBody {
            key,
            headers,
            ..message(&payload)
        };
        client.publish(to, &message).unwrap();
        (key.to_vec(), headers.to_vec(), payload)
    };
    kinds.into_iter().map(publish).collect()
}

/// What a new group gets from `stream`, in the order of the offsets.
fn read_all(client: &mut Client, stream: &str) -> Vec<Message> {
    client.subscribe_to(stream, "readers").unwrap();
    let mut messages: Vec<Message> = Vec::new();
    loop {
        let more = client.fetch(1000).unwrap().messages;
        if more.is_empty() {
            messages.sort_by_key(|m| m.offset);
            return messages;
        }
        messages.extend(more);
    }
}

/// Each version reads every kind of message that the other one has stored, in every kind of stream that both of them know.
#[test]
fn each_version_reads_the_messages_of_the_other_one() {
    let Some(old) = old_program() else {
        return;
    };
    let new = Path::new(NEW);
    let is_first = is_first_release(&old);
    let mut modes: Vec<&[&str]> = vec![&[]];
    if !is_first {
        modes.push(&["--storage-mode", "shared-wal"]);
    }
    for options in modes {
        // The shared log has no partitions, no priority levels, and no subjects.
        let has_more = !is_first && options.is_empty();
        for (writer, reader) in [(old.as_path(), new), (new, old.as_path())] {
            let data = tempfile::tempdir().unwrap();
            let broker = Broker::start_program(writer, data.path(), options);
            let mut client = broker.connect();
            let mut streams = vec!["", "orders"];
            client.declare_stream("orders").unwrap();
            if has_more {
                client.declare_partitioned_stream("jobs", 1).unwrap();
                client.declare_priority_stream("alarms", 2).unwrap();
                streams.extend(["jobs", "alarms"]);
            }
            let mut publish = |stream| publish_all_kinds(&mut client, Destination::Stream(stream));
            let mut published: Vec<_> = streams.into_iter().map(|s| (s, "", publish(s))).collect();
            if has_more {
                client.bind_subject("invoices", "invoice.*").unwrap();
                let subject = "invoice.new";
                let invoices = publish_all_kinds(&mut client, Destination::Subject(subject));
                published.push(("invoices", subject, invoices));
            }
            drop(client);
            broker.stop();
            let broker = Broker::start_program(reader, data.path(), options);
            let mut client = broker.connect();
            for (stream, subject, expected) in published {
                let read = read_all(&mut client, stream);
                assert!(read.iter().all(|m| m.subject == subject), "{stream}");
                let read = read.into_iter().map(|m| (m.key, m.headers, m.payload));
                assert!(read.eq(expected), "{stream} {options:?}");
            }
            drop(client);
            broker.stop();
        }
    }
}

/// How many bytes the segments of the default stream have.
fn segment_bytes(data: &Path) -> u64 {
    let files = std::fs::read_dir(data).unwrap().map(Result::unwrap);
    let segments = files.filter(|file| file.file_name().to_string_lossy().starts_with("seg-"));
    // A compaction can delete one at this moment.
    let sizes = segments.map(|file| file.metadata().map_or(0, |metadata| metadata.len()));
    sizes.sum()
}

/// Each version reads what the other one has compacted.
#[test]
fn each_version_reads_the_compacted_messages_of_the_other_one() {
    let Some(old) = old_program() else {
        return;
    };
    let small = ["--max-segment-bytes", "65536", "--compression", "none"];
    let options = [&small[..], &["--compact"]].concat();
    for (writer, reader) in [
        (old.as_path(), Path::new(NEW)),
        (Path::new(NEW), old.as_path()),
    ] {
        let data = tempfile::tempdir().unwrap();
        let broker = Broker::start_program(writer, data.path(), &options);
        let mut client = broker.connect();
        let mut published = 0;
        let mut publish = |client: &mut Client| {
            let (key, payload) = ((published % 10).to_string(), [7; 1000]);
            let message = PubBody {
                key: key.as_bytes(),
                ..message(&payload)
            };
            assert_eq!(client.produce(&message).unwrap(), published);
            published += 1;
        };
        for _ in 0..1000 {
            publish(&mut client);
        }
        // Version 0.1.0 only looks for something to do when a message comes.
        let start = Instant::now();
        while segment_bytes(data.path()) > 500_000 {
            assert!(start.elapsed() < PATIENCE);
            std::thread::sleep(Duration::from_millis(50));
            publish(&mut client);
        }
        drop(client);
        broker.stop();
        let broker = Broker::start_program(reader, data.path(), &options);
        let read = read_all(&mut broker.connect(), "");
        assert!(read.len() < 600, "{}", read.len());
        // The last message of each key is there.
        let last: Vec<_> = read.iter().rev().take(10).map(|m| m.offset).collect();
        assert!(last.into_iter().eq((published - 10..published).rev()));
        broker.stop();
    }
}
