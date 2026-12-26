// SPDX-License-Identifier: MIT OR Apache-2.0
//! What an operator can do with dead letters while the broker is stopped (#595): look at them, put them back into the
//! streams that they come from, and delete them. The broker makes them, and goes on with what the commands leave behind.
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use bytes::Bytes;
use ironbus_client::{Client, ClientConfig};
use ironbus_core::clock::ManualClock;
use ironbus_core::types::{Offset, RecordFlags, Seq};
use ironbus_storage::dlq::DlqSink;
use ironbus_storage::fs::StdFs;
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::segment::OwnedRecord;
use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The directory of the stream `orders`.
const ORDERS: &str = "streams/6f7264657273";
/// A message that has to be delivered a second time becomes a dead letter.
const ONCE: [&str; 2] = ["--max-deliver", "1"];

/// Runs an offline command. Returns its exit code, what it prints, and what it complains about.
fn try_ironbus(data: &Path, command: &str) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(command.split_whitespace())
        .arg("--data-dir")
        .arg(data)
        .output()
        .unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let code = output.status.code().unwrap();
    (code, text(output.stdout), text(output.stderr))
}

/// Runs an offline command that has to work, and returns what it prints.
fn ironbus(data: &Path, command: &str) -> String {
    let (code, printed, complaint) = try_ironbus(data, command);
    assert_eq!(code, 0, "{command}: {printed}{complaint}");
    printed
}

fn connect(broker: &Broker) -> Client {
    broker.connect_with(ClientConfig {
        understands_streams: true,
        ..ClientConfig::default()
    })
}

/// What the group `workers` gets from `stream` now. It confirms everything or nothing.
fn consume(broker: &Broker, stream: &str, confirms: bool) -> Vec<String> {
    let mut client = connect(broker);
    match stream {
        "" => client.subscribe("workers").unwrap(),
        stream => client.subscribe_to(stream, "workers").unwrap(),
    }
    let messages = client.fetch(100).unwrap().messages;
    for message in messages.iter().filter(|_| confirms) {
        assert!(client.ack(message.offset, message.generation).unwrap());
    }
    let payloads = messages.into_iter().map(|message| message.payload);
    payloads.map(|p| String::from_utf8(p).unwrap()).collect()
}

/// Makes a dead letter of each message that the group `workers` has not got yet from these streams, and stops the broker.
fn give_up(broker: Broker, data: &Path, options: &[&str], streams: &[&str]) {
    for stream in streams {
        assert!(!consume(&broker, stream, false).is_empty(), "{stream}");
    }
    // The next one knows how often they were delivered. So there is no need to wait until they are due again.
    broker.stop();
    let broker = Broker::start(data, options);
    for stream in streams {
        assert!(consume(&broker, stream, false).is_empty(), "{stream}");
    }
    broker.stop();
}

/// All files below `dir`, with what is in them.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    found
}

/// Makes dead letters of the default stream, of `orders`, which has a subject, and of both levels of `jobs`.
fn five_dead_letters(data: &Path) {
    let broker = Broker::start(data, &ONCE);
    let mut client = connect(&broker);
    client.bind_subject("orders", "order.*").unwrap();
    client.declare_priority_stream("jobs", 2).unwrap();
    client.produce(&message(b"a")).unwrap();
    let ordered = client.publish_subject("order.new", &message(b"b"));
    ordered.unwrap();
    for (priority, payload) in [(0, b"c"), (1, b"d"), (1, b"e")] {
        let published = client.publish_to_with_priority("jobs", priority, &message(payload));
        published.unwrap();
    }
    drop(client);
    give_up(broker, data, &ONCE, &["", "orders", "jobs"]);
}

/// What `dlq ls` prints then, if so many of each were not put back yet.
fn list_of_five(left: [u64; 4]) -> String {
    let logs = [
        ("default stream", 1),
        ("stream \"orders\"", 1),
        ("stream \"jobs\", level 0", 1),
        ("stream \"jobs\", level 1", 2),
    ];
    let logs = logs.iter().zip(left).map(|((name, records), left)| {
        format!(
            "  {name}: {records} record(s), {left} not redriven\n    group \"workers\": {records} record(s)\n"
        )
    });
    let logs: Vec<_> = logs.collect();
    format!("dlq: 5 dead-letter record(s)\n{}", logs.concat())
}

/// The commands show the dead letters of every stream, and change nothing.
#[test]
fn dead_letters_of_every_stream_are_shown() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    five_dead_letters(data);
    let before = files(data);
    assert_eq!(ironbus(data, "dlq ls"), list_of_five([1, 1, 1, 2]));
    let logs = [
        ("", "null", 1),
        ("orders", "null", 1),
        ("jobs", "0", 1),
        ("jobs", "1", 2),
    ];
    let logs = logs.map(|(stream, partition, records)| {
        format!(
            "{{\"stream\":\"{stream}\",\"partition\":{partition},\"exchange\":\"dlq\",\"records\":{records},\
             \"not_redriven\":{records},\"by_group\":[{{\"group\":\"workers\",\"records\":{records}}}],\
             \"damaged_records\":0}}"
        )
    });
    let expected = format!(
        "{{\"schema\":\"ironbus.cli.dlq-ls.v2\",\"records\":5,\"damaged_records\":0,\"logs\":[{}],\"ok\":true,\
         \"exit_code\":0}}\n",
        logs.join(",")
    );
    assert_eq!(ironbus(data, "dlq ls --json"), expected);
    let verified = ironbus(data, "verify");
    assert!(verified.contains(" 5 DLQ record(s)"), "{verified}");

    let letter =
        "dlq_offset=0 source_offset=0 group=\"workers\" attempt=2 ts_ms=0 bytes=1 key_bytes=0 \
                  reason=max-deliver-exceeded";
    for command in ["dlq peek", "dump --dlq"] {
        let peek = |more: &str| ironbus(data, &format!("{command} {more}"));
        assert_eq!(peek(""), format!("{letter} redriven=false\n"));
        let expected = format!("stream=\"orders\" {letter} subject=\"order.new\" redriven=false\n");
        assert_eq!(peek("--stream orders"), expected);
        let expected = "{\"stream\":\"orders\",\"dlq_offset\":0,\"source_offset\":0,\"group\":\"workers\",\"attempt\":2,\
                        \"ts_ms\":0,\"bytes\":1,\"key_bytes\":0,\"reason\":\"max-deliver-exceeded\",\
                        \"subject\":\"order.new\",\"redriven\":false}\n";
        assert_eq!(peek("--stream orders --json"), expected);
        let starts = |shown: &str, levels: &[u32]| {
            assert_eq!(shown.lines().count(), levels.len(), "{shown}");
            for (line, level) in shown.lines().zip(levels) {
                let start = format!("stream=\"jobs\" partition={level} dlq_offset=");
                assert!(line.starts_with(&start), "{shown}");
            }
        };
        starts(&peek("--stream jobs"), &[0, 1, 1]);
        starts(&peek("--stream jobs --partition 1"), &[1, 1]);
        starts(&peek("--stream jobs --limit 2"), &[0, 1]);
        starts(&peek("--stream jobs --limit 0"), &[]);
        let json = peek("--stream jobs --partition 0 --json");
        let expected = "{\"stream\":\"jobs\",\"partition\":0,\"dlq_offset\":0,";
        assert!(json.starts_with(expected), "{json}");
    }
    assert!(files(data) == before, "reading changed a file");
}

/// Each message goes back to where it was, and the broker delivers it again.
#[test]
fn dead_letters_of_every_stream_can_be_put_back() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    five_dead_letters(data);
    let expected = format!(
        "{{\"schema\":\"ironbus.cli.admin-dlq-redrive.v1\",\"data_dir\":\"{}\",\"stream\":\"jobs\",\"partition\":1,\
         \"exchange\":\"dlq\",\"redriven\":2,\"messages\":2,\"dlq_records\":2,\"already_redriven\":0,\
         \"damaged_records\":0,\"ok\":true,\"exit_code\":0}}\n",
        data.display()
    );
    let level = "dlq redrive --stream jobs --partition 1 --json";
    assert_eq!(ironbus(data, level), expected);
    assert_eq!(ironbus(data, "dlq ls"), list_of_five([1, 1, 1, 0]));
    for (command, names, redriven, of, already) in [
        ("dlq redrive --stream jobs", "stream \"jobs\"", 1, 3, 2),
        ("dlq redrive --stream orders", "stream \"orders\"", 1, 1, 0),
        ("admin dlq-redrive", "default stream", 1, 1, 0),
        ("dlq redrive", "default stream", 0, 1, 1),
    ] {
        let verb = command.split(" --").next().unwrap();
        let expected = format!(
            "{verb}: {names}: re-injected {redriven} of {of} dead-letter record(s) as {redriven} message(s) \
             ({already} already redriven)\n"
        );
        assert_eq!(ironbus(data, command), expected);
    }
    assert_eq!(ironbus(data, "dlq ls"), list_of_five([0; 4]));
    let shown = ironbus(data, "dlq peek --stream orders");
    let expected = " subject=\"order.new\" redriven=true\n";
    assert!(shown.ends_with(expected), "{shown}");

    let broker = Broker::start(data, &ONCE);
    assert_eq!(consume(&broker, "", true), ["a"]);
    assert_eq!(consume(&broker, "orders", true), ["b"]);
    assert_eq!(consume(&broker, "jobs", true), ["d", "e", "c"]);
    broker.stop();
}

/// Deleted dead letters are gone, and the next ones do not count as put back.
#[test]
fn dead_letters_can_be_deleted() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let broker = Broker::start(data, &ONCE);
    for (stream, payload) in [("orders", b"a"), ("orders", b"b"), ("others", b"c")] {
        let published = connect(&broker).publish_to(stream, &message(payload));
        published.unwrap();
    }
    give_up(broker, data, &ONCE, &["orders", "others"]);
    ironbus(data, "dlq redrive --stream orders");
    let broker = Broker::start(data, &ONCE);
    assert_eq!(consume(&broker, "orders", true), ["a", "b"]);
    let published = connect(&broker).publish_to("orders", &message(b"d"));
    published.unwrap();
    give_up(broker, data, &ONCE, &["orders"]);

    let before = files(data);
    let (code, _, complaint) = try_ironbus(data, "dlq purge --stream orders");
    assert_eq!(code, 1, "{complaint}");
    let expected = "dlq purge would DELETE 3 dead-letter record(s) of the stream \"orders\", and 1 of them were not \
                    redriven: pass --force";
    assert!(complaint.contains(expected), "{complaint}");
    assert!(files(data) == before, "something was deleted");
    let expected =
        "dlq purge: stream \"orders\": dropped 3 dead-letter record(s), 1 of them not redriven \
                    (1 segment file(s) removed)\n";
    assert_eq!(ironbus(data, "dlq purge --stream orders --force"), expected);
    assert!(!data.join(ORDERS).join("dlq").exists());
    let listed = ironbus(data, "dlq ls");
    let is_other_there =
        listed.starts_with("dlq: 1 dead-letter record(s)\n  stream \"others\": 1 record(s)");
    assert!(is_other_there, "{listed}");
    let expected = "{\"schema\":\"ironbus.cli.dlq-purge.v1\",\"stream\":\"orders\",\"partition\":null,\"exchange\":\"dlq\",\
                    \"records_dropped\":0,\"not_redriven\":0,\"segments_removed\":0,\"ok\":true,\"exit_code\":0}\n";
    assert_eq!(
        ironbus(data, "dlq purge --stream orders --yes --json"),
        expected
    );

    let broker = Broker::start(data, &ONCE);
    assert!(consume(&broker, "orders", true).is_empty());
    let published = connect(&broker).publish_to("orders", &message(b"e"));
    published.unwrap();
    give_up(broker, data, &ONCE, &["orders"]);
    let listed = ironbus(data, "dlq ls");
    let expected = "stream \"orders\": 1 record(s), 1 not redriven";
    assert!(listed.contains(expected), "{listed}");
}

/// The consumers get a message that is put back, although it was published long ago.
#[test]
fn a_message_that_is_put_back_is_not_too_old() {
    let expected = ["a".to_string()];
    for (flag, expected) in [("", &expected[..]), ("--keep-timestamps", &[])] {
        let data = tempfile::tempdir().unwrap();
        let data = data.path();
        let broker = Broker::start(data, &ONCE);
        let published = connect(&broker).publish_to("orders", &message(b"a"));
        published.unwrap();
        give_up(broker, data, &ONCE, &["orders"]);
        ironbus(data, &format!("dlq redrive --stream orders {flag}"));
        let broker = Broker::start(data, &["--default-message-ttl-ms", "3600000"]);
        assert_eq!(consume(&broker, "orders", true), expected, "{flag}");
        broker.stop();
    }
}

/// If all named streams share one log, that is where the messages go. A stream need not have a directory then.
#[test]
fn dead_letters_go_back_into_a_shared_log() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = [&ONCE[..], &["--storage-mode", "shared-wal"]].concat();
    let broker = Broker::start(data, &options);
    for (stream, payload) in [("orders", b"a"), ("others", b"b"), ("orders", b"c")] {
        let published = connect(&broker).publish_to(stream, &message(payload));
        published.unwrap();
    }
    give_up(broker, data, &options, &["orders"]);

    let expected = "dlq redrive: stream \"orders\": re-injected 2 of 2 dead-letter record(s) as 2 message(s) (0 already redriven)\n";
    assert_eq!(ironbus(data, "dlq redrive --stream orders"), expected);
    assert_eq!(ironbus(data, "dlq peek --stream unknown"), "");
    let broker = Broker::start(data, &options);
    assert_eq!(consume(&broker, "orders", true), ["a", "c"]);
    assert_eq!(consume(&broker, "others", true), ["b"]);
    broker.stop();
}

/// Each target of a dead-letter exchange has its own dead letters.
#[test]
fn the_targets_of_an_exchange_are_told_apart() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = [&ONCE[..], &["--dead-letter-exchange", "audit,dlq"]].concat();
    let broker = Broker::start(data, &options);
    let published = connect(&broker).publish_to("orders", &message(b"a"));
    published.unwrap();
    give_up(broker, data, &options, &["orders"]);

    let list = |left| {
        format!(
            "dlq: 2 dead-letter record(s)\n  stream \"orders\", exchange \"audit\": 1 record(s), {left} not redriven\n    \
             group \"workers\": 1 record(s)\n  stream \"orders\": 1 record(s), 1 not redriven\n    group \"workers\": 1 record(s)\n"
        )
    };
    assert_eq!(ironbus(data, "dlq ls"), list(1));
    let said = ironbus(data, "dlq redrive");
    let expected =
        "re-injected 0 of 0 dead-letter record(s) as 0 message(s) (0 already redriven)\n  \
                    note: there are dead letters elsewhere, `ironbus dlq ls` lists them\n";
    assert!(said.ends_with(expected), "{said}");
    let said = ironbus(data, "dlq redrive --stream orders --exchange audit");
    assert!(
        said.starts_with("dlq redrive: stream \"orders\", exchange \"audit\": re-injected 1 of 1 "),
        "{said}"
    );
    assert_eq!(ironbus(data, "dlq ls"), list(0));
    let shown = ironbus(data, "dump --dlq --stream orders --exchange audit");
    assert!(shown.ends_with(" redriven=true\n"), "{shown}");
    ironbus(data, "dlq purge --stream orders --exchange audit --force");
    assert!(!data.join(ORDERS).join("audit").exists());
    assert_eq!(ironbus(data, "dlq peek --stream orders").lines().count(), 1);
}

/// The log in this directory, which is created if there is none.
fn open_log(dir: PathBuf) -> Log<StdFs, ManualClock> {
    std::fs::create_dir_all(&dir).unwrap();
    let log = Log::open(StdFs::new(dir), ManualClock::new(), LogConfig::default());
    log.unwrap()
}

/// The directory of one of the partitions of `orders`.
fn partition(data: &Path, number: u32) -> PathBuf {
    data.join(format!("pstreams/6f7264657273/p-{number:08x}"))
}

/// Makes `orders` with three partitions, and a dead letter in each. The first one has one byte, and the last one three.
fn three_partitions(data: &Path) {
    for number in 0..3 {
        let log = open_log(partition(data, number));
        let (clock, config) = (ManualClock::new(), LogConfig::default());
        let mut sink = DlqSink::open(log.filesystem(), clock, config).unwrap();
        let source = OwnedRecord {
            offset: Offset::new(7),
            seq: Seq::new(7),
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: Bytes::new(),
            headers: Bytes::new(),
            payload: Bytes::from(vec![b'a'; number as usize + 1]),
            subject: Bytes::new(),
            stream_tag: Bytes::new(),
        };
        sink.append_poison("workers", &source, 6).unwrap();
    }
}

/// Every partition has its own dead letters, too.
#[test]
fn a_partition_can_be_picked() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    three_partitions(data);

    let listed = ironbus(data, "dlq ls");
    for number in 0..3 {
        let expected =
            format!("\n  stream \"orders\", partition {number}: 1 record(s), 1 not redriven\n");
        assert!(listed.contains(&expected), "{listed}");
    }
    let said = ironbus(data, "dlq redrive --stream orders --partition 1");
    assert!(
        said.starts_with("dlq redrive: stream \"orders\", partition 1: re-injected 1 of 1 "),
        "{said}"
    );
    let said = ironbus(data, "dlq purge --stream orders --partition 0 --force");
    assert!(
        said.starts_with("dlq purge: stream \"orders\", partition 0: dropped 1 "),
        "{said}"
    );
    let said = ironbus(data, "dlq redrive --stream orders");
    assert!(
        said.contains(
            "re-injected 1 of 2 dead-letter record(s) as 1 message(s) (1 already redriven)"
        ),
        "{said}"
    );
    for (number, expected) in [(0, vec![]), (1, vec![2]), (2, vec![3])] {
        let log = open_log(partition(data, number));
        let messages = log.read_from(Offset::ZERO, 10).unwrap();
        let sizes: Vec<_> = messages
            .iter()
            .map(|message| message.payload.len())
            .collect();
        assert_eq!(sizes, expected, "partition {number}");
    }
    // The broker finds a stream with three partitions, as before.
    let broker = Broker::start(data, &[]);
    let published = connect(&broker).publish_to("orders", &message(b"a"));
    published.unwrap();
    broker.stop();
}

/// A directory with dead letters that cannot be read, or with something else, does not hide those in the others.
#[test]
fn one_directory_does_not_hide_the_others() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    three_partitions(data);
    let (clock, config) = (ManualClock::new(), LogConfig::default());
    let log = open_log(partition(data, 1));
    drop(DlqSink::open_at(log.filesystem(), "empty", clock, config).unwrap());
    // Somebody has made a copy of some messages there.
    let mut copy = open_log(partition(data, 1).join("copy"));
    let message = Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: b"message",
    };
    copy.append(&message).unwrap();
    copy.sync().unwrap();
    drop((log, copy));
    let listed = ironbus(data, "dlq ls");
    assert!(
        !listed.contains("empty") && !listed.contains("copy"),
        "{listed}"
    );
    make_unreadable(&partition(data, 0));

    let (code, shown, complaint) = try_ironbus(data, "dlq peek --stream orders");
    assert_eq!(code, 4, "{shown}");
    let names = shown.lines().map(|line| line.split(" dlq_offset=").next());
    let expected = [
        "stream=\"orders\" partition=1",
        "stream=\"orders\" partition=2",
    ];
    assert!(names.eq(expected.map(Some)), "{shown}");
    assert!(complaint.contains("p-00000000/dlq"), "{complaint}");
    let (code, json, _) = try_ironbus(data, "verify --json");
    assert_eq!(code, 4, "{json}");
    assert!(json.contains("\"dlq_records\":2,"), "{json}");

    let before = files(&partition(data, 1));
    let command = "dlq purge --stream orders --partition 1 --exchange copy --force";
    let (code, _, complaint) = try_ironbus(data, command);
    assert_eq!(code, 1, "{complaint}");
    let expected = "p-00000001/copy: there is something else than dead letters in this directory";
    assert!(complaint.contains(expected), "{complaint}");
    let is_same = files(&partition(data, 1)) == before;
    assert!(is_same, "something was deleted");
}

/// Damages the dead letters in the directory of a log so that nobody can read them.
fn make_unreadable(log: &Path) {
    let segment = log.join("dlq/seg-0000000000000000.log");
    let segment = std::fs::OpenOptions::new().write(true).open(segment);
    segment.unwrap().write_all(&[b'?'; 80]).unwrap();
}

/// Dead letters that cannot be read are not in the way of the others, and can still be deleted. The broker has the stream
/// again after that.
#[test]
fn unreadable_dead_letters_can_be_deleted() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let broker = Broker::start(data, &ONCE);
    for stream in ["orders", "others"] {
        let published = connect(&broker).publish_to(stream, &message(b"a"));
        published.unwrap();
    }
    give_up(broker, data, &ONCE, &["orders", "others"]);
    make_unreadable(&data.join(ORDERS));

    let (code, listed, _) = try_ironbus(data, "dlq ls");
    assert_eq!(code, 4, "{listed}");
    let expected = "\n  stream \"others\": 1 record(s), 1 not redriven\n";
    assert!(
        listed.contains("\n  stream \"orders\": ") && listed.contains(expected),
        "{listed}"
    );
    let (code, json, _) = try_ironbus(data, "dlq ls --json");
    assert_eq!(code, 4, "{json}");
    let start = "{\"schema\":\"ironbus.cli.dlq-ls.v2\",\"records\":1,\"damaged_records\":0,\"logs\":[{\"stream\":\"orders\",\
                 \"partition\":null,\"exchange\":\"dlq\",\"unreadable\":\"";
    let is_told = json.starts_with(start) && json.ends_with("],\"ok\":false,\"exit_code\":4}\n");
    assert!(is_told, "{json}");
    for command in ["dlq peek", "dlq redrive"] {
        let (code, _, complaint) = try_ironbus(data, &format!("{command} --stream orders"));
        assert_eq!(code, 4, "{complaint}");
        assert!(complaint.contains(&format!("{ORDERS}/dlq")), "{complaint}");
    }
    let broker = Broker::start(data, &ONCE);
    let refused = connect(&broker).publish_to("orders", &message(b"b"));
    assert!(refused.is_err());
    broker.stop();

    let (code, _, complaint) = try_ironbus(data, "dlq purge --stream orders");
    assert_eq!(code, 1, "{complaint}");
    let expected = "would DELETE 0 dead-letter record(s) and others that cannot be read of the stream \"orders\"";
    assert!(complaint.contains(expected), "{complaint}");
    let said = ironbus(data, "dlq purge --stream orders --force");
    assert!(said.contains("(1 segment file(s) removed)"), "{said}");
    let broker = Broker::start(data, &ONCE);
    let published = connect(&broker).publish_to("orders", &message(b"b"));
    assert_eq!(published.unwrap(), 1);
    assert_eq!(consume(&broker, "orders", true), ["b"]);
    broker.stop();
}

/// What is asked for in the wrong way, or does not exist, or belongs to a running broker, is refused, and nothing changes.
#[test]
fn wrong_requests_are_refused() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let broker = Broker::start(data, &ONCE);
    let published = connect(&broker).publish_to("orders", &message(b"a"));
    published.unwrap();
    give_up(broker, data, &ONCE, &["orders"]);
    let broker = Broker::start(data, &ONCE);
    for command in ["dlq redrive", "dlq purge --force", "admin dlq-redrive"] {
        let (code, _, complaint) = try_ironbus(data, &format!("{command} --stream orders"));
        assert_eq!(code, 5, "{command}: {complaint}");
    }
    // Looking is allowed.
    assert_eq!(ironbus(data, "dlq peek --stream orders").lines().count(), 1);
    broker.stop();

    let before = files(data);
    let refuses = |command: &str, code: i32, expected: &str| {
        let (found, _, complaint) = try_ironbus(data, command);
        assert_eq!(found, code, "{command}: {complaint}");
        assert!(complaint.contains(expected), "{command}: {complaint}");
    };
    let expected = "unknown dlq subcommand `drop` (expected ls|peek|redrive|purge)";
    refuses("dlq drop", 1, expected);
    for (command, flag) in [
        ("dlq ls", "--stream"),
        ("dlq peek", "--force"),
        ("dlq redrive", "--limit"),
        ("admin dlq-redrive", "--force"),
        ("dlq purge", "--keep-timestamps"),
    ] {
        let expected = format!("unknown flag `{flag}` for {command}");
        refuses(&format!("{command} {flag} 1"), 1, &expected);
    }
    for flag in ["--stream orders", "--partition 0", "--exchange audit"] {
        refuses(&format!("dump {flag}"), 1, "are only valid with `--dlq`");
    }
    for name in ["streams", ".."] {
        let expected = format!("`--exchange` needs the name of a dead-letter target, got `{name}`");
        let command = format!("dlq purge --force --exchange {name}");
        refuses(&command, 1, &expected);
    }
    let expected = "dlq peek takes no positional arguments, got `orders`";
    refuses("dlq peek orders", 1, expected);
    let expected = "`--stream` needs a stream name";
    refuses("dlq peek --stream \u{f6}", 1, expected);
    let expected = "`--partition` needs a number, got `x`";
    refuses("dlq peek --partition x", 1, expected);
    for (selection, expected) in [
        ("--stream missing", "stream \"missing\""),
        (
            "--stream orders --partition 0",
            "stream \"orders\", partition 0",
        ),
        ("--partition 0", "default stream, partition 0"),
    ] {
        let expected = format!("there is no {expected} in ");
        for command in ["dlq peek", "dlq redrive", "dlq purge", "dlq purge --force"] {
            refuses(&format!("{command} {selection}"), 2, &expected);
        }
    }
    let missing = data.join("missing");
    for command in [
        "dlq ls",
        "dlq peek",
        "dlq redrive",
        "dlq purge",
        "dlq purge --force",
    ] {
        let (code, _, complaint) = try_ironbus(&missing, command);
        assert_eq!(code, 2, "{command}: {complaint}");
    }
    assert!(files(data) == before, "a refused command changed something");
}
