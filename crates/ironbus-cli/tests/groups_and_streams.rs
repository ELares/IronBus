// SPDX-License-Identifier: MIT OR Apache-2.0
//! What an operator can do with streams and with the positions of consumer groups while the broker is stopped (#299, #586).
//! The broker goes on with what the commands leave behind.
#![cfg(unix)]

mod broker;
mod commands;

use broker::{message, Broker};
use commands::{ask, connect, fails, files, ironbus, ORDERS};
use ironbus_client::{ClientError, ServerErrorCode};
use ironbus_core::clock::ManualClock;
use ironbus_core::cursor::AckCursor;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::bindings::BINDINGS_FILE;
use ironbus_storage::checkpoint::{BindingsCheckpoint, Checkpoint};
use ironbus_storage::fs::{Filesystem as _, StdFs};
use ironbus_storage::log::{Append, LogConfig, RetentionBounds};
use ironbus_storage::naming::{MAX_GROUP_NAME_LEN, MAX_STREAM_NAME_LEN};
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::StreamId;
use std::path::Path;

/// All named streams share one log.
const SHARED: [&str; 2] = ["--storage-mode", "shared-wal"];
/// The file with the position of the group `workers`.
const WORKERS: &str = "cursor-776f726b657273.ckpt";

/// What `group ls` says about the group `workers` after [`use_every_stream`].
const DEFAULT: &str = "group \"workers\" committed=3 lag=0 (in-range)\n";
const ORDERS_GROUP: &str = "stream=\"orders\" group \"workers\" committed=3 lag=0 (in-range)\n";
const JOBS: [&str; 2] = [
    "stream=\"jobs\" partition=0 group \"workers\" committed=1 lag=0 (in-range)\n",
    "stream=\"jobs\" partition=1 group \"workers\" committed=2 lag=0 (in-range)\n",
];

/// Publishes these messages. Those of a stream with priority levels name their level, too.
fn publish(broker: &Broker, messages: &[(&str, Option<u8>, &str)]) {
    let mut client = connect(broker);
    for &(stream, level, payload) in messages {
        let message = message(payload.as_bytes());
        let published = match (stream, level) {
            ("", _) => client.produce(&message),
            (stream, None) => client.publish_to(stream, &message),
            (stream, Some(level)) => client.publish_to_with_priority(stream, level, &message),
        };
        published.unwrap();
    }
}

/// What the group `workers` gets from `stream` now, sorted. It confirms everything.
fn consume(broker: &Broker, stream: &str) -> Vec<String> {
    let mut client = connect(broker);
    match stream {
        "" => client.subscribe("workers").unwrap(),
        stream => client.subscribe_to(stream, "workers").unwrap(),
    }
    let messages = client.fetch(100).unwrap().messages;
    for message in &messages {
        assert!(client.ack(message.offset, message.generation).unwrap());
    }
    let payloads = messages.into_iter().map(|message| message.payload);
    let mut payloads: Vec<_> = payloads.map(|p| String::from_utf8(p).unwrap()).collect();
    payloads.sort();
    payloads
}

/// Leaves three messages in the default stream, three in `orders`, and one and two in the levels of `jobs`. The group
/// `workers` has confirmed all of them.
fn use_every_stream(data: &Path) {
    let broker = Broker::start(data, &[]);
    let declared = connect(&broker).declare_priority_stream("jobs", 2);
    declared.unwrap();
    let messages = [("", "a"), ("", "b"), ("", "c")];
    let orders = [("orders", "d"), ("orders", "e"), ("orders", "f")];
    let plain = [messages, orders].concat();
    let plain = plain
        .into_iter()
        .map(|(stream, payload)| (stream, None, payload));
    publish(&broker, &plain.collect::<Vec<_>>());
    let jobs = [
        ("jobs", Some(0), "g"),
        ("jobs", Some(1), "h"),
        ("jobs", Some(1), "i"),
    ];
    publish(&broker, &jobs);
    assert_eq!(consume(&broker, ""), ["a", "b", "c"]);
    assert_eq!(consume(&broker, "orders"), ["d", "e", "f"]);
    assert_eq!(consume(&broker, "jobs"), ["g", "h", "i"]);
    broker.stop();
}

/// A group has a position in each stream that it reads, and in each level of a priority stream. An operator sees all of
/// them.
#[test]
fn the_groups_of_every_stream_are_listed() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);

    let all = [DEFAULT, ORDERS_GROUP, JOBS[0], JOBS[1]].concat();
    for (command, expected) in [
        ("group ls", all.as_str()),
        ("group ls --stream ''", DEFAULT),
        ("group ls --stream jobs", &JOBS.concat()),
        ("group ls --stream jobs --partition 1", JOBS[1]),
        ("group info workers", DEFAULT),
        ("group info workers --stream orders", ORDERS_GROUP),
        ("group info workers --stream jobs --partition 0", JOBS[0]),
    ] {
        assert_eq!(ironbus(data, command), expected, "{command}");
    }
    let expected = "{\"schema\":\"ironbus.cli.group-ls.v2\",\"groups\":[\
        {\"stream\":\"\",\"partition\":null,\"group\":\"workers\",\"committed\":3,\"lag\":0,\"in_range\":true},\
        {\"stream\":\"orders\",\"partition\":null,\"group\":\"workers\",\"committed\":3,\"lag\":0,\"in_range\":true},\
        {\"stream\":\"jobs\",\"partition\":0,\"group\":\"workers\",\"committed\":1,\"lag\":0,\"in_range\":true},\
        {\"stream\":\"jobs\",\"partition\":1,\"group\":\"workers\",\"committed\":2,\"lag\":0,\"in_range\":true}],\
        \"unreadable\":[],\"unreadable_logs\":[],\"ok\":true,\"exit_code\":0}\n";
    assert_eq!(ironbus(data, "group ls --json"), expected);
    let expected = "{\"schema\":\"ironbus.cli.group-info.v2\",\"groups\":[\
        {\"stream\":\"orders\",\"partition\":null,\"group\":\"workers\",\"committed\":3,\"lag\":0,\"in_range\":true}],\
        \"unreadable\":[],\"unreadable_logs\":[],\"ok\":true,\"exit_code\":0}\n";
    let said = ironbus(data, "group info workers --stream orders --json");
    assert_eq!(said, expected);
}

/// The broker goes on from where a group was moved to, in one stream, or in one level of it.
#[test]
fn the_groups_of_every_stream_can_be_moved() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);

    let said = ironbus(data, "group reset workers --stream orders --to 1");
    let expected =
        "group reset: stream=\"orders\" group \"workers\" cursor 3 -> 1 (durable range [0, 3])\n";
    assert_eq!(said, expected);
    let command = "admin consumer-reset --group workers --stream jobs --to earliest --json";
    let expected = format!(
        "{{\"schema\":\"ironbus.cli.admin-consumer-reset.v2\",\"data_dir\":\"{}\",\"group\":\"workers\",\"logs\":[\
         {{\"stream\":\"jobs\",\"partition\":0,\"committed\":0,\"previous_committed\":1,\"earliest_retained\":0,\"head\":1}},\
         {{\"stream\":\"jobs\",\"partition\":1,\"committed\":0,\"previous_committed\":2,\"earliest_retained\":0,\"head\":2}}],\
         \"ok\":true,\"exit_code\":0}}\n",
        data.display()
    );
    assert_eq!(ironbus(data, command), expected);
    let (_, complaint) = fails(data, "group reset workers --stream jobs --to 1", 1);
    let expected = "the stream \"jobs\" has 2 partitions or levels";
    assert!(complaint.contains(expected), "{complaint}");
    let said = ironbus(
        data,
        "group reset workers --stream jobs --partition 1 --to 1",
    );
    let expected =
        "group reset: stream=\"jobs\" partition=1 group \"workers\" cursor 0 -> 1 (durable range [0, 2])\n";
    assert_eq!(said, expected);
    let said = ironbus(data, "group reset late --stream orders --to latest");
    assert!(
        said.contains("group \"late\" cursor (none) -> 3 "),
        "{said}"
    );

    let broker = Broker::start(data, &[]);
    assert!(consume(&broker, "").is_empty());
    assert_eq!(consume(&broker, "orders"), ["e", "f"]);
    assert_eq!(consume(&broker, "jobs"), ["g", "i"]);
    let mut late = connect(&broker);
    late.subscribe_to("orders", "late").unwrap();
    assert!(late.fetch(100).unwrap().messages.is_empty());
    drop(late);
    broker.stop();
}

/// Removing a group in one stream, or in one level of it, leaves its other positions alone.
#[test]
fn the_groups_of_every_stream_can_be_removed() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);

    ironbus(data, "group reset late --stream orders --to latest");
    let said = ironbus(data, "group rm late --stream orders --yes");
    let expected = "group rm: removed the position of group \"late\" in the stream \"orders\"\n";
    assert_eq!(said, expected);
    fails(data, "group info late --stream orders", 2);
    let command = "group purge workers --stream jobs --partition 1 --force --json";
    let expected =
        "{\"schema\":\"ironbus.cli.group-purge.v1\",\"stream\":\"jobs\",\"partition\":1,\
        \"group\":\"workers\",\"removed\":true,\"ok\":true,\"exit_code\":0}\n";
    assert_eq!(ironbus(data, command), expected);
    // It is enough if one of the levels has the group.
    assert_eq!(ironbus(data, "group info workers --stream jobs"), JOBS[0]);
    let said = ironbus(data, "group rm workers --stream jobs --force --json");
    let expected = "\"stream\":\"jobs\",\"partition\":null,\"group\":\"workers\",\"removed\":true";
    assert!(said.contains(expected), "{said}");
    let (_, complaint) = fails(data, "group rm workers --stream jobs --force", 2);
    let expected = "no work-group \"workers\" in the stream \"jobs\"";
    assert!(complaint.contains(expected), "{complaint}");
    let left = ironbus(data, "group ls");
    assert_eq!(left, [DEFAULT, ORDERS_GROUP].concat());
    let broker = Broker::start(data, &[]);
    assert!(consume(&broker, "orders").is_empty());
    assert_eq!(consume(&broker, "jobs"), ["g", "h", "i"]);
    broker.stop();
}

/// A stream has one log, or one for each partition or priority level.
#[test]
fn the_logs_of_every_stream_can_be_deleted() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);

    let first =
        "stream (default) records=3 range=[0, 3)\nstream \"orders\" records=3 range=[0, 3)\n";
    let jobs = "stream \"jobs\" level=0 records=1 range=[0, 1)\nstream \"jobs\" level=1 records=2 range=[0, 2)\n";
    assert_eq!(ironbus(data, "stream ls"), [first, jobs].concat());
    assert_eq!(ironbus(data, "stream info jobs"), jobs);
    let level = "{\"schema\":\"ironbus.cli.stream-info.v2\",\"logs\":[{\"stream\":\"jobs\",\"partition\":1,\"kind\":\"level\",\
        \"earliest_retained\":0,\"durable_head\":2,\"records\":2,\"has_loss\":false}],\"bindings\":[],\"ok\":true,\"exit_code\":0}\n";
    assert_eq!(
        ironbus(data, "stream info jobs --partition 1 --json"),
        level
    );
    let listed = ironbus(data, "stream ls --json");
    assert!(
        listed.starts_with(
            "{\"schema\":\"ironbus.cli.stream-ls.v2\",\"logs\":[{\"stream\":\"\",\"partition\":null,\"kind\":\"stream\","
        ),
        "{listed}"
    );
    assert_eq!(listed.matches("\"kind\":").count(), 4, "{listed}");

    let before = files(data);
    let (_, complaint) = fails(data, "stream purge jobs --partition 1", 1);
    let expected =
        "stream purge would DROP 2 record(s) of the stream \"jobs\", partition 1: pass --force";
    assert!(complaint.contains(expected), "{complaint}");
    let (_, complaint) = fails(data, "stream rm jobs", 1);
    let expected = "DROP 3 record(s) of the stream \"jobs\", its dead letters and the positions of its groups:";
    assert!(complaint.contains(expected), "{complaint}");
    assert!(files(data) == before, "nothing has changed");
    // A stream with levels exists already. It must not get another log next to them.
    let said = ironbus(data, "stream create jobs");
    assert_eq!(
        said,
        "stream create: stream \"jobs\" with 2 priority levels already exists (no change)\n"
    );
    assert!(!data.join("streams/6a6f6273").exists());

    let said = ironbus(data, "stream purge jobs --partition 1 --force --json");
    let expected = "{\"schema\":\"ironbus.cli.stream-purge.v1\",\"stream\":\"jobs\",\"partition\":1,\"records_dropped\":2,\
        \"segments_removed\":1,\"ok\":true,\"exit_code\":0}\n";
    assert_eq!(said, expected);
    let expected = "stream \"jobs\" level=0 records=1 range=[0, 1)\nstream \"jobs\" level=1 records=0 range=[2, 2)\n";
    assert_eq!(ironbus(data, "stream info jobs"), expected);
    let broker = Broker::start(data, &[]);
    publish(&broker, &[("jobs", Some(1), "j"), ("jobs", Some(0), "k")]);
    assert_eq!(consume(&broker, "jobs"), ["j", "k"]);
    broker.stop();

    let said = ironbus(data, "stream rm jobs --force");
    let expected =
        "stream rm: removed the stream \"jobs\" with 3 record(s) (2 segment file(s) removed)\n";
    assert_eq!(said, expected);
    fails(data, "stream info jobs", 2);
    fails(data, "stream rm jobs --force", 2);
    // So the name is free for a stream of another kind.
    let broker = Broker::start(data, &[]);
    publish(&broker, &[("jobs", None, "l")]);
    assert_eq!(consume(&broker, "jobs"), ["l"]);
    broker.stop();
    let expected = "stream \"jobs\" records=1 range=[0, 1)\n";
    assert_eq!(ironbus(data, "stream info jobs"), expected);
}

/// Without `--partition`, a purge deletes the messages of all partitions or levels.
#[test]
fn a_stream_with_several_logs_can_be_purged() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);

    let (_, complaint) = fails(data, "stream purge jobs", 1);
    let expected = "stream purge would DROP 3 record(s) of the stream \"jobs\": pass --force";
    assert!(complaint.contains(expected), "{complaint}");
    let said = ironbus(data, "stream purge jobs --yes");
    assert!(said.contains(" 3 record(s) "), "{said}");
    let expected = "stream \"jobs\" level=0 records=0 range=[1, 1)\nstream \"jobs\" level=1 records=0 range=[2, 2)\n";
    assert_eq!(ironbus(data, "stream info jobs"), expected);
    assert_eq!(ironbus(data, "group ls --stream jobs"), JOBS.concat());
}

/// Nothing may change under a running broker. Whoever only looks needs no lock.
#[test]
fn a_running_broker_is_left_alone() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);
    let before = files(data);
    let broker = Broker::start(data, &[]);
    for command in [
        "group reset workers --to 0",
        "group purge workers --force",
        "group rm workers --force",
        "admin consumer-reset --group workers --to 0",
        "stream create events",
        "stream bind mail.> letters",
        "stream unbind mail.> letters",
        "stream purge orders --force",
        "stream rm orders --force",
    ] {
        let (_, complaint) = fails(data, command, 5);
        let expected = "a broker holds its exclusive lock (stop the broker first)";
        assert!(complaint.contains(expected), "{command}: {complaint}");
    }
    let all = [DEFAULT, ORDERS_GROUP, JOBS[0], JOBS[1]].concat();
    assert_eq!(ironbus(data, "group ls"), all);
    assert_eq!(ironbus(data, "stream ls").lines().count(), 4);
    broker.stop();
    let after = files(data);
    assert!(before.keys().eq(after.keys()), "{:?}", after.keys());
    assert_eq!(ironbus(data, "group ls"), all);
}

/// Nobody needs a program of their own for a stream with partitions or priority levels.
#[test]
fn a_stream_can_be_created_with_partitions_or_priority_levels() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    drop(Broker::start(data, &[]));
    let said = ironbus(data, "stream create orders --partitions 3");
    assert_eq!(
        said,
        "stream create: created stream \"orders\" with 3 partitions\n"
    );
    let said = ironbus(data, "stream create jobs --priority-levels 2 --json");
    let expected =
        "{\"schema\":\"ironbus.cli.stream-create.v1\",\"stream\":\"jobs\",\"priority_levels\":2,\
                    \"created\":true,\"ok\":true,\"exit_code\":0}\n";
    assert_eq!(said, expected);
    let said = ironbus(data, "stream create mail --partitions 1");
    assert_eq!(said, "stream create: created stream \"mail\"\n");

    let before = files(data);
    for same in ["orders", "orders --partitions 3"] {
        let said = ironbus(data, &format!("stream create {same}"));
        let expected =
            "stream create: stream \"orders\" with 3 partitions already exists (no change)\n";
        assert_eq!(said, expected);
        let said = ironbus(data, &format!("stream create {same} --json"));
        assert!(
            said.contains("\"partitions\":3,\"created\":false,"),
            "{said}"
        );
    }
    for (other, expected) in [
        (
            "orders --partitions 1",
            "\"orders\" already exists, with 3 partitions",
        ),
        (
            "orders --partitions 4",
            "\"orders\" already exists, with 3 partitions",
        ),
        (
            "orders --priority-levels 3",
            "\"orders\" already exists, with 3 partitions",
        ),
        (
            "jobs --partitions 2",
            "\"jobs\" already exists, with 2 priority levels",
        ),
        (
            "mail --partitions 2",
            "\"mail\" already exists, without partitions or priority levels",
        ),
    ] {
        let expected = format!("stream {expected}, and that never changes");
        refuses(data, &format!("stream create {other}"), 1, &expected);
    }
    assert!(files(data) == before, "nothing has changed");

    let broker = Broker::start(data, &[]);
    publish(
        &broker,
        &[("jobs", Some(0), "low"), ("jobs", Some(1), "high")],
    );
    for partition in 0..3 {
        publish(&broker, &[("orders", None, "to one after the other")]);
        let command = format!("sub --stream orders --partition {partition} --group x --ack");
        let (code, said, complaint) = ask(&broker, &command);
        assert_eq!(code, 0, "{complaint}");
        assert!(
            said.contains("to one after the other"),
            "{partition}: {said}"
        );
    }
    assert_eq!(consume(&broker, "jobs"), ["high", "low"]);
    broker.stop();
}

/// The same while the broker runs. It can be anywhere, so this also works on other systems.
#[test]
fn a_running_broker_can_be_asked_for_a_stream() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &["--max-streams", "8"]);
    let place = format!("(broker at {})", broker.addr());
    for (stream, parts, layout, in_json) in [
        (
            "orders",
            "--partitions 3",
            " with 3 partitions",
            "\"partitions\":3,",
        ),
        (
            "jobs",
            "--priority-levels 2",
            " with 2 priority levels",
            "\"priority_levels\":2,",
        ),
        ("mail", "", "", ""),
    ] {
        let run = |arguments: &str| {
            let command = format!("stream create {stream} {arguments}");
            let (code, said, complaint) = ask(&broker, &command);
            assert_eq!(code, 0, "{command}: {complaint}");
            said
        };
        let expected = format!("stream create: created stream {stream:?}{layout} {place}\n");
        assert_eq!(run(parts), expected);
        for parts in [parts, ""] {
            let expected = format!(
                "stream create: stream {stream:?}{layout} already exists (no change) {place}\n"
            );
            assert_eq!(run(parts), expected);
            let expected = format!(
                "{{\"schema\":\"ironbus.cli.stream-create.v1\",\"stream\":\"{stream}\",{in_json}\
                 \"created\":false,\"ok\":true,\"exit_code\":0}}\n"
            );
            assert_eq!(run(&format!("{parts} --json")), expected);
        }
    }
    publish(
        &broker,
        &[("jobs", Some(0), "low"), ("jobs", Some(1), "high")],
    );
    assert_eq!(consume(&broker, "jobs"), ["high", "low"]);

    for (wrong, code, expected) in [
        (
            "orders --partitions 4",
            1,
            "\"orders\" already exists, with 3 partitions",
        ),
        (
            "jobs --partitions 1",
            1,
            "\"jobs\" already exists, with 2 priority levels",
        ),
        ("more --partitions 8", 70, "there is room for 2"),
        (
            "more --encryption-key-file key",
            1,
            "only takes `--encryption-key-file` with `--data-dir`",
        ),
        (
            "more --partitions 0",
            1,
            "`--partitions` takes a number from 1 to 4096, got 0",
        ),
        ("more --partitions 4097", 1, "from 1 to 4096, got 4097"),
        ("more --priority-levels 1", 1, "from 2 to 256, got 1"),
        ("more --priority-levels 257", 1, "from 2 to 256, got 257"),
        (
            "more --partitions 2 --priority-levels 2",
            1,
            "either `--partitions` or `--priority-levels`",
        ),
        ("more --data-dir x", 1, "they do not go together"),
    ] {
        let (found, said, complaint) = ask(&broker, &format!("stream create {wrong}"));
        assert_eq!(found, code, "{wrong}: {said}{complaint}");
        assert!(
            said.is_empty() && complaint.contains(expected),
            "{wrong}: {complaint}"
        );
    }
    let (code, _, complaint) = ask(&broker, "stream ls");
    assert_eq!(code, 1);
    assert!(complaint.contains("unknown flag `--addr`"), "{complaint}");

    broker.stop();
    // Nobody listens there. Another test could have got the address of the broker by now.
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(["stream", "create", "more", "--addr", "127.0.0.1:1"])
        .env("IRONBUS_CONFIG", "/nowhere/contexts.toml")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(5), "{output:?}");
    let complaint = String::from_utf8(output.stderr).unwrap();
    let expected = "(for a broker that is not running, pass `--data-dir <dir>`)";
    assert!(complaint.contains(expected), "{complaint}");
    assert_eq!(ironbus(data.path(), "stream ls").lines().count(), 7);
}

/// If all named streams share one log, a stream must not get one of its own, because the broker does not start then.
#[test]
fn a_stream_can_be_created_next_to_a_shared_log() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let broker = Broker::start(data, &SHARED);
    publish(
        &broker,
        &[
            ("", None, "a"),
            ("orders", None, "b"),
            ("orders", None, "c"),
        ],
    );
    broker.stop();

    let said = ironbus(data, "stream create events");
    assert_eq!(said, "stream create: created stream \"events\"\n");
    let expected = "so a stream cannot have partitions or priority levels";
    refuses(data, "stream create more --partitions 2", 1, expected);
    let said = ironbus(data, "stream bind mail.> letters --json");
    let expected = "\"target_declared\":true,\"newly_bound\":true,\"route_persisted\":true,";
    assert!(said.contains(expected), "{said}");
    let said = ironbus(data, "stream create events");
    assert_eq!(
        said,
        "stream create: stream \"events\" already exists (no change)\n"
    );
    // The default stream needs nothing.
    let said = ironbus(data, "stream bind fax.> ''");
    let expected = "stream bind: subject \"fax.>\" bound to stream (default)\n";
    assert_eq!(said, expected);
    // After a restore, this one has no directory, because a backup leaves out empty ones.
    std::fs::remove_dir(data.join(ORDERS)).unwrap();
    let (_, complaint) = fails(data, "group rm workers --stream orders --force", 2);
    let expected = "no work-group \"workers\" in the stream \"orders\"";
    assert!(complaint.contains(expected), "{complaint}");
    let said = ironbus(data, "stream create orders");
    assert_eq!(
        said,
        "stream create: stream \"orders\" already exists (no change)\n"
    );
    let expected = "stream (default) records=1 range=[0, 1)\nstream \"events\" records=0 range=[0, 0)\n\
                    stream \"letters\" records=0 range=[0, 0)\nstream \"orders\" records=2 range=[0, 2)\n\
                    subject \"mail.>\" stream=\"letters\"\nsubject \"fax.>\" stream=(default)\n";
    assert_eq!(ironbus(data, "stream ls"), expected);

    // Nor has the group a position yet.
    assert_eq!(
        ironbus(data, "group ls"),
        "no work-groups (no durable cursor checkpoints)\n"
    );
    let said = ironbus(data, "group reset workers --stream orders --to 1");
    let expected = "group reset: stream=\"orders\" group \"workers\" cursor (none) -> 1 (durable range [0, 2])\n";
    assert_eq!(said, expected);
    let broker = Broker::start(data, &SHARED);
    publish(&broker, &[("events", None, "d")]);
    assert_eq!(consume(&broker, "events"), ["d"]);
    assert_eq!(consume(&broker, "orders"), ["c"]);
    broker.stop();
    let expected = "stream=\"events\" group \"workers\" committed=1 lag=0 (in-range)\n\
                    stream=\"orders\" group \"workers\" committed=2 lag=0 (in-range)\n";
    assert_eq!(ironbus(data, "group ls"), expected);
    ironbus(data, "verify");
}

/// Subjects can be bound while no broker is running, and the broker finds them then, as if a client had bound them. The other
/// way round, the commands see what the clients did.
#[test]
fn a_subject_can_be_bound_without_a_broker() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    for (command, expected) in [
        (
            "bind fax.> ''",
            "stream bind: subject \"fax.>\" bound to stream (default)\n",
        ),
        (
            "bind mail.> letters",
            "stream bind: created stream \"letters\"\nstream bind: subject \"mail.>\" bound to stream \"letters\"\n",
        ),
        (
            "bind mail.> letters",
            "stream bind: subject \"mail.>\" was already bound to stream \"letters\"\n",
        ),
        (
            "bind sms.* letters",
            "stream bind: subject \"sms.*\" bound to stream \"letters\"\n",
        ),
        (
            "unbind mail.> letters",
            "stream unbind: subject \"mail.>\" is no longer bound to stream \"letters\"\n",
        ),
    ] {
        assert_eq!(ironbus(data, &format!("stream {command}")), expected);
    }
    for (command, expected) in [
        (
            "stream unbind mail.> letters",
            "subject \"mail.>\" is not bound to stream \"letters\"",
        ),
        (
            "stream unbind sms.* ''",
            "subject \"sms.*\" is not bound to stream (default)",
        ),
    ] {
        refuses(data, command, 2, expected);
    }

    let broker = Broker::start(data, &[]);
    let mut client = connect(&broker);
    for (subject, is_bound) in [("fax.a", true), ("sms.b", true), ("mail.c", false)] {
        let published = client.publish_subject(subject, &message(subject.as_bytes()));
        assert_eq!(published.is_ok(), is_bound, "{subject}: {published:?}");
    }
    client.bind_subject("orders", "order.>").unwrap();
    assert!(client.unbind_subject("", "fax.>").unwrap());
    assert_eq!(consume(&broker, "letters"), ["sms.b"]);
    broker.stop();

    let letters = "stream \"letters\" records=1 range=[0, 1)\n";
    let expected = format!(
        "stream (default) records=1 range=[0, 1)\n{letters}stream \"orders\" records=0 range=[0, 0)\n\
         subject \"sms.*\" stream=\"letters\"\nsubject \"order.>\" stream=\"orders\"\n"
    );
    assert_eq!(ironbus(data, "stream ls"), expected);
    let expected = format!("{letters}subject \"sms.*\" stream=\"letters\"\n");
    assert_eq!(ironbus(data, "stream info letters"), expected);
    let said = ironbus(data, "stream ls --json");
    let expected = "\"bindings\":[{\"subject\":\"sms.*\",\"stream\":\"letters\"},\
                    {\"subject\":\"order.>\",\"stream\":\"orders\"}],\"ok\":true,";
    assert!(said.contains(expected), "{said}");
    let said = ironbus(data, "stream unbind order.> orders --json");
    let expected = "{\"schema\":\"ironbus.cli.stream-unbind.v1\",\"subject\":\"order.>\",\"stream\":\"orders\",\
                    \"ok\":true,\"exit_code\":0}\n";
    assert_eq!(said, expected);
}

/// If the bindings are damaged, the commands say so, and a subject can be bound again. What a newer version has written is
/// left alone.
#[test]
fn bindings_that_cannot_be_read_are_reported() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    for subject in ["mail.>", "sms.>"] {
        ironbus(data, &format!("stream bind {subject} letters"));
    }
    let letters = "stream \"letters\" records=0 range=[0, 0)\n";
    let all = format!("stream (default) records=0 range=[0, 0)\n{letters}");
    let file = data.join(BINDINGS_FILE);
    // Both copies in the file get a wrong byte.
    let mut content = std::fs::read(&file).unwrap();
    for start in [0, content.len() / 2] {
        content[start + 12] ^= 1;
    }
    std::fs::write(&file, &content).unwrap();
    let are_lost =
        "it is lost which subjects were bound to which streams, because bindings.ckpt is damaged";
    for (command, expected) in [("stream ls", &all[..]), ("stream info letters", letters)] {
        let (said, complaint) = fails(data, command, 3);
        assert_eq!(said, expected, "{command}");
        assert!(complaint.contains(are_lost), "{command}: {complaint}");
    }
    let (said, _) = fails(data, "stream ls --json", 3);
    let expected = "\"bindings\":null,\"ok\":false,\"exit_code\":3}";
    assert!(said.contains(expected), "{said}");
    refuses(data, "stream unbind sms.> letters", 3, are_lost);
    let (said, complaint) = fails(data, "stream bind fax.> letters", 3);
    let expected = "stream bind: subject \"fax.>\" bound to stream \"letters\"\n";
    assert_eq!(said, expected);
    assert!(complaint.contains(are_lost), "{complaint}");
    let expected = format!("{letters}subject \"fax.>\" stream=\"letters\"\n");
    assert_eq!(ironbus(data, "stream info letters"), expected);

    let fs = StdFs::new(data.to_path_buf());
    let (mut newer, _) = BindingsCheckpoint::open(fs.open(BINDINGS_FILE).unwrap()).unwrap();
    newer.write(&[2, 0, 0]).unwrap();
    let before = files(data);
    for command in [
        "stream bind fax.> orders",
        "stream unbind fax.> letters",
        "stream ls",
    ] {
        let (_, complaint) = fails(data, command, 4);
        assert!(
            complaint.contains("cannot be used"),
            "{command}: {complaint}"
        );
    }
    assert!(files(data) == before, "a refused command changed something");
}

/// The positions in the streams of a shared log are checked like all others. So is what the broker needs to know the
/// offsets there.
#[test]
fn verify_checks_the_streams_in_a_shared_log() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let fs = StdFs::new(data.to_path_buf());
    let config = LogConfig::new(4096).unwrap();
    let (mut shared, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
    for number in 0..200u32 {
        let name = if number % 2 == 0 { "orders" } else { "others" };
        let id = StreamId::named(name).unwrap();
        shared.declare(&id).unwrap();
        let record = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &[b'x'; 100],
        };
        shared.append_to(&id, &record).unwrap();
    }
    shared.sync().unwrap();
    let bounds = RetentionBounds {
        max_messages: 100,
        ..RetentionBounds::default()
    };
    let done = shared.housekeep(bounds, shared.synced_offset());
    assert!(done.reaped.segments_reaped > 0);
    drop(shared);

    for stream in ["orders", "others"] {
        ironbus(
            data,
            &format!("group reset workers --stream {stream} --to latest"),
        );
    }
    let said = ironbus(data, "verify");
    assert!(said.contains(" 2 cursor(s) in range"), "{said}");
    let mut position = Vec::new();
    AckCursor::resume(Offset::new(101)).encode_snapshot(&mut position);
    let file = fs
        .subdir("streams")
        .unwrap()
        .subdir("6f7264657273")
        .unwrap();
    let (mut checkpoint, _) = Checkpoint::open(file.open(WORKERS).unwrap()).unwrap();
    checkpoint.write(&position).unwrap();
    let (said, _) = fails(data, "verify", 3);
    let expected = "stream \"orders\" in streams/6f7264657273: cursor group=workers committed=101 is past the end";
    assert!(said.contains(expected), "{said}");
    std::fs::write(data.join(ORDERS).join(WORKERS), [0xff; 156]).unwrap();
    let (said, _) = fails(data, "verify", 3);
    let expected = "cursor group=workers is damaged: its position is lost, and it gets all messages again unless \
                    `ironbus admin consumer-reset` sets one";
    assert!(said.contains(expected), "{said}");
    let (said, _) = fails(data, "group ls", 3);
    let expected = "stream=\"others\" group \"workers\" committed=100 lag=0 (in-range)\nstream=\"orders\" group \"workers\" is damaged: ";
    assert!(said.starts_with(expected), "{said}");
    ironbus(
        data,
        "admin consumer-reset --stream orders --group workers --to latest",
    );
    ironbus(data, "verify");

    for file in ["reap-0.ckpt", "reap-1.ckpt"] {
        std::fs::remove_file(data.join("shared-wal").join(file)).unwrap();
    }
    for command in ["verify", "stream ls", "group ls", "stream info orders"] {
        let (said, complaint) = fails(data, command, 4);
        let expected = format!("corrupt data directory at {}/shared-wal: ", data.display());
        assert!(
            (said + &complaint).contains(&expected),
            "{command}: {complaint}"
        );
    }
    let expected = "stream (default) records=0 range=[0, 0)\n";
    assert_eq!(ironbus(data, "stream info ''"), expected);
}

/// A log that cannot be read does not hide the others. The positions in it stay as they are.
#[test]
fn an_unreadable_log_does_not_hide_the_others() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);
    let level = data.join("prstreams/6a6f6273/p-00000001");
    for dir in [data.join(ORDERS), level] {
        // The only segment has the name of another one now, so nobody knows what is missing.
        let segment = |number| dir.join(format!("seg-{number:016x}.log"));
        std::fs::rename(segment(0), segment(1)).unwrap();
    }
    let before = files(data);

    let (said, complaint) = fails(data, "stream ls", 4);
    let lines: Vec<_> = said.lines().collect();
    assert_eq!(lines.len(), 4, "{said}");
    assert_eq!(lines[0], "stream (default) records=3 range=[0, 3)");
    assert!(
        lines[1].starts_with("stream \"orders\" cannot be read: corrupt data directory at "),
        "{said}"
    );
    assert_eq!(lines[2], "stream \"jobs\" level=0 records=1 range=[0, 1)");
    assert!(
        lines[3].starts_with("stream \"jobs\" level=1 cannot be read: "),
        "{said}"
    );
    assert!(complaint.contains(ORDERS), "{complaint}");
    let (said, _) = fails(data, "stream info jobs --json", 4);
    assert!(said.contains("\"records\":1,\"has_loss\":false},{\"stream\":\"jobs\",\"partition\":1,\"kind\":\"level\",\"unreadable\":\""), "{said}");
    assert!(said.ends_with("\"ok\":false,\"exit_code\":4}\n"), "{said}");

    let (said, _) = fails(data, "group ls", 4);
    let lines: Vec<_> = said.lines().collect();
    assert_eq!(lines.len(), 4, "{said}");
    assert_eq!(
        lines[1],
        "stream=\"jobs\" partition=0 group \"workers\" committed=1 lag=0 (in-range)"
    );
    assert!(
        lines[2].starts_with("stream \"orders\": corrupt data directory at "),
        "{said}"
    );
    assert!(
        lines[3].starts_with("stream \"jobs\", level 1: corrupt data directory at "),
        "{said}"
    );
    let (said, _) = fails(data, "group info workers --stream orders --json", 4);
    assert!(said.contains("\"groups\":[],\"unreadable\":[],\"unreadable_logs\":[{\"stream\":\"orders\",\"partition\":null,\"unreadable\":\""), "{said}");
    // All or nothing.
    fails(data, "group reset workers --stream jobs --to earliest", 4);
    assert!(files(data) == before, "nothing has changed");
    // A damaged position is the smaller problem.
    std::fs::write(data.join(WORKERS), [0xff; 156]).unwrap();
    let (said, _) = fails(data, "group ls", 4);
    assert!(said.contains("\ngroup \"workers\" is damaged: "), "{said}");
    fails(data, "group ls --stream ''", 3);

    let (_, complaint) = fails(data, "stream rm jobs", 1);
    let expected = "would DROP an unknown number of records (stream \"jobs\", level 1: ";
    assert!(complaint.contains(expected), "{complaint}");
    ironbus(data, "group rm workers --stream orders --force");
    let said = ironbus(data, "stream rm jobs --force");
    assert!(
        said.contains(" with an unknown number of records ("),
        "{said}"
    );
    ironbus(data, "stream rm orders --force");
    let broker = Broker::start(data, &[]);
    publish(&broker, &[("orders", None, "j")]);
    assert_eq!(consume(&broker, "orders"), ["j"]);
    broker.stop();
}

/// Runs a command that prints nothing, and complains with `expected`.
fn refuses(data: &Path, command: &str, code: i32, expected: &str) {
    let (printed, complaint) = fails(data, command, code);
    assert_eq!(printed, "", "{command}");
    assert!(complaint.contains(expected), "{command}: {complaint}");
}

/// A command with a mistake changes nothing.
#[test]
fn wrong_commands_are_refused() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);
    let before = files(data);
    let refuses = |command: &str, code, expected: &str| refuses(data, command, code, expected);
    for (command, flag) in [
        ("group ls", "--force"),
        ("group info", "--to"),
        ("group reset", "--force"),
        ("group rm", "--exchange"),
        ("admin consumer-reset", "--force"),
        ("stream ls", "--stream"),
        ("stream info", "--force"),
        ("stream create", "--partition"),
        ("stream bind", "--force"),
        ("stream purge", "--stream"),
        ("stream rm", "--partition"),
    ] {
        let expected = format!("unknown flag `{flag}` for {command}");
        refuses(&format!("{command} {flag} 1"), 1, &expected);
    }
    for (command, expected) in [
        ("group drop", "unknown group subcommand `drop`"),
        ("stream drop", "unknown stream subcommand `drop`"),
        (
            "group ls x",
            "group ls takes no positional arguments, got `x`",
        ),
        (
            "stream bind x",
            "stream bind takes 2 positional argument(s), got 1",
        ),
        ("group ls --partition 0", "group ls needs `--stream <name>`"),
        (
            "group reset x",
            "group reset requires `--to <offset|earliest|latest>`",
        ),
        ("group reset x --to 4", "durable range"),
        (
            "group reset '' --stream orders --to 0",
            "which only the default stream has",
        ),
        ("admin consumer-reset --to 0", "requires `--group <name>`"),
        ("group rm workers", "pass --force (or --yes) to confirm"),
        (
            "stream rm '' --force",
            "stream rm cannot target the default stream",
        ),
        (
            "stream purge '' --force",
            "stream purge cannot target the default stream",
        ),
        ("stream create ''", "the default stream \"\" always exists"),
        (
            "stream bind a..b orders",
            "invalid subject pattern \"a..b\"",
        ),
        (
            "stream unbind a..b orders",
            "invalid subject pattern \"a..b\"",
        ),
    ] {
        refuses(command, 1, expected);
    }
    assert!(files(data) == before, "a refused command changed something");
}

/// There is only space for so many bindings. If there is none for another one, its stream is not created either.
#[test]
fn a_binding_without_space_changes_nothing() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    drop(Broker::start(data, &[]));
    ironbus(data, &format!("stream bind {} orders", "a".repeat(40_000)));
    let before = files(data);
    let command = format!("stream bind {} bills", "b".repeat(40_000));
    let (printed, complaint) = fails(data, &command, 1);
    assert!(printed.is_empty(), "{printed}");
    assert!(
        complaint.contains("the subject cannot be bound: "),
        "{complaint}"
    );
    assert!(files(data) == before, "a refused command changed something");
}

/// Nor does a command for something that does not exist.
#[test]
fn what_does_not_exist_is_not_found() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    use_every_stream(data);
    let before = files(data);
    let refuses = |command: &str, code, expected: &str| refuses(data, command, code, expected);
    for (selection, expected) in [
        ("--stream missing", "stream \"missing\""),
        (
            "--stream orders --partition 0",
            "stream \"orders\", partition 0",
        ),
        (
            "--stream jobs --partition 2",
            "stream \"jobs\", partition 2",
        ),
        ("--partition 0", "default stream, partition 0"),
    ] {
        let expected = format!("there is no {expected} in ");
        for command in ["info workers", "reset workers --to 0", "rm workers --force"] {
            refuses(&format!("group {command} {selection}"), 2, &expected);
        }
    }
    for command in ["stream info", "stream purge --force", "stream purge"] {
        refuses(
            &format!("{command} missing"),
            2,
            "there is no stream \"missing\" in ",
        );
        let expected = "there is no stream \"jobs\", partition 2 in ";
        refuses(&format!("{command} jobs --partition 2"), 2, expected);
    }
    for command in ["group info ghost", "group rm ghost --force --stream jobs"] {
        refuses(command, 2, "no work-group \"ghost\" in the ");
    }
    let missing = data.join("missing");
    for command in [
        "group ls",
        "group info workers",
        "group reset workers --to 0",
        "group rm workers --force",
        "stream ls",
        "stream info orders",
        "stream create orders",
        "stream bind x orders",
        "stream unbind x orders",
        "stream purge orders",
        "stream rm orders --force",
    ] {
        fails(&missing, command, 2);
    }
    assert!(files(data) == before, "a refused command changed something");
}

/// The names of streams and groups are parts of file names. The longest ones that the broker allows fit there, and longer
/// ones are refused for what they are.
#[test]
fn the_longest_names_can_be_used() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let stream = "s".repeat(MAX_STREAM_NAME_LEN);
    let group = "g".repeat(MAX_GROUP_NAME_LEN);
    let settings = ["--checkpoint-interval", "1"];

    let broker = Broker::start(&data, &settings);
    publish(&broker, &[("", None, "one"), (&stream, None, "one")]);
    let mut client = connect(&broker);
    for stream in ["", &stream] {
        client.subscribe_to(stream, &group).unwrap();
        let messages = client.fetch(10).unwrap().messages;
        let [message] = messages.as_slice() else {
            panic!("{messages:?}")
        };
        assert!(client.ack(message.offset, message.generation).unwrap());
        let refused = client.subscribe_to(stream, &format!("{group}g"));
        assert_eq!(code(refused), Some(ServerErrorCode::InvalidGroupName));
    }
    let refused = client.publish_to(&format!("{stream}s"), &message(b"one"));
    assert_eq!(code(refused), Some(ServerErrorCode::InvalidStreamName));
    broker.stop();

    let position = format!("group \"{group}\" committed=1 lag=0 (in-range)\n");
    let expected = format!("{position}stream=\"{stream}\" {position}");
    assert_eq!(ironbus(&data, "group ls"), expected);
    let (_, complaint) = fails(&data, &format!("stream create {stream}s"), 1);
    assert!(complaint.contains("1 to 127 "), "{complaint}");
}

fn code<T: std::fmt::Debug>(answer: Result<T, ClientError>) -> Option<ServerErrorCode> {
    match answer {
        Err(ClientError::Server(error)) => error.code(),
        other => panic!("{other:?}"),
    }
}
