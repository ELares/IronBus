// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the offline commands that delete messages, streams and groups leave behind (#586).
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::{Client, ClientConfig, Fetch};
use std::path::Path;
use std::process::{Command, Output};

/// The directory of the stream `orders`.
const ORDERS: &str = "streams/6f7264657273";
/// What the files of the group `workers` have in their names.
const WORKERS: &str = "776f726b657273";

/// Runs an offline command.
fn try_ironbus(data: &Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(arguments)
        .arg("--data-dir")
        .arg(data)
        .output()
        .unwrap()
}

/// Runs an offline command, and returns what it prints.
fn ironbus(data: &Path, arguments: &[&str]) -> String {
    let output = try_ironbus(data, arguments);
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn connect(broker: &Broker) -> Client {
    broker.connect_with(ClientConfig {
        understands_streams: true,
        ..ClientConfig::default()
    })
}

/// Publishes some messages to `stream`, and returns their offsets.
fn publish(broker: &Broker, stream: &str, payloads: &[&str]) -> Vec<u64> {
    let mut client = connect(broker);
    let publish = |payload: &&str| client.publish_to(stream, &message(payload.as_bytes()));
    payloads.iter().map(publish).map(Result::unwrap).collect()
}

/// Fetches what the group `workers` gets of `stream` now, and confirms the first `acked` messages.
fn consume(broker: &Broker, stream: &str, acked: usize) -> Vec<String> {
    let mut client = connect(broker);
    client.subscribe_to(stream, "workers").unwrap();
    let Fetch { messages, .. } = client.fetch(100).unwrap();
    for m in messages.iter().take(acked) {
        assert!(client.ack(m.offset, m.generation).unwrap());
    }
    let payloads = messages.into_iter().map(|m| m.payload);
    payloads.map(|p| String::from_utf8(p).unwrap()).collect()
}

/// The saved positions of consumers must not hide what comes after a purge.
#[test]
fn consumers_get_what_is_published_after_a_purge() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let broker = Broker::start(data, &[]);
    publish(&broker, "orders", &["a", "b", "c", "d", "e"]);
    assert_eq!(consume(&broker, "orders", 4).len(), 5);
    broker.stop();

    let said = ironbus(data, &["stream", "purge", "orders", "--force"]);
    assert!(said.contains("5 record(s)"), "{said}");
    let info = ironbus(data, &["stream", "info", "orders"]);
    assert!(info.contains("records=0"), "{info}");
    // The group had not confirmed one of the deleted messages, which is no damage.
    let report = ironbus(data, &["verify"]);
    let is_told = report.contains("0 cursor(s) in range") && report.contains("note: 1 cursor(s)");
    assert!(is_told, "{report}");
    let broker = Broker::start(data, &[]);
    assert_eq!(publish(&broker, "orders", &["f", "g"]), [5, 6]);
    broker.stop();
    // Nobody has got the messages yet.
    let broker = Broker::start(data, &[]);
    assert_eq!(consume(&broker, "orders", 2), ["f", "g"]);
    broker.stop();
}

/// A removed stream leaves nothing behind, so that another one can have its name.
#[test]
fn a_removed_stream_is_gone() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    // Whoever gets a message a second time gets it for the last time.
    let options = ["--max-deliver", "1", "--visibility-timeout-ms", "50"];
    let broker = Broker::start(data, &options);
    connect(&broker).bind_subject("orders", "order.*").unwrap();
    publish(&broker, "orders", &["a", "b", "c"]);
    assert_eq!(consume(&broker, "orders", 2).len(), 3);
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(consume(&broker, "orders", 0).is_empty());
    publish(&broker, "others", &["x"]);
    broker.stop();
    assert!(data.join(ORDERS).join("dlq").is_dir());

    let said = ironbus(data, &["stream", "rm", "orders", "--force"]);
    assert!(said.contains("3 record(s)"), "{said}");
    assert!(!data.join(ORDERS).exists());
    let streams = ironbus(data, &["stream", "ls"]);
    assert!(!streams.contains("orders"), "{streams}");
    assert!(streams.contains("others"), "{streams}");
    ironbus(data, &["verify"]);
    let again = try_ironbus(data, &["stream", "rm", "orders", "--force"]);
    assert_eq!(again.status.code(), Some(2), "{again:?}");

    // The subject still belongs to it, so the next message with that subject creates it again.
    let broker = Broker::start(data, &options);
    let first = connect(&broker).publish_subject("order.new", &message(b"d"));
    assert_eq!(first.unwrap(), 0);
    assert_eq!(publish(&broker, "orders", &["e"]), [1]);
    assert_eq!(consume(&broker, "orders", 2), ["d", "e"]);
    assert_eq!(consume(&broker, "others", 1), ["x"]);
    broker.stop();
}

/// If a whole segment is missing, the broker starts without the stream, and only this makes the name usable again.
#[test]
fn a_stream_that_cannot_be_opened_can_be_removed() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = ["--max-segment-bytes", "4096"];
    let broker = Broker::start(data, &options);
    publish(&broker, "orders", &["message"; 200]);
    broker.stop();
    let segment = data.join(ORDERS).join("seg-0000000000000001.log");
    std::fs::remove_file(segment).unwrap();

    let unconfirmed = try_ironbus(data, &["stream", "rm", "orders"]);
    assert_eq!(unconfirmed.status.code(), Some(1), "{unconfirmed:?}");
    let text = String::from_utf8(unconfirmed.stderr).unwrap();
    assert!(text.contains("an unknown number of records"), "{text}");
    let purged = try_ironbus(data, &["stream", "purge", "orders", "--force"]);
    assert_eq!(purged.status.code(), Some(4), "{purged:?}");
    let said = ironbus(data, &["stream", "rm", "orders", "--force", "--json"]);
    let is_told = said.contains(r#""records_dropped":0,"#) && said.contains(r#","unreadable":""#);
    assert!(is_told, "{said}");

    let broker = Broker::start(data, &options);
    assert_eq!(publish(&broker, "orders", &["a"]), [0]);
    broker.stop();
}

/// Retention keeps the messages that a group has not confirmed yet, but not for a group that is gone.
#[test]
fn a_removed_group_keeps_no_messages() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = ["--max-segment-bytes", "4096", "--max-messages", "10"];
    let broker = Broker::start(data, &options);
    publish(&broker, "", &["a", "b", "c", "d", "e"]);
    assert_eq!(consume(&broker, "", 3).len(), 5);
    broker.stop();

    ironbus(data, &["group", "rm", "workers", "--force"]);
    let files = std::fs::read_dir(data).unwrap();
    let mut names = files.map(|file| file.unwrap().file_name());
    let left = names.find(|name| name.to_string_lossy().contains(WORKERS));
    assert_eq!(left, None);
    let broker = Broker::start(data, &options);
    publish(&broker, "", &["message"; 200]);
    broker.stop();
    assert!(!data.join("seg-0000000000000000.log").exists());
}

/// Whoever resets a group wants it to get the messages again, and not to lose them to the dead letters.
#[test]
fn a_reset_group_gets_a_message_as_often_as_a_new_one() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = ["--max-deliver", "2", "--visibility-timeout-ms", "50"];
    let broker = Broker::start(data, &options);
    publish(&broker, "", &["a"]);
    assert_eq!(consume(&broker, "", 0), ["a"]);
    broker.stop();

    ironbus(
        data,
        &[
            "admin",
            "consumer-reset",
            "--group",
            "workers",
            "--to",
            "earliest",
        ],
    );
    let broker = Broker::start(data, &options);
    for _ in 0..2 {
        assert_eq!(consume(&broker, "", 0), ["a"]);
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    assert!(consume(&broker, "", 0).is_empty());
    broker.stop();
}

/// The messages of all streams are in one log then, and cannot be deleted one stream at a time.
#[test]
fn a_stream_in_a_shared_log_is_not_said_to_be_deleted() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = ["--storage-mode", "shared-wal"];
    let broker = Broker::start(data, &options);
    publish(&broker, "orders", &["a"]);
    broker.stop();
    for verb in ["purge", "rm"] {
        let output = try_ironbus(data, &["stream", verb, "orders", "--force"]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.contains("share"), "{text}");
    }
    let broker = Broker::start(data, &options);
    assert_eq!(consume(&broker, "orders", 1), ["a"]);
    broker.stop();
}
