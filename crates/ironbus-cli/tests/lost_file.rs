// SPDX-License-Identifier: MIT OR Apache-2.0
//! Somebody removes the file that a running broker writes to. The broker says so, and the messages in it can be saved, as
//! docs/RECOVERY.md (section 8.7) describes it.
#![cfg(unix)]

mod broker;

use broker::{http_get, message, Broker, PATIENCE};
use ironbus_client::Client;
use std::path::Path;
use std::time::{Duration, Instant};

const FILE: &str = "seg-0000000000000000.log";

/// The payload of the next message for the group `g`.
fn next(client: &mut Client) -> Vec<u8> {
    let mut fetch = client.fetch(1).unwrap();
    fetch.messages.remove(0).payload
}

/// The file that the broker has open although it has no name any more.
fn deleted_file(broker: &Broker) -> std::path::PathBuf {
    let files = std::fs::read_dir(format!("/proc/{}/fd", broker.pid())).unwrap();
    let mut files = files.map(|file| file.unwrap().path());
    let is_deleted = |file: &std::path::PathBuf| {
        let target = std::fs::read_link(file).unwrap_or_default();
        target
            .to_string_lossy()
            .ends_with(&format!("{FILE} (deleted)"))
    };
    files.find(is_deleted).unwrap()
}

#[test]
fn messages_can_be_saved_after_their_file_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let (data, moved) = (dir.path().join("data"), dir.path().join("moved"));
    let file = data.join(FILE);
    // With such a short time, the broker looks after its files every second. The group has confirmed nothing, so its messages stay.
    let (broker, health) = Broker::start_with_health(&data, &["--max-age-ms", "8000"]);
    let mut client = broker.connect();
    client.subscribe("g").unwrap();
    client.produce(&message(b"one")).unwrap();
    assert_eq!(next(&mut client), b"one");

    let is_linux = Path::new("/proc/self/fd").exists();
    if is_linux {
        std::fs::remove_file(&file).unwrap();
    } else {
        std::fs::rename(&file, &moved).unwrap();
    }
    // Nobody knows it yet.
    client.produce(&message(b"two")).unwrap();
    let start = Instant::now();
    let why = loop {
        let (code, text) = http_get(&health, "/readyz");
        if code == 503 {
            break text;
        }
        assert!(start.elapsed() < PATIENCE, "nobody notices: {text}");
        std::thread::sleep(Duration::from_millis(20));
    };
    let expected = format!("writer frozen: {FILE} was removed or renamed");
    assert!(why.starts_with(&expected), "{why}");
    assert!(broker.connect().produce(&message(b"three")).is_err());
    assert_eq!(next(&mut client), b"two");

    if is_linux {
        std::fs::copy(deleted_file(&broker), &file).unwrap();
    } else {
        std::fs::rename(&moved, &file).unwrap();
    }
    drop((client, broker));
    let broker = Broker::start(&data, &[]);
    let mut client = broker.connect();
    client.produce(&message(b"three")).unwrap();
    client.subscribe("g").unwrap();
    for payload in ["one", "two", "three"] {
        assert_eq!(next(&mut client), payload.as_bytes());
    }
}
