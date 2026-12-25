// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a broker does when its disk is full (#867).
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::{Client, ClientConfig, ClientError, ServerErrorCode};
use ironbus_storage::io::DiskSpace;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// 96 kB that no compression makes smaller, neither in the broker nor in the file system.
fn random(number: u64) -> Vec<u8> {
    let mut state = number.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let words = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    });
    words.take(12_000).flatten().collect()
}

/// `stream` is "" for the default stream, which has a group commit.
fn connect(broker: &Broker, stream: &str, group: &str) -> Client {
    let mut client = broker.connect_with(ClientConfig {
        understands_streams: true,
        ..ClientConfig::default()
    });
    if !stream.is_empty() {
        client.declare_stream(stream).unwrap();
    }
    client.subscribe_to(stream, group).unwrap();
    client
}

/// Whether the broker takes the message. The only reason not to is that there is no space.
fn publish(client: &mut Client, stream: &str, number: u64) -> bool {
    match client.publish_to(stream, &message(&random(number))) {
        Ok(offset) => {
            assert_eq!(offset, number);
            true
        }
        Err(ClientError::Server(e)) => {
            assert_eq!(e.code(), Some(ServerErrorCode::AtCapacity), "{e}");
            false
        }
        Err(e) => panic!("{e}"),
    }
}

/// Reads and settles what is left for the group of `client`, and checks that it is the messages from `first` up
/// to `end`.
fn consume(client: &mut Client, first: u64, end: u64) {
    let mut next = first;
    while next < end {
        let fetch = client.fetch(20).unwrap();
        assert!(!fetch.messages.is_empty(), "{next} of {end}");
        for received in fetch.messages {
            assert_eq!(received.offset, next);
            assert!(received.payload == random(next));
            assert!(client.ack(received.offset, received.generation).unwrap());
            next += 1;
        }
    }
    assert!(client.fetch(20).unwrap().messages.is_empty());
}

/// Appends to `file` until there is no space left at all.
fn fill_up(file: &Path) {
    let mut file = File::options().append(true).open(file).unwrap();
    // NFS only finds out when it syncs.
    let mut write = |i| file.write_all(&random(i)).and_then(|()| file.sync_data());
    let is_full = (0..2_000).any(|i| write(i).is_err());
    assert!(is_full, "the disk is too large");
}

/// Whether a broker tells a monitoring system that its disk is full.
fn reports_a_full_disk(health: &str) -> bool {
    let check = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(["server", "check", "--health-addr", health])
        .output()
        .unwrap();
    let answer = String::from_utf8(check.stdout).unwrap();
    // Not every disk can tell how much of it a program can really use.
    let is_full = [
        "bytes are free on the disk, so new messages can be refused",
        "new messages are refused because the disk is full",
    ];
    let is_full = is_full.iter().any(|text| answer.contains(text));
    let code = if is_full { 3 } else { 0 };
    assert_eq!(check.status.code(), Some(code), "{answer}");
    is_full
}

/// No disk has so much space that this broker takes a message. It says why, to everybody who asks.
#[test]
fn a_broker_leaves_space_free_for_others() {
    let dir = tempfile::tempdir().unwrap();
    let min_free = u64::MAX.to_string();
    let settings = ["--min-free-bytes", &min_free];
    let (broker, health) = Broker::start_with_health(dir.path(), &settings);
    assert!(reports_a_full_disk(&health)); // It knows before it has refused any.
    for stream in ["", "orders"] {
        let mut client = connect(&broker, stream, "a");
        assert!(!publish(&mut client, stream, 0));
        consume(&mut client, 0, 0);
    }
    assert!(reports_a_full_disk(&health));

    let log = broker.stop();
    let why = format!("bytes are free, and {min_free} are to stay free");
    let mut refusals = log.iter().filter(|line| line.contains(&why));
    assert!(
        refusals.any(|line| line.contains("refusing new messages")),
        "{log:?}"
    );
}

/// `IRONBUS_SMALL_DISK`, a directory on a disk with some 100 MB. A test fills that up, so there is only one at a time.
fn small_disk() -> (PathBuf, MutexGuard<'static, ()>) {
    static IN_USE: Mutex<()> = Mutex::new(());
    let in_use = IN_USE.lock().unwrap_or_else(PoisonError::into_inner);
    let small_disk = std::env::var_os("IRONBUS_SMALL_DISK").unwrap();
    (small_disk.into(), in_use)
}

/// With `drop-oldest`, a broker takes every message, and tells a consumer what it has missed.
#[test]
#[ignore = "needs a small disk, as CI has one"]
fn a_broker_makes_room_on_a_full_disk() {
    let (small_disk, _in_use) = small_disk();
    let settings = [
        "--max-segment-bytes",
        "4000000",
        "--disk-full-policy",
        "drop-oldest",
    ];
    for stream in ["", "orders"] {
        let dir = tempfile::tempdir_in(&small_disk).unwrap();
        let (broker, health) = Broker::start_with_health(dir.path(), &settings);
        let mut client = connect(&broker, stream, "a");
        assert!(publish(&mut client, stream, 0));
        consume(&mut client, 0, 1);

        let space = || DiskSpace::of_directory(dir.path()).unwrap();
        let end = space().free / 96_000 * 2;
        for number in 1..end {
            assert!(publish(&mut client, stream, number), "{number} of {end}");
        }
        let (space, min_free) = (space(), space().total / 20);
        assert!(space.free > min_free * 9 / 10, "{space:?}");
        assert!(space.free < min_free + 6_000_000, "{space:?}");
        assert!(!reports_a_full_disk(&health));

        // Returns the first message that the client can still get.
        let first_after = |client: &mut Client, position| {
            let fetch = client.fetch(1).unwrap();
            let [missed] = fetch.truncations[..] else {
                panic!("{fetch:?}");
            };
            assert_eq!(missed.skipped, missed.earliest_retained - position);
            missed.earliest_retained
        };
        let first = first_after(&mut client, 1);
        assert!((end / 4..end * 3 / 4).contains(&first), "{first} of {end}");
        consume(&mut client, first, end);
        broker.stop();

        let broker = Broker::start(dir.path(), &settings);
        let mut client = connect(&broker, stream, "b");
        assert_eq!(first_after(&mut client, 0), first);
        consume(&mut client, first, end);
        assert!(publish(&mut client, stream, end));
        broker.stop();
    }
}

#[test]
#[ignore = "needs a small disk, as CI has one"]
fn a_broker_goes_on_after_its_disk_was_full() {
    let (small_disk, _in_use) = small_disk();
    for stream in ["", "orders"] {
        for min_free_bytes in [None, Some("0")] {
            let dir = tempfile::tempdir_in(&small_disk).unwrap();
            fill_up_and_go_on(dir.path(), stream, min_free_bytes);
        }
    }
}

fn fill_up_and_go_on(dir: &Path, stream: &str, min_free_bytes: Option<&str>) {
    let data = dir.join("data");
    let others = dir.join("others");
    let some: Vec<u8> = (0..500).flat_map(random).collect();
    std::fs::write(&others, some).unwrap();

    // This saves the position of the consumer for the first time, for which it needs space.
    let mut settings = vec!["--max-segment-bytes", "4000000"];
    if let Some(bytes) = min_free_bytes {
        settings.extend(["--min-free-bytes", bytes]);
    }
    let broker = Broker::start(&data, &settings);
    let mut client = connect(&broker, stream, "a");
    assert!(publish(&mut client, stream, 0));
    consume(&mut client, 0, 1);
    broker.stop();

    let (broker, health) = Broker::start_with_health(&data, &settings);
    assert!(!reports_a_full_disk(&health));
    let mut client = connect(&broker, stream, "a");
    let end = (1..2_000)
        .find(|&number| !publish(&mut client, stream, number))
        .unwrap();
    assert!(end > 50, "{end}");
    assert!(reports_a_full_disk(&health));
    if min_free_bytes.is_none() {
        let disk = DiskSpace::of_directory(dir).unwrap();
        let min_free = disk.total / 20;
        assert!(disk.free > min_free * 9 / 10, "{disk:?}");
        assert!(disk.free < min_free + 1_000_000, "{disk:?}");
    }
    fill_up(&others);
    assert!(!publish(&mut client, stream, end));
    consume(&mut client, 1, end);
    broker.stop();

    fill_up(&others);
    let (broker, health) = Broker::start_with_health(&data, &settings);
    // The start gives back what a segment has reserved, but not used.
    fill_up(&others);
    let mut client = connect(&broker, stream, "a");
    assert!(!publish(&mut client, stream, end));
    consume(&mut client, end, end);
    consume(&mut connect(&broker, stream, "b"), 0, end);

    std::fs::remove_file(&others).unwrap();
    for number in end..end + 100 {
        assert!(publish(&mut client, stream, number), "{number}");
    }
    assert!(!reports_a_full_disk(&health));
    consume(&mut client, end, end + 100);
    broker.stop();
    let broker = Broker::start(&data, &settings);
    consume(&mut connect(&broker, stream, "c"), 0, end + 100);
}
