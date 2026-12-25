// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a broker does when its disk is full (#867).
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::{Client, ClientConfig, ClientError, ServerErrorCode};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};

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
    let is_full = (0..2_000).any(|i| file.write_all(&random(i)).is_err());
    assert!(is_full, "the disk is too large");
}

/// It needs `IRONBUS_SMALL_DISK`, a directory on a disk with some 100 MB, which it fills up.
#[test]
#[ignore = "needs a small disk, as CI has one"]
fn a_broker_goes_on_after_its_disk_was_full() {
    let small_disk = PathBuf::from(std::env::var_os("IRONBUS_SMALL_DISK").unwrap());
    for stream in ["", "orders"] {
        let dir = tempfile::tempdir_in(&small_disk).unwrap();
        fill_up_and_go_on(dir.path(), stream);
    }
}

fn fill_up_and_go_on(dir: &Path, stream: &str) {
    let data = dir.join("data");
    let others = dir.join("others");
    let some: Vec<u8> = (0..500).flat_map(random).collect();
    std::fs::write(&others, some).unwrap();

    // This saves the position of the consumer for the first time, for which it needs space.
    let segments = ["--max-segment-bytes", "4000000"];
    let broker = Broker::start(&data, &segments);
    let mut client = connect(&broker, stream, "a");
    assert!(publish(&mut client, stream, 0));
    consume(&mut client, 0, 1);
    broker.stop();

    let broker = Broker::start(&data, &segments);
    let mut client = connect(&broker, stream, "a");
    let end = (1..2_000)
        .find(|&number| !publish(&mut client, stream, number))
        .unwrap();
    assert!(end > 50, "{end}");
    fill_up(&others);
    assert!(!publish(&mut client, stream, end));
    consume(&mut client, 1, end);
    broker.stop();

    fill_up(&others);
    let broker = Broker::start(&data, &segments);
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
    consume(&mut client, end, end + 100);
    broker.stop();
    let broker = Broker::start(&data, &segments);
    consume(&mut connect(&broker, stream, "c"), 0, end + 100);
}
