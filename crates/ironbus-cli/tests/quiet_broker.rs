// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a real broker does on its own, while nobody asks it for anything.
#![cfg(unix)]

mod broker;

use broker::{message, Broker, PATIENCE};
use ironbus_client::Client;
use ironbus_proto::message::{PubBody, PubDedup};
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::{Duration, Instant};

fn metrics(health: &str) -> String {
    let mut request = TcpStream::connect(health).unwrap();
    request.set_read_timeout(Some(PATIENCE)).unwrap();
    request.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
    let mut answer = String::new();
    request.read_to_string(&mut answer).unwrap();
    answer
}

/// Messages become too old, and with the level `interval`, confirmed ones have to be synced soon. The metrics say what was true
/// before the broker looked what is due, so the first ones after a pause show what it has done without a request. A new message
/// also deletes old ones, so only those count that go during the pause.
///
/// The part of the broker that waits for requests depends on the durability level.
#[test]
fn a_broker_does_what_is_due_without_a_request() {
    for level in ["sync", "interval"] {
        let data = tempfile::tempdir().unwrap();
        let settings = [
            "--durability-level",
            level,
            "--flush-interval-ms",
            "400",
            "--max-age-ms",
            "800",
        ];
        let (broker, health) = Broker::start_with_health(data.path(), &settings);
        let deleted = |metrics: &str| {
            let name = "\nironbus_segments_reaped_total ";
            let (_, rest) = metrics.split_once(name).unwrap();
            rest.lines().next().unwrap().parse::<u64>().unwrap()
        };
        // A computer that is very busy gets more time.
        let is_done = [3, 9, 27].into_iter().any(|seconds| {
            let mut client = broker.connect();
            for _ in 0..20 {
                client.produce(&message(b"message")).unwrap();
            }
            drop(client);
            let deleted_before = deleted(&metrics(&health));
            std::thread::sleep(Duration::from_secs(seconds));
            let metrics = metrics(&health);
            let is_synced = metrics.contains("\nironbus_durability_unsynced_bytes 0\n");
            is_synced && deleted(&metrics) > deleted_before
        });
        assert!(is_done, "{level}");
    }
}

/// A thread compacts what the broker finds at the start. Each of its steps begins when the broker looks after it. The messages
/// have numbers, so the broker also has to save these before it drops any.
#[test]
fn a_broker_compacts_its_log_without_a_request() {
    let data = tempfile::tempdir().unwrap();
    let small = [
        "--max-segment-bytes",
        "4096",
        "--compression",
        "none",
        "--durability-level",
        "interval",
    ];
    let broker = Broker::start(data.path(), &small);
    let mut client = broker.connect();
    let publish = |client: &mut Client, number: u32| {
        let message = PubBody {
            key: &[b"abcde"[number as usize % 5]],
            dedup: Some(PubDedup {
                producer_id: b"producer",
                epoch: 1,
                msg_id: b"",
                seq: Some(number.into()),
            }),
            ..message(&[7; 100])
        };
        client.produce_dedup(&message).unwrap()
    };
    for number in 0..400 {
        publish(&mut client, number);
    }
    drop(client);
    broker.stop();
    let count_segments = || {
        let files = std::fs::read_dir(data.path()).unwrap();
        let names = files.map(|file| file.unwrap().file_name());
        names
            .filter(|name| name.to_string_lossy().starts_with("seg-"))
            .count()
    };
    assert!(count_segments() > 10);

    let broker = Broker::start(data.path(), &[&small[..], &["--compact"]].concat());
    let start = Instant::now();
    // One has what is left, and one is for new messages.
    while count_segments() > 2 {
        assert!(start.elapsed() < PATIENCE, "{} segments", count_segments());
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut client = broker.connect();
    assert!(publish(&mut client, 399).duplicate);
    client.subscribe("readers").unwrap();
    let messages = client.fetch(1000).unwrap().messages;
    let last: Vec<_> = messages.iter().rev().take(5).map(|m| m.offset).collect();
    assert_eq!(last, [399, 398, 397, 396, 395]);
    assert!(messages.len() < 50, "{}", messages.len());
}
