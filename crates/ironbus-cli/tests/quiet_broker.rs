// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a real broker does on its own, while nobody asks it for anything.
#![cfg(unix)]

mod broker;

use broker::{message, Broker, PATIENCE};
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

fn metrics(health: &str) -> String {
    let mut request = TcpStream::connect(health).unwrap();
    request.set_read_timeout(Some(PATIENCE)).unwrap();
    request.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
    let mut answer = String::new();
    request.read_to_string(&mut answer).unwrap();
    answer
}

/// Messages become too old, and with the level `interval`, confirmed ones have to be synced soon. The metrics say what was true
/// before the broker looked what is due, so the first ones after a pause show what it has done without a request.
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
        // A computer that is very busy gets more time.
        let is_done = [3, 9, 27].into_iter().any(|seconds| {
            let mut client = broker.connect();
            for _ in 0..20 {
                client.produce(&message(b"message")).unwrap();
            }
            drop(client);
            std::thread::sleep(Duration::from_secs(seconds));
            let metrics = metrics(&health);
            let is_synced = metrics.contains("\nironbus_durability_unsynced_bytes 0\n");
            let is_deleted = !metrics.contains("\nironbus_segments_reaped_total 0\n");
            is_synced && is_deleted
        });
        assert!(is_done, "{level}");
    }
}
