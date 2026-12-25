// SPDX-License-Identifier: MIT OR Apache-2.0
//! With a relaxed durability level (#341), a power loss can take messages away that consumers have confirmed. New
//! ones get their offsets then.
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::Fetch;

fn publish(broker: &Broker, payloads: &[&str]) {
    let mut client = broker.connect();
    for payload in payloads {
        client.produce(&message(payload.as_bytes())).unwrap();
    }
}

/// Fetches all messages that the group `workers` has not confirmed yet, and confirms them.
fn consume(broker: &Broker) -> Vec<String> {
    let mut client = broker.connect();
    client.subscribe("workers").unwrap();
    let Fetch { messages, .. } = client.fetch(100).unwrap();
    for m in &messages {
        assert!(client.ack(m.offset, m.generation).unwrap());
    }
    let payloads = messages.into_iter().map(|m| m.payload);
    payloads.map(|p| String::from_utf8(p).unwrap()).collect()
}

#[test]
fn consumers_get_what_comes_after_the_lost_messages() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let options = ["--durability-level", "async", "--async-loss-ack"];
    let segment = data.join("seg-0000000000000000.log");
    let broker = Broker::start(data, &options);
    publish(&broker, &["a", "b"]);
    broker.stop();
    let durable = std::fs::read(&segment).unwrap();

    let broker = Broker::start(data, &options);
    publish(&broker, &["c", "d", "e"]);
    assert_eq!(consume(&broker), ["a", "b", "c", "d", "e"]);
    broker.stop();
    // The power fails. The position of the group was synced, but the last messages were not.
    std::fs::write(&segment, durable).unwrap();

    let broker = Broker::start(data, &options);
    publish(&broker, &["f", "g"]);
    // The broker is killed before anybody gets them.
    drop(broker);
    let broker = Broker::start(data, &options);
    assert_eq!(consume(&broker), ["f", "g"]);
    broker.stop();
}
