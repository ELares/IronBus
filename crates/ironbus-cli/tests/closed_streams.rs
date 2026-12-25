// SPDX-License-Identifier: MIT OR Apache-2.0
//! What consumers notice when the broker closes their stream because it needs another one (#565).
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::proto::ConsumeTier;
use ironbus_client::{Client, ClientConfig, Message};

/// A broker that keeps only one stream open. So each message to another one closes the stream before it.
fn start(data: &std::path::Path) -> Broker {
    Broker::start(data, &["--max-open-streams", "1"])
}

fn connect(broker: &Broker, tier: ConsumeTier) -> Client {
    broker.connect_with(ClientConfig {
        understands_streams: true,
        understands_streaming: true,
        default_consume_tier: Some(tier),
        ..ClientConfig::default()
    })
}

fn publish(client: &mut Client, stream: &str, number: u64) {
    let payload = number.to_string();
    let offset = client.publish_to(stream, &message(payload.as_bytes()));
    assert_eq!(offset.unwrap(), number);
}

fn numbers(messages: &[Message]) -> Vec<&str> {
    let payloads = messages.iter().map(|m| std::str::from_utf8(&m.payload));
    payloads.map(Result::unwrap).collect()
}

#[test]
fn a_streaming_consumer_can_go_on() {
    let data = tempfile::tempdir().unwrap();
    let broker = start(data.path());
    let mut producer = connect(&broker, ConsumeTier::Work);
    publish(&mut producer, "orders", 0);
    let mut consumer = connect(&broker, ConsumeTier::Streaming);
    consumer.subscribe_to("orders", "reports").unwrap();
    for number in 0..5 {
        publish(&mut producer, "invoices", number);
        let batch = consumer.stream_fetch(number, 10, 0).unwrap();
        assert_eq!(numbers(&batch.messages), [number.to_string()]);
        publish(&mut producer, "orders", number + 1);
        publish(&mut producer, "refunds", number);
        consumer.stream_commit("reports", number + 1).unwrap();
    }
    broker.stop();
}

/// Each worker keeps the messages that it has got, and nobody else gets them.
#[test]
fn workers_can_go_on() {
    let data = tempfile::tempdir().unwrap();
    let broker = start(data.path());
    let mut producer = connect(&broker, ConsumeTier::Work);
    for number in 0..4 {
        publish(&mut producer, "orders", number);
    }
    let mut workers = [0, 1].map(|_| connect(&broker, ConsumeTier::Work));
    for worker in &mut workers {
        worker.subscribe_to("orders", "workers").unwrap();
    }
    let turns = [0, 1, 0, 1];
    let mut held = Vec::new();
    for (number, turn) in (0..).zip(turns) {
        let fetched = workers[turn].fetch(1).unwrap().messages;
        assert_eq!(numbers(&fetched), [number.to_string()]);
        publish(&mut producer, "invoices", number);
        held.extend(fetched);
    }
    for (m, turn) in held.iter().zip(turns) {
        assert!(workers[turn].ack(m.offset, m.generation).unwrap());
    }
    assert!(workers[0].fetch(10).unwrap().messages.is_empty());
    broker.stop();
}
