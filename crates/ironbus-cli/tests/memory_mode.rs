// SPDX-License-Identifier: MIT OR Apache-2.0
//! A broker that stores everything in memory (`--storage memory`).
#![cfg(unix)]

mod broker;
mod commands;

use broker::{message, random, Broker};
use commands::connect;
use ironbus_client::ClientError;

const LIMIT: usize = 1 << 20;

fn start(more: &[&str]) -> Broker {
    let limit = LIMIT.to_string();
    let limit = ["--max-total-bytes", &limit];
    Broker::start_in_memory(&[&limit, more].concat())
}

/// All streams together take as much as the operator allows, and not each of them.
#[test]
fn all_streams_share_the_limit() {
    let broker = start(&[]);
    let mut client = connect(&broker);
    let payload = random(1);
    let mut accepted = 0;
    let error = loop {
        assert!(accepted < 1_000);
        let stream = format!("s{}", accepted % 10);
        match client.publish_to(&stream, &message(&payload)) {
            Ok(_) => accepted += 1,
            Err(error) => break error,
        }
    };
    assert_eq!(accepted, LIMIT / (payload.len() + 44));
    let ClientError::Server(error) = error else {
        panic!("{error}");
    };
    let error = error.to_string();
    assert!(error.contains(&format!("of {LIMIT} bytes")), "{error}");
}

/// Once messages have been read, there is room again, if the operator allows the broker to delete them.
#[test]
fn messages_that_were_read_make_room() {
    let broker = start(&["--max-retained-bytes", &LIMIT.to_string()]);
    let mut producer = connect(&broker);
    for number in 0..50_u32 {
        let stream = format!("s{}", number % 10);
        let mut payload = random(number.into());
        payload[..4].copy_from_slice(&number.to_le_bytes());
        producer.publish_to(&stream, &message(&payload)).unwrap();
        let mut consumer = connect(&broker);
        consumer.subscribe_to(&stream, "workers").unwrap();
        let messages = consumer.fetch(10).unwrap().messages;
        assert_eq!(messages.len(), 1, "{number}");
        assert!(messages[0].payload == payload, "{number}");
        let acked = consumer.ack(messages[0].offset, messages[0].generation);
        assert!(acked.unwrap());
    }
}
