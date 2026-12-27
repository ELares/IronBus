// SPDX-License-Identifier: MIT OR Apache-2.0
//! Large messages and long answers, as real clients get them (#541, #546). A frame has at most 16 MiB + 64 KiB.
#![cfg(unix)]

mod broker;

use broker::{message, random, Broker};
use ironbus_client::proto::ConsumeTier;
use ironbus_client::{Client, ClientConfig};

/// The most bytes that a message can have.
const LARGEST: usize = 16_842_722;

/// A consumer that takes many messages in one frame.
struct Consumer {
    client: Client,
    is_streaming: bool,
}

impl Consumer {
    fn new(broker: &Broker, is_streaming: bool) -> Consumer {
        let mut client = broker.connect_with(ClientConfig {
            understands_deliver_batch: true,
            understands_streaming: is_streaming,
            default_consume_tier: is_streaming.then_some(ConsumeTier::Streaming),
            ..ClientConfig::default()
        });
        let group = if is_streaming { "streaming" } else { "workers" };
        client.subscribe(group).unwrap();
        Consumer {
            client,
            is_streaming,
        }
    }

    /// The payloads of up to a hundred messages. A streaming consumer gets those from this offset on.
    fn fetch(&mut self, start: u64) -> Vec<Vec<u8>> {
        let fetch = if self.is_streaming {
            self.client.stream_fetch(start, 100, 0)
        } else {
            self.client.fetch(100)
        };
        let messages = fetch.unwrap().messages.into_iter();
        messages.map(|message| message.payload).collect()
    }
}

/// With the profile `throughput`, a consumer can get more in one answer than fits into a frame.
#[test]
fn a_long_answer_arrives() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &["--profile", "throughput"]);
    // This is 18 MB. A consumer gets at most 64 messages in its first answer.
    let payloads: Vec<_> = (0..64)
        .map(|n| [random(3 * n), random(3 * n + 1), random(3 * n + 2)].concat())
        .collect();
    let mut producer = broker.connect();
    for payload in &payloads {
        producer.produce(&message(payload)).unwrap();
    }
    for is_streaming in [false, true] {
        let mut consumer = Consumer::new(&broker, is_streaming);
        let mut got = consumer.fetch(0);
        if is_streaming {
            // Its answer ends with a full frame, and the rest comes with the next one.
            assert_eq!(got.len(), 58);
            got.extend(consumer.fetch(58));
        }
        assert_eq!(got.len(), payloads.len(), "streaming: {is_streaming}");
        assert!(got == payloads, "streaming: {is_streaming}");
    }
    broker.stop();
}

/// What the broker takes, it can also deliver.
#[test]
fn the_largest_message_arrives() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut payload = random(1).repeat(LARGEST / 96_000 + 1);
    payload.truncate(LARGEST + 1);
    let mut producer = broker.connect();
    let refused = producer.produce(&message(&payload)).unwrap_err();
    assert!(
        refused.to_string().contains("message too large"),
        "{refused}"
    );
    payload.truncate(LARGEST);
    assert_eq!(producer.produce(&message(&payload)).unwrap(), 0);
    assert_eq!(producer.produce(&message(b"next")).unwrap(), 1);
    for is_streaming in [false, true] {
        let mut consumer = Consumer::new(&broker, is_streaming);
        let got = consumer.fetch(0);
        assert!(got.first() == Some(&payload), "streaming: {is_streaming}");
    }
    let mut consumer = Consumer::new(&broker, true);
    assert_eq!(consumer.fetch(1), [b"next"]);
    broker.stop();
}
