// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages that go bad on the disk of a running broker, as real clients see it (#1074).
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::proto::ConsumeTier;
use ironbus_client::{Client, ClientConfig, Fetch, StreamConsumerConfig};
use std::os::unix::fs::FileExt;
use std::path::Path;

/// Enough to fill several files.
const MESSAGES: u64 = 200;
/// The one that goes bad. The broker has long finished its file.
const DAMAGED: u64 = 70;

/// A way to consume a stream.
#[derive(Clone, Copy, Debug)]
struct Way {
    /// Empty for the default stream.
    stream: &'static str,
    streaming: bool,
    gap_marker: bool,
    /// Whether the client takes many messages in one frame.
    batches: bool,
    /// How many messages it asks for at once.
    max: u32,
}

impl Way {
    fn all() -> Vec<Way> {
        let mut ways = Vec::new();
        for stream in ["", "orders"] {
            for choices in 0..8 {
                for max in [1, 50] {
                    ways.push(Way {
                        stream,
                        streaming: choices & 1 != 0,
                        gap_marker: choices & 2 != 0,
                        batches: choices & 4 != 0,
                        max,
                    });
                }
            }
        }
        ways
    }

    fn connect(self, broker: &Broker) -> Client {
        let mut client = broker.connect_with(ClientConfig {
            understands_streams: true,
            understands_streaming: self.streaming,
            default_consume_tier: self.streaming.then_some(ConsumeTier::Streaming),
            request_gap_marker: self.gap_marker,
            understands_deliver_batch: self.batches,
            ..ClientConfig::default()
        });
        // Every way to consume is a group of its own.
        let group = format!("{self:?}").replace(|c: char| !c.is_ascii_alphanumeric(), "");
        if self.stream.is_empty() {
            client.subscribe(&group).unwrap();
        } else {
            client.subscribe_to(self.stream, &group).unwrap();
        }
        client
    }

    /// The next messages from `position` on, settled if they have to be.
    fn fetch(self, client: &mut Client, position: u64) -> Fetch {
        if self.streaming {
            return client.stream_fetch(position, self.max, 0).unwrap();
        }
        let fetch = client.fetch(self.max).unwrap();
        let leases: Vec<_> = fetch
            .messages
            .iter()
            .map(|message| (message.offset, message.generation))
            .collect();
        assert!(client.ack_many(&leases).unwrap().iter().all(|done| *done));
        fetch
    }

    /// Consumes the whole stream. Returns the payloads, and for each run of messages that the broker
    /// reports as lost its first offset and the offset behind it.
    fn consume(self, broker: &Broker) -> (Vec<Vec<u8>>, Vec<(u64, u64)>) {
        let mut client = self.connect(broker);
        let mut payloads = Vec::new();
        let mut lost = Vec::new();
        let mut position = 0;
        loop {
            let fetch = self.fetch(&mut client, position);
            assert!(fetch.messages.len() <= self.max as usize);
            assert_eq!(fetch.dead_letters, []);
            let mut notices = Vec::new();
            for gap in &fetch.gaps {
                assert!(self.gap_marker && gap.reason == 4 && gap.bytes_skipped > 0);
                notices.push((gap.from, gap.to));
            }
            for truncation in &fetch.truncations {
                assert!(!self.gap_marker);
                let to = truncation.earliest_retained;
                notices.push((to - truncation.skipped, to));
            }

            let mut covered = notices.clone();
            covered.extend(fetch.messages.iter().map(|m| (m.offset, m.offset + 1)));
            if covered.is_empty() {
                return (payloads, lost);
            }
            covered.sort_unstable();
            for (from, to) in covered {
                assert!(
                    from == position && to > from,
                    "{from} to {to} at {position}"
                );
                position = to;
            }
            lost.extend(notices);
            payloads.extend(fetch.messages.into_iter().map(|m| m.payload));
        }
    }
}

/// Reads the default stream the way most programs do, until it is told that the stream has ended. Returns
/// the payloads, and how many messages are lost before which offset.
fn read_batches(
    broker: &Broker,
    max_records: u32,
    read_ahead: bool,
) -> (Vec<Vec<u8>>, Vec<(u64, u64)>) {
    let mut client = broker.connect_with(ClientConfig {
        understands_streaming: true,
        default_consume_tier: Some(ConsumeTier::Streaming),
        ..ClientConfig::default()
    });
    let group = format!("batches{max_records}{read_ahead}");
    client.subscribe(&group).unwrap();
    let config = StreamConsumerConfig {
        max_records,
        read_ahead,
        ..StreamConsumerConfig::default()
    };
    let mut consumer = client.streaming_consumer_with(&group, &config);
    let (mut payloads, mut lost) = (Vec::new(), Vec::new());
    loop {
        let batch = consumer.next_batch().unwrap();
        lost.extend(
            batch
                .truncations
                .iter()
                .map(|t| (t.skipped, t.earliest_retained)),
        );
        if batch.is_empty() {
            assert_eq!(consumer.committed_offset(), MESSAGES);
            return (payloads, lost);
        }
        payloads.extend(batch.messages.into_iter().map(|m| m.payload));
    }
}

/// How the payload of a message starts, which the broker stores as it is even if it compresses the rest.
fn start(number: u64) -> String {
    format!("message {number},")
}

fn payload(number: u64) -> Vec<u8> {
    format!("{} {}", start(number), "x".repeat(60)).into_bytes()
}

/// Flips a bit of every copy of `text` in the files below `dir`, and returns how many there are.
fn damage(dir: &Path, text: &[u8]) -> usize {
    let mut found = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found += damage(&path, text);
            continue;
        }
        let content = std::fs::read(&path).unwrap();
        let Some(at) = content.windows(text.len()).position(|part| part == text) else {
            continue;
        };
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.write_all_at(&[text[0] ^ 1], at as u64).unwrap();
        found += 1;
    }
    found
}

#[test]
fn a_client_gets_every_intact_message_and_is_told_which_one_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(dir.path(), &["--max-segment-bytes", "4096"]);
    let mut producer = broker.connect_with(ClientConfig {
        understands_streams: true,
        ..ClientConfig::default()
    });
    producer.declare_stream("orders").unwrap();
    for number in 0..MESSAGES {
        let payload = payload(number);
        assert_eq!(producer.produce(&message(&payload)).unwrap(), number);
        let offset = producer.publish_to("orders", &message(&payload)).unwrap();
        assert_eq!(offset, number);
    }
    assert_eq!(damage(dir.path(), start(DAMAGED).as_bytes()), 2);

    let intact: Vec<_> = (0..MESSAGES)
        .filter(|number| *number != DAMAGED)
        .map(payload)
        .collect();
    for way in Way::all() {
        println!("{way:?}");
        let (payloads, lost) = way.consume(&broker);
        assert_eq!(lost, [(DAMAGED, DAMAGED + 1)]);
        assert_eq!(payloads, intact);
    }
    for (max_records, read_ahead) in [(1, false), (1, true), (50, false), (50, true)] {
        println!("batches of {max_records}, read ahead: {read_ahead}");
        let (payloads, lost) = read_batches(&broker, max_records, read_ahead);
        assert_eq!(lost, [(1, DAMAGED + 1)]);
        assert_eq!(payloads, intact);
    }

    drop(producer);
    let log = broker.stop();
    let moved = "a consumer group was moved past damaged messages";
    assert!(log.iter().any(|line| line.contains(moved)), "{log:#?}");
    let about = |line: &&String| line.contains("found damaged records");
    let found: Vec<_> = log.iter().filter(about).collect();
    assert_eq!(found.len(), 2, "{log:#?}");
    assert!(found
        .iter()
        .all(|line| line.contains(r#""first_offset":70"#) && line.contains(r#""level":"ERROR""#)));
}
