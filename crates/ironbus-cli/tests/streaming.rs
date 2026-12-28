// SPDX-License-Identifier: MIT OR Apache-2.0
//! Streaming consumers of a real broker (#550), with clients that have no settings of their own.
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::proto::PubBody;
use ironbus_client::{Client, StreamConsumerConfig, StreamStart, StreamingConsumer};

fn publish(client: &mut Client, stream: &str, number: u64, timestamp_ms: u64) {
    let payload = number.to_string();
    let message = PubBody {
        timestamp_ms,
        ..message(payload.as_bytes())
    };
    assert_eq!(client.publish_to(stream, &message).unwrap(), number);
}

/// The numbers of all messages up to the end.
fn read_all(consumer: &mut StreamingConsumer<'_>) -> Vec<u64> {
    let mut numbers = Vec::new();
    loop {
        let batch = consumer.next_batch().unwrap();
        assert!(batch.gaps.is_empty() && batch.truncations.is_empty());
        if batch.is_empty() {
            return numbers;
        }
        for m in batch.messages {
            let number = String::from_utf8(m.payload).unwrap().parse();
            assert_eq!(number, Ok(m.offset));
            numbers.push(m.offset);
        }
    }
}

/// Nobody has to switch on what both sides can do.
#[test]
fn a_client_needs_no_settings() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let client = broker.connect();
    assert!(client.streams_enabled());
    assert!(client.streaming_enabled());
    assert!(client.deliver_batch_enabled());
    assert!(client.ephemeral_groups_enabled());
    broker.stop();
}

/// A consumer that comes back goes on where its group has got to, also after a restart of the broker.
#[test]
fn a_consumer_goes_on_where_its_group_has_got_to() {
    let data = tempfile::tempdir().unwrap();
    let start = || Broker::start(data.path(), &["--checkpoint-interval", "1"]);
    let mut broker = start();
    for (round, what) in ["new", "again", "restart", "crash"].into_iter().enumerate() {
        match what {
            "restart" => {
                broker.stop();
                broker = start();
            }
            "crash" => {
                drop(broker);
                broker = start();
            }
            _ => {}
        }
        let mut client = broker.connect();
        let first = 10 * round as u64;
        for stream in ["", "orders"] {
            for number in first..first + 10 {
                publish(&mut client, stream, number, 0);
            }
            let case = format!("{what}, {stream}");
            // Another group has a position of its own.
            for (group, from) in [("reports", first), (what, 0)] {
                let mut consumer = client.streaming_consumer(stream, group).unwrap();
                assert_eq!(consumer.next_offset(), from, "{case}, {group}");
                let expected: Vec<_> = (from..first + 10).collect();
                assert_eq!(read_all(&mut consumer), expected, "{case}, {group}");
                assert_eq!(consumer.finish().unwrap(), first + 10, "{case}, {group}");
            }
        }
    }
    broker.stop();
}

/// A consumer can also start at an offset or a time, and that does not move its group back.
#[test]
fn a_consumer_can_start_elsewhere() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut client = broker.connect();
    for stream in ["", "orders"] {
        for number in 0..5 {
            publish(&mut client, stream, number, 1000 * (number + 1));
        }
        for (start, first) in [
            (StreamStart::Offset(3), 3),
            (StreamStart::Offset(0), 0),
            (StreamStart::Offset(5), 5),
            (StreamStart::Time(0), 0),
            (StreamStart::Time(2000), 1),
            (StreamStart::Time(2001), 2),
            (StreamStart::Time(9000), 5),
            (StreamStart::GroupPosition, 5),
        ] {
            let config = StreamConsumerConfig {
                start,
                max_records: 2,
                ..StreamConsumerConfig::default()
            };
            let consumer = client.streaming_consumer_with(stream, "reports", &config);
            let mut consumer = consumer.unwrap();
            let expected: Vec<_> = (first..5).collect();
            assert_eq!(read_all(&mut consumer), expected, "{stream}, {start:?}");
            assert_eq!(consumer.finish().unwrap(), 5, "{stream}, {start:?}");
        }
    }
    broker.stop();
}

/// Whoever asks for something that does not work hears it at once, and can go on with the connection.
#[test]
fn a_consumer_that_cannot_stream_is_refused() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut client = broker.connect();
    client.declare_partitioned_stream("parts", 2).unwrap();
    client.declare_priority_stream("levels", 2).unwrap();
    for (stream, reason) in [
        ("parts", "partition"),
        ("levels", "priority"),
        ("nowhere", "does not exist"),
    ] {
        let refused = client.streaming_consumer(stream, "reports").err().unwrap();
        assert!(refused.to_string().contains(reason), "{stream}: {refused}");
        client.ping().unwrap();
    }
    // The position after the end is no place to start either.
    let config = StreamConsumerConfig {
        start: StreamStart::Offset(1),
        ..StreamConsumerConfig::default()
    };
    let consumer = client.streaming_consumer_with("", "reports", &config);
    let refused = consumer.unwrap().next_batch().unwrap_err();
    assert!(
        refused.to_string().contains("start at offset 1:"),
        "{refused}"
    );
    broker.stop();
}
