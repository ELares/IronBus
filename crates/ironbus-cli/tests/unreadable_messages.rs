// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages that say that they are compressed, but cannot be decompressed (#430). The broker does not try that when it gets
//! them, so that it does not have to do the work twice.
#![cfg(unix)]

mod broker;

use broker::{ironbus, message, Broker};
use ironbus_client::proto::PubBody;
use ironbus_client::{Client, ClientError};
use std::time::Instant;

/// Publishes the messages "0" and "2" with an unreadable one between them.
fn publish(client: &mut Client, stream: &str) {
    // It says that it is compressed with lz4 (1), without a dictionary (0), and has 100 bytes then.
    let garbled = [&[1, 0, 0, 0, 0, 100, 0, 0, 0][..], b"garbled"].concat();
    let unreadable = PubBody {
        flags: 1,
        key: b"one",
        ..message(&garbled)
    };
    for (offset, message) in (0..).zip([message(b"0"), unreadable, message(b"2")]) {
        assert_eq!(client.publish_to(stream, &message).unwrap(), offset);
    }
}

#[test]
fn only_the_unreadable_message_becomes_a_dead_letter() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &["--max-deliver", "2"]);
    let mut client = broker.connect();
    for stream in ["", "orders"] {
        publish(&mut client, stream);
        client.subscribe_to(stream, "workers").unwrap();
        let (mut read, mut unreadable, mut dead) = (Vec::new(), Vec::new(), Vec::new());
        let start = Instant::now();
        while dead.is_empty() && start.elapsed() < broker::PATIENCE {
            let fetched = client.fetch(10).unwrap();
            for m in fetched.messages {
                assert!(client.ack(m.offset, m.generation).unwrap());
                read.push(m.offset);
            }
            for u in fetched.unreadable {
                let m = u.message;
                // This one can be settled, too. Otherwise it would come back when its time is over.
                assert!(client.nack(m.offset, m.generation, Some(0)).unwrap());
                unreadable.push((m.offset, String::from_utf8(m.key).unwrap()));
            }
            dead.extend(fetched.dead_letters.iter().map(|dead| dead.offset));
        }
        assert_eq!(read, [0, 2], "{stream}");
        let one = (1, "one".to_string());
        assert_eq!(unreadable, [one.clone(), one], "{stream}");
        assert_eq!(dead, [1], "{stream}");
    }
    broker.stop();
}

#[test]
fn a_streaming_consumer_can_go_on_after_it() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut client = broker.connect();
    for stream in ["", "orders"] {
        publish(&mut client, stream);
        let mut consumer = client.streaming_consumer(stream, "replay").unwrap();
        assert_eq!(consumer.next_batch().unwrap().messages[0].payload, b"0");
        let unreadable = consumer.next_batch();
        assert!(
            matches!(unreadable, Err(ClientError::Decompress { offset: 1, .. })),
            "{unreadable:?}"
        );
        consumer.seek(2).unwrap();
        assert_eq!(consumer.next_batch().unwrap().messages[0].payload, b"2");
        assert_eq!(consumer.finish().unwrap(), 3);
    }
    broker.stop();
}

#[test]
fn sub_shows_which_message_is_unreadable() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(&dir.path().join("data"), &[]);
    publish(&mut broker.connect(), "");
    let sub = |flags: &str| {
        let command = format!("sub --addr {} {flags}", broker.addr());
        let config = dir.path().join("contexts.toml");
        let (code, printed, complaint) = ironbus(dir.path(), &config, &command);
        assert_eq!(code, Some(0), "{flags}: {complaint}");
        printed
    };
    let says_so = |printed: &str| {
        let reason = " key=one: compressed stream is corrupt";
        let mut lines = printed.lines();
        lines.any(|line| line.starts_with("unreadable: #1 ") && line.ends_with(reason))
    };
    let printed = sub("--group workers --ack");
    assert!(says_so(&printed), "{printed}");
    assert!(printed.contains("payload=2\n"), "{printed}");
    assert!(printed.ends_with("fetched 2 message(s)\n"), "{printed}");
    // It does not count as one of the messages that the user wants.
    for (group, flag) in [("look", ""), ("take", "--ack"), ("return", "--nack")] {
        let printed = sub(&format!("--group {group} --max 1 --ack"));
        assert!(printed.contains("payload=0\n"), "{printed}");
        let printed = sub(&format!("--group {group} --max 1 {flag}"));
        assert!(says_so(&printed), "{printed}");
        assert!(printed.contains("payload=2\n"), "{printed}");
        assert!(printed.ends_with("fetched 1 message(s)\n"), "{printed}");
    }
    // All three are done with after this.
    let printed = sub("--group done --term");
    assert!(says_so(&printed), "{printed}");
    assert_eq!(printed.matches("  term dropped\n").count(), 3, "{printed}");
    broker.stop();
}
