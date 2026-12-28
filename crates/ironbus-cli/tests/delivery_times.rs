// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages that consumers get later, or not for good, through a real broker (#549, #555).
#![cfg(unix)]

mod broker;

use broker::{ironbus, message, Broker, PATIENCE};
use ironbus_client::proto::PubBody;
use ironbus_client::{Client, ClientError, DeliveryTimes, Message, ServerErrorCode, StreamStart};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const HOUR: Duration = Duration::from_secs(3_600);
const HOUR_MS: u64 = 3_600_000;
const NONE: DeliveryTimes = DeliveryTimes {
    delay: None,
    ttl: None,
};

fn publish(
    client: &mut Client,
    stream: &str,
    times: DeliveryTimes,
    payload: &[u8],
) -> Result<u64, ClientError> {
    let headers = times.with_headers(b"a: b");
    let message = PubBody {
        headers: &headers,
        ..message(payload)
    };
    client.publish_to(stream, &message)
}

fn now() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(now.as_millis()).unwrap()
}

/// Waits for the next message of the group.
fn next(client: &mut Client) -> Message {
    let started = Instant::now();
    while started.elapsed() < PATIENCE {
        let mut fetched = client.fetch_batch(1, 0, PATIENCE, false).unwrap();
        if let Some(message) = fetched.messages.pop() {
            return message;
        }
    }
    panic!("there is no message");
}

#[test]
fn a_group_gets_a_message_when_its_delay_is_over() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut client = broker.connect();
    let times = DeliveryTimes {
        delay: Some(Duration::from_millis(300)),
        ttl: Some(HOUR),
    };
    publish(&mut client, "soon", times, b"one").unwrap();
    client.subscribe_to("soon", "workers").unwrap();
    let message = next(&mut client);
    assert_eq!(message.payload, b"one");
    assert_eq!(message.headers, b"a: b");
    let due_at = message.due_at_ms.unwrap();
    assert!(due_at >= message.timestamp_ms + 300, "{message:?}");
    assert!(due_at <= now(), "{message:?}");
    assert_eq!(message.expires_at_ms, Some(message.timestamp_ms + HOUR_MS));

    let times = DeliveryTimes {
        delay: Some(HOUR),
        ttl: None,
    };
    publish(&mut client, "later", times, b"two").unwrap();
    publish(&mut client, "later", NONE, b"three").unwrap();
    client.subscribe_to("later", "workers").unwrap();
    let fetched = client.fetch(10).unwrap();
    assert_eq!(fetched.messages, [], "those after it wait, too");

    // A streaming consumer reads the stream as it is.
    let config = ironbus_client::StreamConsumerConfig {
        start: StreamStart::Offset(0),
        ..Default::default()
    };
    let mut reader = client
        .streaming_consumer_with("later", "readers", &config)
        .unwrap();
    let batch = reader.next_batch().unwrap();
    let due_at: Vec<_> = batch.messages.iter().map(|m| m.due_at_ms).collect();
    assert!(due_at[0] > Some(now()), "{due_at:?}");
    assert_eq!(due_at[1..], [None]);
    assert!(batch.messages.iter().all(|m| m.headers == b"a: b"));
}

#[test]
fn a_group_does_not_get_a_message_that_is_too_old() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &["--max-delay-ms", "1000"]);
    let mut client = broker.connect();
    let times = DeliveryTimes {
        delay: None,
        ttl: Some(Duration::from_millis(1)),
    };
    publish(&mut client, "news", times, b"old").unwrap();
    publish(&mut client, "news", NONE, b"new").unwrap();
    std::thread::sleep(Duration::from_millis(20));
    client.subscribe_to("news", "workers").unwrap();
    assert_eq!(next(&mut client).payload, b"new");

    let times = DeliveryTimes {
        delay: Some(HOUR),
        ttl: None,
    };
    let refused = publish(&mut client, "news", times, b"too late");
    let Err(ClientError::Server(refused)) = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(refused.code(), Some(ServerErrorCode::DelayTooLong));
}

#[test]
fn the_command_sets_both_times() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(&dir.path().join("data"), &[]);
    let config = dir.path().join("contexts.toml");
    let run = |command: &str| {
        let addr = broker.addr();
        let (code, printed, complaint) =
            ironbus(dir.path(), &config, &command.replace("ADDR", addr));
        assert_eq!(code, Some(0), "{command}: {complaint}");
        printed
    };
    assert_eq!(run("pub --addr ADDR --ttl-ms 1 old"), "0\n");
    assert_eq!(run("pub --addr ADDR --ttl-ms 0 --delay-ms 0 new"), "1\n");
    assert_eq!(run("pub --addr ADDR --ttl-ms 3600000 good"), "2\n");
    assert_eq!(run("pub --addr ADDR --delay-ms 3600000 later"), "3\n");
    std::thread::sleep(Duration::from_millis(20));
    let printed = run("sub --addr ADDR --ack");
    let messages = printed
        .lines()
        .filter_map(|line| line.split_once(" payload="));
    let payloads: Vec<_> = messages.map(|(_, payload)| payload).collect();
    assert_eq!(payloads, ["new", "good"], "{printed}");
}
