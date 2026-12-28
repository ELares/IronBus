// SPDX-License-Identifier: MIT OR Apache-2.0
//! A broker that may only open a few files.
#![cfg(unix)]

mod broker;

use broker::{message, random, refused_with_files, Broker, PATIENCE};
use ironbus_client::{Client, ClientConfig, ClientError};
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

const FILES: &str = "-n 100";
/// Each priority lane is a log with a file of its own.
const TOO_MANY: u32 = 200;

fn connect(broker: &Broker) -> Client {
    broker.connect_with(ClientConfig {
        understands_streams: true,
        ..ClientConfig::default()
    })
}

/// The next start must not try to open all the lanes again.
#[test]
fn a_stream_that_needs_too_many_files_is_not_created() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start_with_files(FILES, data.path(), &[]);
    let mut client = connect(&broker);
    let error = client.declare_priority_stream("jobs", TOO_MANY);
    let error = error.unwrap_err();
    assert!(matches!(error, ClientError::Server(_)), "{error}");
    assert!(error.to_string().contains("open files"), "{error}");
    let streams = std::fs::read_dir(data.path().join("prstreams")).unwrap();
    assert_eq!(streams.count(), 0);
    client.declare_priority_stream("jobs", 3).unwrap();
    client.publish_to("jobs", &message(b"payload")).unwrap();
    broker.stop();

    let broker = Broker::start_with_files(FILES, data.path(), &[]);
    let mut client = connect(&broker);
    client.declare_priority_stream("jobs", 3).unwrap();
    client.subscribe_to("jobs", "workers").unwrap();
    let fetched = client.fetch(10).unwrap();
    assert_eq!(fetched.messages.len(), 1);
}

/// A supervisor starts it again and again, so it must not write a line for each lane that it cannot open.
#[test]
fn a_start_with_too_few_files_says_so_only_a_few_times() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut client = connect(&broker);
    client.declare_priority_stream("jobs", TOO_MANY).unwrap();
    broker.stop();

    let log = refused_with_files(FILES, data.path());
    let failures = log.lines().filter(|line| line.contains("open files"));
    let failures = failures.count();
    assert!((1..20).contains(&failures), "{failures} times: {log}");
    let reason = log.lines().last().unwrap();
    assert!(reason.starts_with("error: "), "{reason}");
    assert!(reason.contains("docs/CONFIG.md"), "{reason}");
}

/// Most systems start a program with a low limit that it may raise.
#[test]
fn the_broker_raises_its_limit() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start_with_files("-S -n 100", data.path(), &[]);
    let mut client = connect(&broker);
    client.declare_priority_stream("jobs", TOO_MANY).unwrap();
    let log = broker.stop();
    assert!(!log.iter().any(|line| line.contains("open files")));
}

/// Each start looks at every stream, and must not have all of them open at the same time.
#[test]
fn there_can_be_more_streams_than_files() {
    let data = tempfile::tempdir().unwrap();
    let streams: Vec<String> = (0..90).map(|i| format!("stream-{i}")).collect();
    let mut log = Vec::new();
    for round in 0..2 {
        let broker = Broker::start_with_files(FILES, data.path(), &[]);
        let mut client = connect(&broker);
        for stream in &streams {
            let payload = format!("{round} {stream}");
            client
                .publish_to(stream, &message(payload.as_bytes()))
                .unwrap();
        }
        log = broker.stop();
    }
    let warning = "WARN: open files: this process can have only 100 files open";
    assert!(log.iter().any(|line| line.contains(warning)), "{log:?}");
    assert!(!log.iter().any(|line| line.contains("cannot")), "{log:?}");

    let broker = Broker::start_with_files(FILES, data.path(), &[]);
    let mut client = connect(&broker);
    for stream in &streams {
        client.subscribe_to(stream, "workers").unwrap();
        let messages = client.fetch(10).unwrap().messages;
        let payloads: Vec<_> = messages.into_iter().map(|m| m.payload).collect();
        let expected = [0, 1].map(|round| format!("{round} {stream}").into_bytes());
        assert_eq!(payloads, expected);
    }
    broker.stop();
}

/// Each message is in a segment of its own, and the consumer reads more of them than the broker can have open.
#[test]
fn a_consumer_leaves_files_for_others() {
    let data = tempfile::tempdir().unwrap();
    let small_segments = ["--max-segment-bytes", "4096"];
    let broker = Broker::start_with_files(FILES, data.path(), &small_segments);
    let mut client = connect(&broker);
    let payloads: Vec<_> = (0..150).map(random).collect();
    let messages: Vec<_> = payloads.iter().map(|p| message(p)).collect();
    client.produce_window(&messages).unwrap();
    client.subscribe("workers").unwrap();
    let mut read = 0;
    while read < payloads.len() {
        let fetched = client.fetch(50).unwrap().messages;
        assert!(!fetched.is_empty(), "{read} messages");
        for received in fetched {
            assert!(received.payload == payloads[read], "message {read}");
            assert!(client.ack(received.offset, received.generation).unwrap());
            read += 1;
        }
    }
    // It needs a new segment and a new log.
    client.produce(&messages[0]).unwrap();
    client.publish_to("other", &messages[0]).unwrap();
    let _another_client = connect(&broker);
    broker.stop();
}

/// Streams that share one log have no files of their own, so the broker must not say that it closes some of them.
#[test]
fn a_shared_log_needs_no_files_for_streams() {
    let data = tempfile::tempdir().unwrap();
    let mode = ["--storage-mode", "shared-wal"];
    let broker = Broker::start_with_files(FILES, data.path(), &mode);
    let mut client = connect(&broker);
    for stream in 0..90 {
        let stream = format!("stream-{stream}");
        client.publish_to(&stream, &message(b"payload")).unwrap();
    }
    let log = broker.stop();
    let warning = log.iter().find(|line| line.contains("open files"));
    assert!(!warning.unwrap().contains("streams"), "{log:?}");
}

/// The system decides what happens to a connection for which there is no file. Linux lets it wait, macOS closes it.
#[test]
fn a_connection_waits_for_a_file() {
    let is_closed = cfg!(target_vendor = "apple");
    let data = tempfile::tempdir().unwrap();
    let (broker, health) = Broker::start_with_files_and_health(FILES, data.path());
    let addr = broker.addr().to_string();
    let connections: Vec<TcpStream> = (0..100)
        .map(|_| TcpStream::connect(&addr).unwrap())
        .collect();
    let is_told = |line: &str| line.contains("cannot accept a connection");
    let told = std::iter::from_fn(|| broker.log.recv_timeout(PATIENCE).ok());
    let told = told.take(100).find(|line| is_told(line)).unwrap();
    assert!(told.contains("open files"), "{told}");
    // Whoever looks after the broker cannot get through now either, and has to find out why.
    let probe = TcpStream::connect(&health).unwrap();
    let told = std::iter::from_fn(|| broker.log.recv_timeout(PATIENCE).ok());
    let on_health_port = "cannot accept a connection on the health port";
    let told = told.take(100).find(|line| line.contains(on_health_port));
    assert!(told.unwrap().contains("open files"));
    let connections = (connections, probe);

    let publish = move || {
        let config = ClientConfig {
            read_timeout: Some(PATIENCE),
            ..ClientConfig::default()
        };
        let mut client = Client::connect_with(&addr, &config)?;
        client.produce(&message(b"payload"))
    };
    let waiting = std::thread::spawn(publish.clone());
    if is_closed {
        assert!(waiting.join().unwrap().is_err());
        drop(connections);
        // The broker needs a moment to notice that they are gone.
        let mut attempts = (0..100).map(|_| {
            std::thread::sleep(Duration::from_millis(100));
            publish()
        });
        assert!(attempts.any(|attempt| attempt.is_ok()));
    } else {
        // Time for 20 attempts to accept it.
        std::thread::sleep(Duration::from_secs(1));
        drop(connections);
        waiting.join().unwrap().unwrap();
    }

    let mut request = TcpStream::connect(health).unwrap();
    request.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
    let mut metrics = String::new();
    request.read_to_string(&mut metrics).unwrap();
    let mut counts = metrics
        .lines()
        .filter_map(|line| line.strip_prefix(r#"ironbus_connections_total{state="refused"} "#));
    let refused: u64 = counts.next().unwrap().parse().unwrap();
    assert_eq!(refused > 0, is_closed, "{refused} refused");
    let log = broker.stop();
    let times = log.iter().filter(|line| is_told(line)).count();
    assert!(times < 10, "{times} times");
}
