// SPDX-License-Identifier: MIT OR Apache-2.0
//! A broker that may only open a few files.
#![cfg(unix)]

mod broker;

use broker::{message, refused_with_files, Broker};
use ironbus_client::{Client, ClientConfig, ClientError};

const FILES: u32 = 100;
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
    let broker = Broker::start_with_files(FILES, data.path());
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

    let broker = Broker::start_with_files(FILES, data.path());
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
}
