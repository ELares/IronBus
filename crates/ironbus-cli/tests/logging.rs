// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a running broker logs, and that logging never gets in its way (#1074).
#![cfg(unix)]

mod broker;

#[cfg(feature = "encryption")]
use broker::refused;
use broker::{message, Broker, PATIENCE};
use ironbus_client::{Client, ClientError};
use std::io::Write;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::Stdio;
use std::time::Instant;

/// Lets a broker hold only a few kilobytes. It refuses what does not fit.
const SMALL: [&str; 2] = ["--max-total-bytes", "4096"];

/// Fills `pipe`, so that the next write to it waits for a reader. Its other end must be idle.
fn stuff(mut pipe: UnixStream) {
    // The mode belongs to both ends' shared file description, so it has to be put back.
    pipe.set_nonblocking(true).unwrap();
    while pipe.write(&[b'\n'; 256]).is_ok() {}
    while pipe.write(b"\n").is_ok() {}
    pipe.set_nonblocking(false).unwrap();
}

/// Output that nobody reads: writing to it fails.
fn closed() -> Stdio {
    let (output, _) = UnixStream::pair().unwrap();
    Stdio::from(OwnedFd::from(output))
}

/// Publishes until the broker refuses, which it logs from the thread that owns the engine.
fn fill(client: &mut Client) {
    let payload: Vec<u8> = (0..=255).cycle().take(1000).collect();
    let refused = (0..100).find_map(|_| client.produce(&message(&payload)).err());
    assert!(
        matches!(refused, Some(ClientError::Server(_))),
        "{refused:?}"
    );
}

fn refusals(log: &[String]) -> Vec<&String> {
    let about = |line: &&String| line.contains("refusing new messages");
    log.iter().filter(about).collect()
}

#[test]
fn a_log_line_goes_to_standard_error_and_does_not_stall_the_broker() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(dir.path(), &SMALL);
    let mut client = broker.connect();
    fill(&mut client);

    // The thread that logged still serves.
    client.subscribe("g").unwrap();
    assert!(!client.fetch(1).unwrap().messages.is_empty());
    drop(client);

    let log = broker.stop();
    let refusals = refusals(&log);
    assert_eq!(refusals.len(), 1, "{log:#?}");
    assert!(
        refusals[0].starts_with('{') && refusals[0].contains(r#""level":"WARN""#),
        "{refusals:?}"
    );
}

#[test]
fn the_log_level_decides_what_is_logged() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(
        dir.path(),
        &[&SMALL[..], &["--log-level", "error"]].concat(),
    );
    fill(&mut broker.connect());
    let log = broker.stop();
    assert!(refusals(&log).is_empty(), "{log:#?}");
}

#[test]
fn a_reload_changes_the_log_level_of_a_running_broker() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("ironbus.toml");
    std::fs::write(&config, "[observability]\nlog_level = \"off\"\n").unwrap();
    let data_dir = dir.path().join("data");
    let broker = Broker::start(
        &data_dir,
        &[&SMALL[..], &["--config", config.to_str().unwrap()]].concat(),
    );
    // A broker that answers has its signal handler in place.
    let mut client = broker.connect();

    std::fs::write(&config, "[observability]\nlog_level = \"warn\"\n").unwrap();
    broker.signal(libc::SIGHUP);
    let deadline = Instant::now() + PATIENCE;
    while !broker
        .log
        .recv_timeout(deadline - Instant::now())
        .unwrap()
        .contains("config reload applied: log_level=warn")
    {}

    fill(&mut client);
    drop(client);
    let log = broker.stop();
    assert_eq!(refusals(&log).len(), 1, "{log:#?}");
}

#[test]
fn a_broker_whose_log_nobody_reads_keeps_running_and_stops_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    let (stderr, _unread) = UnixStream::pair().unwrap();
    let ours = stderr.try_clone().unwrap();
    let broker = Broker::start_with_output(
        Stdio::piped(),
        Stdio::from(OwnedFd::from(stderr)),
        dir.path(),
        &[&SMALL[..], &["--log-level", "trace"]].concat(),
    );
    // A broker that answers has written its startup lines.
    let mut client = broker.connect();
    client.ping().unwrap();
    stuff(ours);

    fill(&mut client);
    client.subscribe("g").unwrap();
    assert!(!client.fetch(1).unwrap().messages.is_empty());
    drop(client);
    broker.stop();
}

#[test]
fn a_broker_whose_output_is_closed_keeps_running() {
    let more = ["--health-addr", "127.0.0.1:0", "--log-level", "trace"];
    let extra = [&SMALL[..], &more].concat();
    for (stdout, stderr) in [(Stdio::piped(), closed()), (closed(), Stdio::piped())] {
        let dir = tempfile::tempdir().unwrap();
        let broker = Broker::start_with_output(stdout, stderr, dir.path(), &extra);
        let mut client = broker.connect();
        fill(&mut client);
        client.ping().unwrap();
        drop(client);
        broker.stop();
    }
}

/// With at-rest encryption, there are no dead letters. The broker says when it starts what becomes of the messages that
/// would go there, and it refuses a setting that asks for more of them.
#[cfg(feature = "encryption")]
#[test]
fn the_broker_says_that_there_are_no_encrypted_dead_letters() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("key");
    std::fs::write(&key, [7; 32]).unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let key = key.to_str().unwrap();
    let key = ["--encryption-key-file", key, "--encryption-key-id", "7"];
    for (name, extra, expected) in [("encrypted", &key[..], 1), ("plain", &[], 0)] {
        let broker = Broker::start(&dir.path().join(name), extra);
        broker.connect().ping().unwrap();
        let log = broker.stop();
        let is_warning = |line: &&String| line.contains("there are no dead letters");
        assert_eq!(log.iter().filter(is_warning).count(), expected, "{log:?}");
    }
    let with_targets = [&key[..], &["--dead-letter-exchange", "audit"]].concat();
    let why = refused(&dir.path().join("refused"), &with_targets);
    assert!(why.contains("would not be encrypted"), "{why}");
}
