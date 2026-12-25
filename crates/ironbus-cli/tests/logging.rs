// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a running broker logs, and that logging never gets in its way (#1074).
#![cfg(unix)]

use ironbus_client::proto::PubBody;
use ironbus_client::{Client, ClientConfig, ClientError};
use std::io::{BufRead, BufReader, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

/// Long enough for a very busy machine. Only a broken broker takes this long.
const PATIENCE: Duration = Duration::from_secs(60);

/// A running `ironbus serve`, killed when dropped.
struct Broker {
    process: Child,
    addr: String,
    /// Standard error, line by line.
    log: Receiver<String>,
}

impl Broker {
    fn start(data_dir: &Path, extra: &[&str]) -> Broker {
        Broker::start_with_output(Stdio::piped(), Stdio::piped(), data_dir, extra)
    }

    /// Holds only a few kilobytes, and refuses what does not fit.
    fn start_with_output(stdout: Stdio, stderr: Stdio, data_dir: &Path, extra: &[&str]) -> Broker {
        let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args([
                "serve",
                "--addr",
                "127.0.0.1:0",
                "--max-total-bytes",
                "4096",
            ])
            .arg("--data-dir")
            .arg(data_dir)
            .args(extra)
            .env_remove("IRONBUS_LOG_LEVEL")
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .unwrap();
        let (tx, log) = channel();
        if let Some(stderr) = process.stderr.take() {
            std::thread::spawn(move || {
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    let _ = tx.send(line);
                }
            });
        }
        let addr = match process.stdout.take() {
            // Reads the startup line and then closes the pipe, as a supervisor may.
            Some(stdout) => {
                let mut started = String::new();
                BufReader::new(stdout).read_line(&mut started).unwrap();
                after(&started, "ironbus listening on ").to_string()
            }
            None => after(&log.recv_timeout(PATIENCE).unwrap(), " addr=").to_string(),
        };
        Broker { process, addr, log }
    }

    fn connect(&self) -> Client {
        let config = ClientConfig {
            read_timeout: Some(PATIENCE),
            ..ClientConfig::default()
        };
        Client::connect_with(&self.addr, &config).unwrap()
    }

    fn signal(&self, signal: i32) {
        let pid = i32::try_from(self.process.id()).unwrap();
        // SAFETY: `kill` only takes a process id and a signal, and the process is our own child.
        #[allow(unsafe_code)]
        let sent = unsafe { libc::kill(pid, signal) };
        assert_eq!(sent, 0);
    }

    /// Asks the broker to stop and waits for it, then returns the rest of the log.
    fn stop(mut self) -> Vec<String> {
        self.signal(libc::SIGTERM);
        let deadline = Instant::now() + PATIENCE;
        let status = loop {
            match self.process.try_wait().unwrap() {
                Some(status) => break status,
                None if Instant::now() > deadline => panic!("the broker does not stop"),
                None => std::thread::sleep(Duration::from_millis(20)),
            }
        };
        assert!(status.success(), "{status}");
        self.log.iter().collect()
    }
}

/// What follows `prefix` in `line`, up to the next space or comma.
fn after<'a>(line: &'a str, prefix: &str) -> &'a str {
    let (_, rest) = line
        .split_once(prefix)
        .unwrap_or_else(|| panic!("no {prefix:?} in {line:?}"));
    rest.split([' ', ',']).next().unwrap_or(rest)
}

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

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn message(payload: &[u8]) -> PubBody<'_> {
    PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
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
    let broker = Broker::start(dir.path(), &[]);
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
    let broker = Broker::start(dir.path(), &["--log-level", "error"]);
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
    let broker = Broker::start(&data_dir, &["--config", config.to_str().unwrap()]);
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
        &["--log-level", "trace"],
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
    let extra = ["--health-addr", "127.0.0.1:0", "--log-level", "trace"];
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
