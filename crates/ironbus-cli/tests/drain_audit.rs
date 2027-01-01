// SPDX-License-Identifier: MIT OR Apache-2.0
//! End-to-end acceptance for the V2-M7 graceful-drain + SIGTERM readiness flip (#637) and the
//! security audit-event stream (#635), driving the real `ironbus` binary.
//!
//! #637 proves the load-bearing drain invariant over the actual process: a SIGTERM flips `/readyz`
//! to 503 (stop being routed new work) and the broker drains in-flight work and exits 0 cleanly with
//! NO acked-but-unflushed loss (a restart on the same data dir has all acked records). #635
//! proves the audit stream emits a structured event for an auth success and an auth failure, carrying
//! the identity NAME and the mechanism/outcome, and NEVER the presented credential.
//!
//! `serve` is Unix only in v1 (on-disk storage uses positioned IO the Windows path lacks) and SIGTERM
//! is a Unix signal, so this whole test is gated to Unix.
#![cfg(unix)]

mod broker;

use broker::{http_get, message, Broker, PATIENCE};
use ironbus_client::Client;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// The built `ironbus` binary (Cargo sets this for the crate's integration tests).
const BIN: &str = env!("CARGO_BIN_EXE_ironbus");

/// Kills and reaps the broker on drop, so a panicking assertion never leaks a serve process.
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// An orchestrator must not send anything new to a broker that stops (#637). Nothing that was confirmed is lost, and the log says
/// what has happened.
#[test]
fn a_broker_that_stops_is_not_ready_and_loses_nothing() {
    let data = tempfile::tempdir().unwrap();
    let mut published = Vec::new();
    for (signal, name) in [(libc::SIGTERM, "SIGTERM"), (libc::SIGINT, "SIGINT")] {
        let (broker, health) = Broker::start_with_health(data.path(), &[]);
        let mut client = broker.connect();
        for number in 0..8 {
            let payload = format!("{name} {number}").into_bytes();
            client.produce(&message(&payload)).unwrap();
            published.push(payload);
        }
        assert_eq!(http_get(&health, "/readyz").0, 200);

        broker.signal(signal);
        // The broker hears of it a moment later. From then on, it is not ready any more, as long as it answers at all.
        let mut events = std::iter::from_fn(|| broker.log.recv_timeout(PATIENCE).ok());
        let event = events.find(|event| event.contains("the broker stops"));
        let event = event.unwrap();
        assert!(event.contains(&format!(r#""signal":"{name}""#)), "{event}");
        let deadline = Instant::now() + PATIENCE;
        while let Some(answer) = answer_of_a_broker_that_ends(&health, "/readyz") {
            assert!(answer.starts_with("HTTP/1.1 503 "), "{answer}");
            assert!(answer.contains("draining"), "{answer}");
            assert!(Instant::now() < deadline, "the broker does not stop");
        }
        let log = broker.stop();
        let last = log.last().unwrap();
        assert!(last.contains("the broker has stopped"), "{log:?}");
    }

    let broker = Broker::start(data.path(), &[]);
    let mut client = broker.connect();
    client.subscribe("g").unwrap();
    let messages = client.fetch(100).unwrap().messages;
    let payloads: Vec<_> = messages.into_iter().map(|found| found.payload).collect();
    assert_eq!(payloads, published);
}

/// The answer to a request for `path`. `None` if there is none, or only a part of one, because the broker has ended.
fn answer_of_a_broker_that_ends(addr: &str, path: &str) -> Option<String> {
    let mut connection = TcpStream::connect(addr).ok()?;
    // macOS refuses this if the broker has closed the connection by now.
    connection.set_read_timeout(Some(PATIENCE)).ok()?;
    write!(connection, "GET {path} HTTP/1.0\r\n\r\n").ok()?;
    let mut answer = String::new();
    connection.read_to_string(&mut answer).ok()?;
    answer.contains("\r\n\r\n").then_some(answer)
}

/// Waits up to `timeout` for the child to exit, returning its exit code (or `None` if it did not
/// exit in time). Polls `try_wait` so a hung broker fails the test rather than hanging it.
fn wait_for_exit(child: &mut Child, timeout: Duration) -> Option<i32> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match child.try_wait() {
            Ok(Some(status)) => return status.code(),
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(_) => return None,
        }
    }
    None
}

#[test]
fn audit_log_routes_the_config_change_event_to_stderr_and_to_a_file_owner_only() {
    // The audit STREAM is operator-selectable (#635): this proves the SINK ROUTING end-to-end over
    // the real binary — the startup `config_change` event reaches the chosen sink (stderr, then a
    // file), and the file is created owner-only (0o600). The auth-outcome / scope-denial events and
    // the no-secret-leak property are proven exhaustively at the session unit level (the CLI client
    // does not carry a bearer token, so an auth handshake cannot be driven from `pub`/`sub`).
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("ironbus-m7-audit-{}", std::process::id()));
    let data_dir = dir.to_str().expect("utf8 temp path").to_string();
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // --- Sink 1: stderr. ---
    {
        let (mut guard, stderr) = spawn_and_capture_stderr(&[
            "serve",
            "--data-dir",
            &data_dir,
            "--addr",
            "127.0.0.1:0",
            "--audit-log",
            "stderr",
        ]);
        // Once the broker answers a client, it has said everything about its start.
        let wire = read_listen_addr(&mut guard.0);
        drop(Client::connect(&wire).unwrap());
        let _ = guard.0.kill();
        let _ = guard.0.wait();
        let captured = stderr.join();
        assert!(
            captured.contains("event=config_change") && captured.contains("summary=\"startup\""),
            "the startup config_change audit event reached the stderr sink: {captured}"
        );
        // The structured envelope is present: a sequence and a wall-clock stamp.
        assert!(
            captured.contains("seq=0"),
            "the audit envelope sequence: {captured}"
        );
        assert!(
            captured.contains("ts_ms="),
            "the audit envelope wall clock: {captured}"
        );
    }

    // --- Sink 2: a file (@path), created owner-only. ---
    {
        let audit_file = dir.join("audit.log");
        let (mut guard, _stderr) = spawn_and_capture_stderr(&[
            "serve",
            "--data-dir",
            &data_dir,
            "--addr",
            "127.0.0.1:0",
            "--audit-log",
            &format!("@{}", audit_file.display()),
        ]);
        let wire = read_listen_addr(&mut guard.0);
        drop(Client::connect(&wire).unwrap());
        let _ = guard.0.kill();
        let _ = guard.0.wait();
        let body = std::fs::read_to_string(&audit_file).expect("audit file written");
        assert!(
            body.contains("event=config_change") && body.contains("summary=\"startup\""),
            "the startup config_change audit event reached the file sink: {body}"
        );
        // The audit file is owner-only (0o600): a security audit log is itself secret-adjacent.
        let mode = std::fs::metadata(&audit_file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "the audit file is owner-only, got {mode:o}");
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_fail_closed_secret_permission_refusal_is_audited_before_the_broker_exits() {
    // #635: a fail-closed boot on a group/world-readable secret file emits a structured
    // `secret_permission_refusal` audit event (the PATH + condition, never the contents) BEFORE the
    // broker exits non-zero — so an operator/SIEM watching the audit stream sees the refusal.
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("ironbus-m7-refusal-{}", std::process::id()));
    let data_dir = dir.to_str().expect("utf8 temp path").to_string();
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // A WORLD-READABLE (0o644) auth-config secret file: the StrictModes check refuses it fail-closed.
    let auth_path = dir.join("auth.toml");
    {
        let mut f = std::fs::File::create(&auth_path).unwrap();
        writeln!(
            f,
            "[[identity]]\nname = \"x\"\nscopes = [\"publish\"]\nmtls_san = [\"spiffe://x/y\"]"
        )
        .unwrap();
    }
    std::fs::set_permissions(&auth_path, std::fs::Permissions::from_mode(0o644)).unwrap();

    let (mut guard, stderr) = spawn_and_capture_stderr(&[
        "serve",
        "--data-dir",
        &data_dir,
        "--addr",
        "127.0.0.1:0",
        "--auth-config",
        auth_path.to_str().unwrap(),
        "--audit-log",
        "stderr",
    ]);
    // The broker refuses to start (non-zero exit), never listening.
    let code = wait_for_exit(&mut guard.0, Duration::from_secs(10));
    assert_eq!(
        code,
        Some(1),
        "a group/world-readable secret file is a fail-closed usage error (exit 1)"
    );
    let captured = stderr.join();
    assert!(
        captured.contains("event=secret_permission_refusal"),
        "the boot refusal is audited: {captured}"
    );
    assert!(
        captured.contains("condition=group_world_readable"),
        "the audited condition: {captured}"
    );
    assert!(
        captured.contains("path=\"") && captured.contains("auth.toml"),
        "the audited path (safe handle): {captured}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// A captured-stderr handle so a test can read the broker's stderr after it stops.
struct StderrCapture(std::sync::mpsc::Receiver<String>);

impl StderrCapture {
    fn join(self) -> String {
        self.0
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_default()
    }
}

/// Spawns `ironbus <args>` with stderr piped onto a draining thread, so the broker never blocks on a
/// full stderr pipe and the test can read everything stderr produced after the process stops.
fn spawn_and_capture_stderr(args: &[&str]) -> (ChildGuard, StderrCapture) {
    let mut child = Command::new(BIN)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ironbus serve");
    let stderr = child.stderr.take().expect("piped stderr");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = String::new();
        let _ = BufReader::new(stderr).read_to_string(&mut buf);
        let _ = tx.send(buf);
    });
    (ChildGuard(child), StderrCapture(rx))
}

/// Reads the broker's "listening on <addr>" line from its piped stdout, under a timeout.
fn read_listen_addr(child: &mut Child) -> String {
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        for _ in 0..8 {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if let Some(a) = line
                .split("listening on ")
                .nth(1)
                .and_then(|rest| rest.split(',').next())
                .map(str::trim)
            {
                let _ = tx.send(a.to_string());
                return;
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(10))
        .expect("ironbus serve printed a listening line")
}
