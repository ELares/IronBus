// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the program says, and where.
#![cfg(unix)]

mod broker;
mod commands;

use broker::{message, Broker};
use commands::{connect, try_ironbus};
use std::io::Read as _;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};

/// Runs a command whose output nobody reads. Returns its exit code, and what it complains about.
fn without_reader(data: &Path, command: &str) -> (Option<i32>, String) {
    let (reader, writer) = UnixStream::pair().unwrap();
    drop(reader);
    let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(command.split_whitespace())
        .arg("--data-dir")
        .arg(data)
        .stdout(Stdio::from(OwnedFd::from(writer)))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut complaint = String::new();
    let stderr = process.stderr.as_mut().unwrap();
    stderr.read_to_string(&mut complaint).unwrap();
    (process.wait().unwrap().code(), complaint)
}

/// `ironbus dump … | head -1` is over when `head` has its line.
#[test]
fn a_command_ends_quietly_if_nobody_reads_its_output() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(dir.path(), &[]);
    connect(&broker).produce(&message(b"message")).unwrap();
    broker.stop();
    for command in ["dump", "dump --json", "--json dump", "verify", "stream ls"] {
        let (code, _, complaint) = try_ironbus(dir.path(), command);
        assert_eq!((code, complaint.as_str()), (0, ""), "{command}");
        let ended = without_reader(dir.path(), command);
        assert_eq!(ended, (Some(141), String::new()), "{command}");
    }
    // But somebody has to know why there is no broker.
    let (code, complaint) = without_reader(dir.path(), "serve --check-only");
    assert_eq!(code, Some(70), "{complaint}");
    let is_right = complaint.starts_with("error: cannot write to the standard output: ");
    assert!(is_right, "{complaint}");
}

/// Whoever only checks the settings hears of everything that the start would warn about.
#[test]
fn a_check_of_the_settings_warns_like_a_start() {
    let dir = tempfile::tempdir().unwrap();
    let odd = "--max-total-bytes 100000000";
    for command in ["config validate", "serve --check-only"] {
        for (flags, warnings) in [("", 0), (odd, 1)] {
            let (code, printed, complaint) = try_ironbus(dir.path(), &format!("{command} {flags}"));
            assert_eq!(code, 0, "{complaint}");
            assert!(printed.starts_with("ok: "), "{printed}");
            let lines: Vec<&str> = complaint.lines().collect();
            assert_eq!(lines.len(), warnings, "{complaint}");
            let is_right = |line: &&str| {
                line.starts_with("WARN: config: ") && line.contains("nothing is ever deleted")
            };
            assert!(lines.iter().all(is_right), "{complaint}");
        }
    }
}
