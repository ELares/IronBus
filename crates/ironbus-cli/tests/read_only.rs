// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that only look at a data directory also work if nobody may write there, for example in a snapshot.
#![cfg(unix)]

mod broker;
mod commands;

use broker::{message, Broker};
use commands::{connect, fails, files, ironbus, ORDERS};
use std::fs::{set_permissions, Permissions};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

/// Nobody may change what is in this directory, until this is dropped.
struct ReadOnly(PathBuf);

impl ReadOnly {
    fn new(dir: &Path) -> ReadOnly {
        set_modes(dir, 0o555, 0o444);
        ReadOnly(dir.to_path_buf())
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        set_modes(&self.0, 0o755, 0o644);
    }
}

fn set_modes(dir: &Path, of_dirs: u32, of_files: u32) {
    // To see what is in a directory, this user needs a right for it.
    set_permissions(dir, Permissions::from_mode(0o755)).unwrap();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            set_modes(&path, of_dirs, of_files);
        } else {
            set_permissions(&path, Permissions::from_mode(of_files)).unwrap();
        }
    }
    set_permissions(dir, Permissions::from_mode(of_dirs)).unwrap();
}

/// Leaves something of everything in `data`: messages in several streams, a group, a dead letter and a binding.
fn fill(data: &Path) {
    let broker = Broker::start(data, &["--max-deliver", "1", "--backoff-ms", "0"]);
    let mut client = connect(&broker);
    client.produce(&message(b"hello")).unwrap();
    client.bind_subject("orders", "orders.*").unwrap();
    client.declare_priority_stream("jobs", 2).unwrap();
    for stream in ["orders", "orders", "jobs"] {
        client.publish_to(stream, &message(b"payload")).unwrap();
    }
    client.subscribe_to("orders", "workers").unwrap();
    let first = client.fetch(1).unwrap().messages.remove(0);
    client.nack(first.offset, first.generation, None).unwrap();
    // One fetch can end with the message that becomes a dead letter.
    let second = (0..10).find_map(|_| client.fetch(1).unwrap().messages.pop());
    let second = second.unwrap();
    assert!(client.ack(second.offset, second.generation).unwrap());
    drop(client);
    broker.stop();
}

const LOOKING: [&str; 18] = [
    "peek",
    "peek --stream jobs",
    "dump --json",
    "dump --stream orders",
    "dump --dlq",
    "scrub",
    "scrub --json",
    "verify",
    "verify --json",
    "repair",
    "group ls",
    "group info workers --stream orders",
    "stream ls --json",
    "stream info orders",
    "dlq ls",
    "dlq peek --stream orders",
    "top --once",
    "migrate",
];

#[test]
fn looking_at_a_data_directory_needs_no_right_to_write() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    fill(&data);
    let expected = LOOKING.map(|command| ironbus(&data, command));
    let before = files(&data);
    let lock = ReadOnly::new(&data);
    for (command, expected) in LOOKING.iter().zip(expected) {
        assert_eq!(ironbus(&data, command), expected, "{command}");
    }
    // This one has something to change. Root can do that in spite of the permissions.
    let probe = data.join("probe");
    if std::fs::write(&probe, "").is_ok() {
        std::fs::remove_file(&probe).unwrap();
    } else {
        fails(&data, "stream create bills", 70);
    }

    let backup = dir.path().join("backup");
    let to = |command: &str, other: &Path| format!("{command} {}", other.display());
    ironbus(&data, &to("backup --out", &backup));
    let backup_lock = ReadOnly::new(&backup);
    let restored = dir.path().join("restored");
    ironbus(&restored, &to("restore --from", &backup));
    drop((lock, backup_lock));
    assert!(files(&data) == before, "a command changed something");
    let verified = ironbus(&restored, "verify --json");
    assert!(verified.contains(r#""dlq_records":1,"#), "{verified}");
    let streams = ironbus(&restored, "stream info orders --json");
    assert!(streams.contains("orders.*"), "{streams}");
}

/// The broker can have the same directory open elsewhere, where it may write. A container can have it in a volume that is
/// read-only for this one. But a snapshot of the disk is a directory of its own.
#[test]
fn a_backup_of_a_running_broker_needs_a_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let broker = Broker::start(&data, &[]);
    broker.connect().produce(&message(b"hello")).unwrap();
    let lock = ReadOnly::new(&data);
    let backup = dir.path().join("backup");
    let command = format!("backup --out {}", backup.display());
    let (_, complaint) = fails(&data, &command, 5);
    assert!(complaint.contains("stop the broker first"), "{complaint}");
    assert!(!backup.exists());

    let snapshot = dir.path().join("snapshot");
    for (path, bytes) in files(&data) {
        let path = snapshot.join(path.strip_prefix(&data).unwrap());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    drop(lock);
    broker.stop();
    let _lock = ReadOnly::new(&snapshot);
    ironbus(&snapshot, &command);
    let restored = dir.path().join("restored");
    let command = format!("restore --from {}", backup.display());
    ironbus(&restored, &command);
    let broker = Broker::start(&restored, &[]);
    let mut client = broker.connect();
    client.subscribe("").unwrap();
    assert_eq!(client.fetch(10).unwrap().messages[0].payload, b"hello");
}

/// The broker starts without the bindings then, so this is what a check of the directory has to find.
#[test]
fn verify_finds_damaged_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    fill(&data);
    assert!(data.join(ORDERS).is_dir());
    let sound = ironbus(&data, "verify --json");
    assert!(sound.contains(r#""bindings_lost":false,"#), "{sound}");
    let file = data.join("bindings.ckpt");
    let length = std::fs::read(&file).unwrap().len();
    std::fs::write(&file, vec![b'?'; length]).unwrap();
    let (printed, complaint) = fails(&data, "verify", 3);
    assert!(printed.contains("bindings.ckpt: damaged"), "{printed}");
    assert!(complaint.contains("bindings of subjects"), "{complaint}");
    let (printed, _) = fails(&data, "verify --json", 3);
    assert!(printed.contains(r#""bindings_lost":true,"#), "{printed}");
    assert!(printed.contains(r#""ok":false,"exit_code":3"#), "{printed}");
}
