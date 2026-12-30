// SPDX-License-Identifier: MIT OR Apache-2.0
//! Encryption at rest (#780): its settings, and that a broker only starts with the key of its data directory.

#![cfg(unix)]

mod broker;
#[cfg(feature = "encryption")]
mod commands;

use broker::refused;
use std::path::Path;
#[cfg(feature = "encryption")]
use std::process::Command;

fn with<'a>(key_file: &'a str, key_id: &'a str) -> [&'a str; 4] {
    [
        "--encryption-key-file",
        key_file,
        "--encryption-key-id",
        key_id,
    ]
}

/// Writes a file that has `key`. Only its owner may read it.
fn key_file(dir: &Path, name: &str, key: &[u8]) -> String {
    use std::os::unix::fs::PermissionsExt as _;
    let path = dir.join(name);
    std::fs::write(&path, key).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    path.into_os_string().into_string().unwrap()
}

/// Nobody finds out later that nothing was encrypted.
#[cfg(not(feature = "encryption"))]
#[test]
fn a_broker_that_cannot_encrypt_does_not_start() {
    let dir = tempfile::tempdir().unwrap();
    let key = key_file(dir.path(), "key", &[7; 32]);
    let config = dir.path().join("ironbus.toml");
    std::fs::write(&config, "[encryption]\nkey_id = 7\n").unwrap();
    let with_config = ["--config", config.to_str().unwrap()];
    let data = dir.path().join("data");
    for settings in [&with(&key, "7")[..], &with(&key, "7")[..2], &with_config] {
        let why = refused(&data, settings);
        assert!(why.contains("this build cannot encrypt"), "{why}");
    }
    broker::Broker::start(&data, &[]).stop();
    let command = format!(
        "dump --data-dir {} --encryption-key-file {key}",
        data.display()
    );
    let contexts = dir.path().join("contexts.toml");
    let (code, _, why) = broker::ironbus(dir.path(), &contexts, &command);
    assert_eq!(code, Some(1), "{why}");
    assert!(why.contains("this build cannot encrypt"), "{why}");
}

#[cfg(feature = "encryption")]
mod with_encryption {
    use super::*;
    use broker::{message, Broker};
    use commands::{fails, files, ironbus};
    use ironbus_client::proto::PubBody;
    use ironbus_client::{Client, TxnId};

    const MESSAGE: &[u8] = b"a secret message";

    /// How many files of a broker have [`MESSAGE`] in them.
    fn leaks(data: &Path) -> usize {
        let is_readable = |file: &Vec<u8>| file.windows(MESSAGE.len()).any(|w| w == MESSAGE);
        files(data).into_values().filter(is_readable).count()
    }

    /// Each storage mode, and the streams that a broker can have with it. `parts` has partitions, and `levels` has priority
    /// levels.
    const MODES: [(&str, &[&str]); 2] = [
        ("per-stream", &["", "orders", "parts", "levels"]),
        ("shared-wal", &["", "orders"]),
    ];

    fn settings<'a>(key: &'a str, mode: &'a str) -> Vec<&'a str> {
        let mut settings = with(key, "7").to_vec();
        settings.extend(["--dead-letter-exchange", "audit", "--storage-mode", mode]);
        settings
    }

    /// Joins the group `workers` of a stream.
    fn subscribe(client: &mut Client, stream: &str) {
        match stream {
            // This partition has all messages with the key `key`.
            "parts" => client.subscribe_to_partition(stream, 1, "workers"),
            _ => client.subscribe_to(stream, "workers"),
        }
        .unwrap();
    }

    /// Lets a broker store all that it can. Each stream gets three messages, and a fourth one through a transaction. The group
    /// `workers` rejects the first one, which makes a dead letter.
    fn store_everything(data: &Path, settings: &[&str], streams: &[&str]) {
        let broker = Broker::start(data, settings);
        let mut client = broker.connect();
        let sent = PubBody {
            key: b"key",
            ..message(MESSAGE)
        };
        for stream in streams {
            match *stream {
                "parts" => client.declare_partitioned_stream(stream, 2).unwrap(),
                "levels" => client.declare_priority_stream(stream, 2).unwrap(),
                _ => {}
            }
            for _ in 0..3 {
                match *stream {
                    "" => client.produce(&sent).unwrap(),
                    _ => client.publish_to(stream, &sent).unwrap(),
                };
            }
            let id = TxnId::new(format!("{stream}-1"));
            let done = client.transact(&id, stream, &sent, || Ok::<_, String>(()));
            done.unwrap();
            subscribe(&mut client, stream);
            let rejected = client.fetch(1).unwrap().messages.remove(0);
            let is_done = client.term(rejected.offset, rejected.generation);
            assert!(is_done.unwrap(), "{stream:?}");
        }
        drop(client);
        broker.stop();
    }

    #[test]
    fn everything_that_a_broker_stores_is_encrypted() {
        for (mode, streams) in MODES {
            let dir = tempfile::tempdir().unwrap();
            let key = key_file(dir.path(), "key", &[7; 32]);
            let settings = settings(&key, mode);
            let (data, plain) = (dir.path().join("data"), dir.path().join("plain"));
            store_everything(&plain, &settings[4..], streams);
            // Each stream has a log here, or they share one. In addition, there are the transactions, and dead letters for each
            // stream.
            let logs = if mode == "per-stream" { 4 } else { 1 };
            assert!(leaks(&plain) > logs + streams.len(), "{mode}");
            store_everything(&data, &settings, streams);
            assert_eq!(leaks(&data), 0, "{mode}");

            let broker = Broker::start(&data, &settings);
            let mut client = broker.connect();
            for stream in streams {
                subscribe(&mut client, stream);
                let messages = client.fetch(10).unwrap().messages.into_iter();
                let payloads: Vec<_> = messages.map(|message| message.payload).collect();
                assert_eq!(payloads, [MESSAGE; 3], "{mode} {stream:?}");
            }
            drop(client);
            broker.stop();
            assert_eq!(leaks(&data), 0, "{mode}");
        }
    }

    #[test]
    fn a_broker_only_starts_with_its_own_key() {
        let dir = tempfile::tempdir().unwrap();
        let right = key_file(dir.path(), "right", &[7; 32]);
        let other = key_file(dir.path(), "other", &[8; 32]);
        for (name, settings, others) in [
            (
                "encrypted",
                &with(&right, "7")[..],
                [
                    (&[][..], "there is no key for encryption at rest"),
                    (&with(&other, "7"), "the key with the id 7 is not the one"),
                    (&with(&right, "8"), "it needs the key with the id 7"),
                ],
            ),
            (
                "plain",
                &[],
                [
                    (&with(&right, "7")[..], "segment 0 is not encrypted"),
                    (&with(&other, "7"), "segment 0 is not encrypted"),
                    (&with(&right, "8"), "segment 0 is not encrypted"),
                ],
            ),
        ] {
            let data = dir.path().join(name);
            let broker = Broker::start(&data, settings);
            let mut client = broker.connect();
            client.produce(&message(MESSAGE)).unwrap();
            client.publish_to("orders", &message(MESSAGE)).unwrap();
            drop(client);
            broker.stop();
            assert_eq!(leaks(&data) > 0, name == "plain");
            for (settings, expected) in others {
                let why = refused(&data, settings);
                assert!(why.contains(expected), "{name}: {why}");
            }
            let broker = Broker::start(&data, settings);
            let mut client = broker.connect();
            for stream in ["", "orders"] {
                client.subscribe_to(stream, "workers").unwrap();
                let fetched = client.fetch(10).unwrap();
                assert_eq!(fetched.messages.len(), 1, "{name}: {stream:?}");
                assert_eq!(fetched.messages[0].payload, MESSAGE);
            }
        }
    }

    /// Also by the commands that only check the settings.
    #[test]
    fn wrong_settings_are_refused() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let key = key_file(dir.path(), "key", &[7; 32]);
        let (short, long) = (
            key_file(dir.path(), "short", &[7; 31]),
            key_file(dir.path(), "long", &[7; 33]),
        );
        let open = key_file(dir.path(), "open", &[7; 32]);
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o640)).unwrap();
        let missing = dir.path().join("missing").display().to_string();
        let and = |more: &[&'static str]| [&with(&key, "7")[..], more].concat();
        let data = dir.path().join("data");
        for (settings, expected) in [
            (&with(&key, "7")[..2], "needs both"),
            (&with(&key, "7")[2..], "needs both"),
            (&with(&key, "0"), "a number above 0"),
            (&with(&key, "seven"), "a number above 0"),
            (&with(&short, "7"), "the file has 31"),
            (&with(&long, "7"), "the file has 33"),
            (&with(&open, "7"), "640"),
            (&with(&missing, "7"), "missing"),
            // What the broker cannot encrypt yet.
            (&and(&["--compact"]), "--compact"),
            (
                &and(&["--cluster-id", "1", "--cluster-peer", "1=127.0.0.1:1"]),
                "`--cluster-id`) does not work with `--encryption-key-file`",
            ),
            (&and(&["--mirror", "copy=127.0.0.1:1/orders"]), "the copies"),
            (
                &and(&["--leaf-hub", "127.0.0.1:1", "--leaf-mirror", "copy=orders"]),
                "the copies",
            ),
            (&and(&["--leaf-hub-serve", "inbox"]), "the copies"),
            (
                &and(&[
                    "--gateway-domain",
                    "here",
                    "--federate",
                    "orders=@here/orders",
                ]),
                "the copies",
            ),
        ] {
            let why = refused(&data, settings);
            assert!(why.contains(expected), "{settings:?}: {why}");
            for command in ["config validate", "serve --check-only"] {
                let settings = settings.join(" ");
                let command = format!("{command} --data-dir {} {settings}", data.display());
                let contexts = dir.path().join("contexts.toml");
                let (code, _, why) = broker::ironbus(dir.path(), &contexts, &command);
                assert_eq!(code, Some(1), "{command}: {why}");
                assert!(why.contains(expected), "{command}: {why}");
            }
            assert!(!data.join("layout.meta").exists());
        }
    }

    #[test]
    fn a_broker_that_stores_nothing_on_the_disk_needs_no_key() {
        let dir = tempfile::tempdir().unwrap();
        let key = key_file(dir.path(), "key", &[7; 32]);
        let contexts = dir.path().join("contexts.toml");
        let in_memory = "--storage memory --ephemeral-loss-ack --max-total-bytes 1000000";
        for command in ["config validate", "serve --check-only"] {
            for (settings, code) in [(String::new(), 0), (with(&key, "7").join(" "), 1)] {
                let command = format!("{command} {in_memory} {settings}");
                let (ended, _, why) = broker::ironbus(dir.path(), &contexts, &command);
                assert_eq!(ended, Some(code), "{command}: {why}");
                assert_eq!(why.contains("nothing to encrypt"), code == 1, "{why}");
            }
        }
    }

    /// What a command for a stopped broker does with the key.
    #[derive(Clone, Copy, PartialEq)]
    enum Key {
        Needed,
        Checked,
        Unknown,
    }

    /// Those that read messages or cut them off need it, and those that make a log. In a shared log, only the messages say
    /// which streams there are.
    #[test]
    fn commands_for_a_stopped_broker_take_the_key() {
        for (mode, streams) in MODES {
            let dir = tempfile::tempdir().unwrap();
            let key = key_file(dir.path(), "key", &[7; 32]);
            let other = key_file(dir.path(), "other", &[8; 32]);
            let settings = settings(&key, mode);
            let (data, copy) = (dir.path().join("data"), dir.path().join("copy"));
            store_everything(&data, &settings, streams);
            let backup = dir.path().join("backup").display().to_string();
            let is_shared = mode == "shared-wal";
            let of_a_shared_log = if is_shared { Key::Needed } else { Key::Checked };
            let dead_letters = format!("dlq: {} dead-letter record(s)", streams.len());
            for (command, wanted, expected) in [
                ("peek --from-offset 3", Key::Needed, "offset=3 "),
                ("dump", Key::Needed, "offset=0 "),
                ("dlq ls", Key::Needed, &*dead_letters),
                ("dlq peek --exchange audit", Key::Needed, "source_offset=0 "),
                (
                    "dump --dlq --exchange audit",
                    Key::Needed,
                    "source_offset=0 ",
                ),
                ("dlq redrive --exchange audit", Key::Needed, "1 of 1"),
                ("repair --apply --force", Key::Needed, ""),
                ("stream create more", Key::Needed, "created"),
                ("stream bind a.b other", Key::Needed, "created"),
                ("stream ls", of_a_shared_log, "\"orders\" records=4 "),
                ("stream info orders", of_a_shared_log, "records=4 "),
                ("group ls", of_a_shared_log, "group \"workers\" "),
                (
                    "group info workers --stream orders",
                    of_a_shared_log,
                    "lag=",
                ),
                (
                    "group reset workers --stream orders --to 2",
                    of_a_shared_log,
                    "-> 2",
                ),
                ("verify", of_a_shared_log, ""),
                ("repair", Key::Checked, ""),
                ("scrub", Key::Unknown, ""),
                ("migrate", Key::Unknown, ""),
                ("top --once", Key::Unknown, ""),
                (&format!("backup --out {backup}"), Key::Unknown, ""),
            ] {
                let context = format!("{mode}, {command}");
                if wanted == Key::Needed {
                    let (_, why) = fails(&data, command, 1);
                    assert!(why.contains("there is no key"), "{context}: {why}");
                    assert!(why.contains("--encryption-key-file"), "{context}: {why}");
                }
                let printed = if wanted == Key::Unknown {
                    ironbus(&data, command)
                } else {
                    let command = format!("{command} --encryption-key-file");
                    let (_, why) = fails(&data, &format!("{command} {other}"), 1);
                    assert!(why.contains("is not the one"), "{context}: {why}");
                    ironbus(&data, &format!("{command} {key}"))
                };
                assert!(printed.contains(expected), "{context}: {printed}");
            }
            if !is_shared {
                // It counts the dead letters although it cannot read them.
                let found = ironbus(&data, "verify --json");
                let count = format!("\"dlq_records\":{},", streams.len());
                assert!(found.contains(&count), "{found}");
            }
            ironbus(&copy, &format!("restore --from {backup}"));
            for data in [&data, &copy] {
                let broker = Broker::start(data, &settings);
                let mut client = broker.connect();
                subscribe(&mut client, "orders");
                let messages = client.fetch(10).unwrap().messages;
                let offsets: Vec<_> = messages.iter().map(|m| m.offset).collect();
                assert_eq!(offsets, [2, 3], "{mode}");
                assert!(messages.iter().all(|m| m.payload == MESSAGE));
                assert_eq!(client.stream_info("more").unwrap().head, 0);
                drop(client);
                broker.stop();
            }
            assert_eq!(leaks(&data), 0, "{mode}");
        }
    }

    #[test]
    fn messages_can_be_deleted_without_the_key() {
        for (mode, streams) in MODES {
            let dir = tempfile::tempdir().unwrap();
            let key = key_file(dir.path(), "key", &[7; 32]);
            let data = dir.path().join("data");
            store_everything(&data, &settings(&key, mode), streams);
            let redrive = "dlq redrive --exchange audit --encryption-key-file";
            ironbus(&data, &format!("{redrive} {key}"));
            for (stream, not_redriven) in [("", 0), ("--stream orders", 1)] {
                let command = format!("dlq purge --exchange audit {stream}");
                let (_, would) = fails(&data, &command, 1);
                let expected = format!("{not_redriven} of them were not redriven");
                assert!(would.contains("DELETE 1 "), "{mode}: {would}");
                assert!(would.contains(&expected), "{mode}: {would}");
                let printed = ironbus(&data, &format!("{command} --force"));
                let expected = format!("dropped 1 dead-letter record(s), {not_redriven} of them");
                assert!(printed.contains(&expected), "{mode}: {printed}");
            }
            ironbus(&data, "group rm workers --stream orders --force");
            // A shared log cannot lose a single stream.
            if mode != "shared-wal" {
                for stream in ["orders", "parts", "levels"] {
                    ironbus(&data, &format!("stream purge {stream} --force"));
                }
                ironbus(&data, "stream rm orders --force");
            }
        }
    }

    #[test]
    fn the_key_can_come_from_a_variable() {
        let dir = tempfile::tempdir().unwrap();
        let key = key_file(dir.path(), "key", &[7; 32]);
        let other = key_file(dir.path(), "other", &[8; 32]);
        let data = dir.path().join("data");
        store_everything(&data, &settings(&key, "per-stream"), &[""]);
        let dump = |variable: &str, arguments: &[&str]| {
            let mut command = Command::new(env!("CARGO_BIN_EXE_ironbus"));
            let command = command.arg("dump").arg("--data-dir").arg(&data);
            let command = command.env("IRONBUS_ENCRYPTION_KEY_FILE", variable);
            let output = command.args(arguments).output().unwrap();
            (
                output.status.code(),
                String::from_utf8(output.stdout).unwrap().lines().count(),
            )
        };
        assert_eq!(dump(&key, &[]), (Some(0), 4));
        assert_eq!(dump(&other, &[]), (Some(1), 0));
        // The flag comes first.
        assert_eq!(dump(&other, &["--encryption-key-file", &key]), (Some(0), 4));
    }

    /// Otherwise there would be one stream more that is not encrypted, and the broker would not start with the key.
    #[test]
    fn a_stream_is_not_created_without_the_encryption_that_was_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let key = key_file(dir.path(), "key", &[7; 32]);
        let data = dir.path().join("data");
        store_everything(&data, &["--dead-letter-exchange", "audit"], &[""]);
        let before = files(&data);
        for command in ["stream create orders", "stream bind a.b orders"] {
            let command = format!("{command} --encryption-key-file {key}");
            let (_, why) = fails(&data, &command, 1);
            assert!(why.contains("is encrypted"), "{command}: {why}");
        }
        assert!(files(&data) == before, "something was changed");
        // A command that only reads has no use for the key, and that does no harm.
        ironbus(&data, &format!("dump --encryption-key-file {key}"));
    }
}
