// SPDX-License-Identifier: MIT OR Apache-2.0
//! Encryption at rest (#780): its settings, and that a broker only starts with the key of its data directory.

#![cfg(unix)]

mod broker;
#[cfg(feature = "encryption")]
mod commands;

use broker::refused;
use std::path::Path;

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
    for settings in [&with(&key, "7")[..], &with(&key, "7")[..2], &with_config] {
        let why = refused(&dir.path().join("data"), settings);
        assert!(why.contains("this build cannot encrypt"), "{why}");
    }
}

#[cfg(feature = "encryption")]
mod with_encryption {
    use super::*;
    use broker::{message, Broker};
    use commands::{fails, files, ironbus};

    const MESSAGE: &[u8] = b"a secret message";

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
            let is_readable = |file: &Vec<u8>| file.windows(MESSAGE.len()).any(|w| w == MESSAGE);
            assert_eq!(files(&data).values().any(is_readable), name == "plain");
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
            (&and(&["--dead-letter-exchange", "audit"]), "dead letters"),
            (&and(&["--storage-mode", "shared-wal"]), "shared-wal"),
            (
                &and(&["--cluster-id", "1", "--cluster-peer", "1=127.0.0.1:1"]),
                "the copies",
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

    /// Except for those that read or cut off messages, or make a log.
    #[test]
    fn the_commands_for_a_stopped_broker_need_no_key() {
        let dir = tempfile::tempdir().unwrap();
        let key = key_file(dir.path(), "key", &[7; 32]);
        let (data, copy) = (dir.path().join("data"), dir.path().join("copy"));
        let broker = Broker::start(&data, &with(&key, "7"));
        let mut client = broker.connect();
        client.produce(&message(MESSAGE)).unwrap();
        for _ in 0..3 {
            client.publish_to("orders", &message(MESSAGE)).unwrap();
        }
        client.subscribe_to("orders", "workers").unwrap();
        for message in client.fetch(2).unwrap().messages {
            assert!(client.ack(message.offset, message.generation).unwrap());
        }
        drop(client);
        broker.stop();

        for command in [
            "peek",
            "dump",
            "repair --apply --force",
            "stream create more",
            "stream bind a.b more",
        ] {
            let (_, why) = fails(&data, command, 70);
            assert!(why.contains("there is no key"), "{command}: {why}");
        }
        let backup = dir.path().join("backup").display().to_string();
        for command in [
            "verify",
            "scrub",
            "repair",
            "migrate",
            "dlq ls",
            "top --once",
            "stream ls",
            "group info workers --stream orders",
            "group reset workers --stream orders --to 1",
            &format!("backup --out {backup}"),
        ] {
            ironbus(&data, command);
        }
        ironbus(&copy, &format!("restore --from {backup}"));
        for data in [&data, &copy] {
            let broker = Broker::start(data, &with(&key, "7"));
            let mut client = broker.connect();
            client.subscribe_to("orders", "workers").unwrap();
            let messages = client.fetch(10).unwrap().messages;
            let offsets: Vec<_> = messages.iter().map(|m| m.offset).collect();
            assert_eq!(offsets, [1, 2]);
            assert!(messages.iter().all(|m| m.payload == MESSAGE));
            drop(client);
            broker.stop();
        }
        for command in ["group rm workers --stream", "stream purge", "stream rm"] {
            ironbus(&data, &format!("{command} orders --force"));
        }
    }
}
