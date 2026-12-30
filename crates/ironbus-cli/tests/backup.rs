// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironbus backup` and `ironbus restore`, and a broker with what they leave behind (#607).
#![cfg(unix)]

mod broker;
mod commands;

use broker::{message, random, refused, Broker};
use commands::{connect, fails, files, ironbus};
use ironbus_storage::admin::restore_data_dir;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::StdFs;
use std::path::Path;

const STREAMS: [&str; 2] = ["", "orders"];

/// Publishes four large messages to each stream. The group `workers` confirms the first two. Then the broker is killed.
fn use_broker(data: &Path) {
    let broker = Broker::start(data, &["--checkpoint-interval", "1"]);
    let mut client = connect(&broker);
    for number in 0..4 {
        client.produce(&message(&random(number))).unwrap();
        let orders = client.publish_to("orders", &message(&random(number)));
        orders.unwrap();
    }
    for stream in STREAMS {
        assert_eq!(consume(&broker, stream, 2), [random(0), random(1)]);
    }
    // The space that the logs have reserved for more messages stays then.
    drop(broker);
}

/// What the group `workers` gets next from `stream`, at most `max` messages. It confirms them.
fn consume(broker: &Broker, stream: &str, max: u32) -> Vec<Vec<u8>> {
    let mut client = connect(broker);
    match stream {
        "" => client.subscribe("workers").unwrap(),
        stream => client.subscribe_to(stream, "workers").unwrap(),
    }
    let messages = client.fetch(max).unwrap().messages;
    for message in &messages {
        assert!(client.ack(message.offset, message.generation).unwrap());
    }
    client.unsubscribe().unwrap();
    messages
        .into_iter()
        .map(|message| message.payload)
        .collect()
}

/// The groups go on where they were, and the backup has nothing but what is there.
#[test]
fn a_broker_goes_on_with_a_restored_backup() {
    let dir = tempfile::tempdir().unwrap();
    let [data, backup, restored] = ["data", "backup", "restored"].map(|name| dir.path().join(name));
    use_broker(&data);
    ironbus(&data, &format!("backup --out {}", backup.display()));
    let segments = files(&backup).into_iter().filter(|(path, _)| {
        let name = path.file_name().unwrap().to_str().unwrap();
        name.starts_with("seg-")
    });
    let segments: usize = segments.map(|(_, content)| content.len()).sum();
    let messages = 2 * 4 * random(0).len();
    assert!(
        segments > messages && segments < messages + 20_000,
        "{segments}"
    );

    ironbus(&restored, &format!("restore --from {}", backup.display()));
    ironbus(&restored, "verify");
    let broker = Broker::start(&restored, &[]);
    for stream in STREAMS {
        assert_eq!(consume(&broker, stream, 10), [random(2), random(3)]);
    }
}

/// After a restore, and if a stream was removed and made again, offsets can mean other messages. So the ids of the histories are
/// other ones. They stay if a broker is killed, and if the messages of a stream are deleted.
#[test]
fn restored_and_removed_streams_have_another_history() {
    let dir = tempfile::tempdir().unwrap();
    let [data, backup, restored] = ["data", "backup", "restored"].map(|name| dir.path().join(name));
    let ids = |data: &Path| {
        let broker = Broker::start(data, &[]);
        let mut client = connect(&broker);
        client.publish_to("orders", &message(b"m")).unwrap();
        STREAMS.map(|stream| client.stream_history(stream).unwrap().unwrap())
    };
    let before = ids(&data);
    assert_eq!(ids(&data), before);
    ironbus(&data, "verify");
    ironbus(&data, "stream purge orders --force");
    assert_eq!(ids(&data), before);

    ironbus(&data, &format!("backup --out {}", backup.display()));
    ironbus(&restored, &format!("restore --from {}", backup.display()));
    let others = ids(&restored);
    assert!(!others.iter().any(|id| before.contains(id)));

    ironbus(&data, "stream rm orders --force");
    let after = ids(&data);
    assert_eq!(after[0], before[0]);
    assert_ne!(after[1], before[1]);
}

/// A restore with `--force` deletes what is in the data directory. That is never the backup.
#[test]
fn a_backup_and_its_data_directory_are_apart() {
    let dir = tempfile::tempdir().unwrap();
    let [data, link, backup] = ["data", "link", "backup"].map(|name| dir.path().join(name));
    use_broker(&data);
    std::os::unix::fs::symlink(&data, &link).unwrap();
    let before = files(&data);
    for out in [&data, &data.join("a/b"), &link.join("c")] {
        let (_, complaint) = fails(&data, &format!("backup --out {}", out.display()), 1);
        assert!(
            complaint.contains("must be outside of the data directory"),
            "{complaint}"
        );
    }
    assert!(files(&data) == before, "a file has changed");
    assert!(!data.join("a").exists());

    // There is only one backup in a directory.
    let command = format!("backup --out {}", backup.display());
    ironbus(&data, &command);
    let taken = files(&backup);
    let (_, complaint) = fails(&data, &command, 1);
    assert!(
        complaint.contains("there already is a backup"),
        "{complaint}"
    );
    assert!(files(&backup) == taken, "a file has changed");

    let restore = |target: &Path, from: &Path| {
        let before = files(dir.path());
        let command = format!("restore --force --from {}", from.display());
        let (_, complaint) = fails(target, &command, 1);
        assert!(
            complaint.contains("must not be in each other"),
            "{complaint}"
        );
        assert!(files(dir.path()) == before, "a file has changed");
    };
    restore(&backup.join("data"), &backup);
    restore(&backup, &backup);
    let inside = data.join("backup");
    std::fs::rename(&backup, &inside).unwrap();
    restore(&data, &inside);
    restore(&link, &inside);
    restore(&data, &link.join("backup"));
}

/// Nobody works with a part of the data as if it were all of it.
#[test]
fn an_interrupted_restore_has_to_be_repeated() {
    const REASON: &str = "a restore from a backup was interrupted here";
    let dir = tempfile::tempdir().unwrap();
    let [data, backup, restored] = ["data", "backup", "restored"].map(|name| dir.path().join(name));
    use_broker(&data);
    ironbus(&data, &format!("backup --out {}", backup.display()));

    std::fs::create_dir(&restored).unwrap();
    let (target, control) = FaultFs::new(StdFs::new(restored.clone()));
    control.stop_after(20);
    restore_data_dir(&StdFs::new(backup.clone()), &target, false).unwrap_err();
    let reason = refused(&restored, &[]);
    assert!(reason.contains(REASON), "{reason}");
    let other = dir.path().join("other");
    for command in ["verify", &format!("backup --out {}", other.display())] {
        let (_, complaint) = fails(&restored, command, 4);
        assert!(complaint.contains(REASON), "{complaint}");
    }

    let command = format!("restore --from {}", backup.display());
    let (_, complaint) = fails(&restored, &command, 1);
    assert!(complaint.contains("--force"), "{complaint}");
    ironbus(&restored, &format!("{command} --force"));
    let broker = Broker::start(&restored, &[]);
    for stream in STREAMS {
        assert_eq!(consume(&broker, stream, 10), [random(2), random(3)]);
    }
}
