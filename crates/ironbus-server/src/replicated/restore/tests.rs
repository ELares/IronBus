// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::BTreeMap;

use ironbus_core::clock::ManualClock;
use ironbus_core::types::RecordFlags;
use ironbus_storage::admin::snapshot_data_dir;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::layout::{check_layout_marker, owner, Owner};
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::sim::{seeds, SplitMix64};

use super::super::identity::{DataId, Member, Members, Wish};
use super::super::node::RAFT_DIR;
use super::*;

/// All files in a directory and below it, and what is in them.
pub(in crate::replicated) type Files = BTreeMap<String, Vec<u8>>;

/// More than anything here has steps. No loop goes further, so that no test can run for ever.
const MANY: u64 = 1_000;

/// The node of these tests.
pub(in crate::replicated) const NODE: u64 = 2;

/// What a broker without a cluster has on its disk, with so many messages in each of two streams.
pub(in crate::replicated) fn data(messages: u8) -> InMemoryFs {
    let root = InMemoryFs::new();
    let streams = root.subdir("streams").unwrap();
    for dir in [root.clone(), streams.subdir("61").unwrap()] {
        let config = LogConfig::new(200).unwrap();
        let mut log = Log::open(dir, ManualClock::new(), config).unwrap();
        for number in 0..messages {
            let record = Append {
                timestamp_ms: 1,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &[number],
            };
            log.append(&record).unwrap();
        }
        log.sync().unwrap();
    }
    root
}

/// A backup of a broker with 7 messages in each stream.
pub(in crate::replicated) fn backup() -> InMemoryFs {
    let backup = InMemoryFs::new();
    snapshot_data_dir(&data(7), &backup).unwrap();
    backup
}

/// The directory of a node that belongs to a cluster. There are messages in the place of its log.
pub(in crate::replicated) fn node() -> InMemoryFs {
    let dir = InMemoryFs::new();
    let mut identity = Identity::open(&dir, NODE, vec![NODE], false).unwrap();
    let (data_id, counts) = (identity.card().data, true);
    let member = Member {
        data: data_id,
        counts,
    };
    let members = Members {
        cluster: DataId::default(),
        since: 5,
        nodes: [(NODE, member)].into(),
    };
    identity.join(members).unwrap();
    copy(&data(40), &dir.subdir(FILES_DIR).unwrap());
    copy(&data(5), &dir.subdir(RAFT_DIR).unwrap());
    dir
}

fn collect(dir: &InMemoryFs, path: &str, found: &mut Files) {
    for name in dir.list().unwrap() {
        let content = dir.open(&name).unwrap().snapshot();
        found.insert(format!("{path}{name}"), content);
    }
    for name in dir.list_subdirs().unwrap() {
        let below = dir.subdir(&name).unwrap();
        collect(&below, &format!("{path}{name}/"), found);
    }
}

pub(in crate::replicated) fn files(dir: &InMemoryFs) -> Files {
    let mut found = Files::new();
    collect(dir, "", &mut found);
    found
}

/// Writes the files of `from` into the directory `to`, and makes them durable.
fn copy(from: &InMemoryFs, to: &InMemoryFs) {
    for name in from.list().unwrap() {
        let file = to.create_new(&name).unwrap();
        let content = from.open(&name).unwrap().snapshot();
        file.write_all_at(&content, 0).unwrap();
        file.sync_all().unwrap();
    }
    to.sync_dir().unwrap();
    for name in from.list_subdirs().unwrap() {
        copy(&from.subdir(&name).unwrap(), &to.subdir(&name).unwrap());
    }
}

/// What a broker finds that starts here, with or without a node around it, apart from the marker. `None` if nobody starts.
fn found_by_a_broker(disk: &InMemoryFs) -> Option<Files> {
    let copied = InMemoryFs::new();
    copy(disk, &copied);
    let node = Identity::open(&copied, NODE, vec![NODE], false);
    if owner(disk).unwrap() == Owner::Node {
        let _ = node.ok()?;
        let dir = copied.subdir(FILES_DIR).unwrap();
        check_layout_marker(&dir).ok()?;
        return Some(without_marker(files(&dir)));
    }
    // A node may only begin here if there is nothing at all.
    assert!(node.is_err() || files(disk).is_empty());
    let mut found = without_marker(files(disk));
    // A broker without a cluster does not know this directory.
    found.retain(|path, _| !path.starts_with(FILES_DIR));
    Some(found)
}

fn without_marker(mut files: Files) -> Files {
    files.remove(LAYOUT_MARKER_FILE);
    files
}

/// Whatever interrupts it, and whatever a power loss leaves: no broker starts with a part of the files, and a second try completes them.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn an_interrupted_restore_is_noticed() {
    let backup = backup();
    let expected = without_marker(files(&data(7)));
    let mut random = SplitMix64::new(seeds(1..2).start);
    let broker = || data(40);
    let targets: [(&str, &dyn Fn() -> InMemoryFs); 3] = [
        ("nothing", &InMemoryFs::new),
        ("a broker", &broker),
        ("a node", &node),
    ];
    for (kind, new_target) in targets {
        let (mut refused, mut is_done) = (0, false);
        for changes in 0..MANY {
            let disk = new_target();
            let before = found_by_a_broker(&disk);
            assert!(before.is_some());
            let (target, control) = FaultFs::new(disk.clone());
            control.stop_after(changes);
            is_done = restore(&backup, &target, NODE, true).is_ok();
            for loses_power in [false, true] {
                let context = format!("{kind}, {changes} changes, {loses_power}");
                if loses_power {
                    disk.simulate_power_loss_with(random.next_u64());
                }
                let found = found_by_a_broker(&disk);
                refused += u32::from(found.is_none());
                let is_complete = found.as_ref() == Some(&expected);
                assert!(
                    is_complete || (!is_done && (found.is_none() || found == before)),
                    "{context}"
                );
            }
            // Now nothing interrupts it.
            restore(&backup, &disk, NODE, true).unwrap();
            let is_complete = found_by_a_broker(&disk).as_ref() == Some(&expected);
            assert!(is_complete, "{kind}, {changes} changes");
            assert_eq!(disk.list().unwrap(), [LAYOUT_MARKER_FILE, FILE]);
            assert_eq!(disk.list_subdirs().unwrap(), [FILES_DIR]);
            let identity = Identity::open(&disk, NODE, vec![1, NODE], false).unwrap();
            assert_eq!(identity.card().wish, Wish::Share);
            if is_done {
                break;
            }
        }
        assert!(is_done, "{kind}: a restore has too many steps");
        println!("{kind}: nobody starts after {refused} of the interruptions");
        assert!(refused > 50, "{kind}: {refused}");
    }
}

/// It only deletes something if it was told to, and if it has something for its place.
#[test]
fn a_restore_that_is_refused_changes_nothing() {
    let good = backup();
    let damaged = backup();
    let path = ["data", "streams", "61"].into_iter();
    let dir = path.fold(damaged.clone(), |dir, name| dir.subdir(name).unwrap());
    let name = dir.list().unwrap().remove(0);
    let file = dir.open(&name).unwrap();
    file.write_all_at(b"x", 100).unwrap();
    for disk in [data(40), node()] {
        let before = files(&disk);
        let refused = restore(&good, &disk, NODE, false);
        assert!(matches!(refused, Err(BackupError::TargetNotEmpty(_))));
        assert!(restore(&damaged, &disk, NODE, true).is_err());
        assert!(restore(&InMemoryFs::new(), &disk, NODE, true).is_err());
        assert!(files(&disk) == before, "something has changed");
    }
    // The lock of whoever restores it does not count.
    let disk = InMemoryFs::new();
    disk.create_new(LOCK_FILE_NAME).unwrap();
    restore(&good, &disk, NODE, false).unwrap();
    assert!(disk.exists(LOCK_FILE_NAME).unwrap());
}
