// SPDX-License-Identifier: MIT OR Apache-2.0
//! What becomes of a node in all kinds of crashes is tested in [`super::super::node`].

use ironbus_storage::admin::snapshot_data_dir;
use ironbus_storage::fs::InMemoryFs;

use super::super::restore::restore;
use super::super::restore::tests::{backup, files, node, NODE};
use super::*;

/// Such a node has no log yet, but there is nothing that its files could lack.
#[test]
fn a_node_that_was_never_started_has_what_was_in_its_backup() {
    let (backup, dir) = (backup(), InMemoryFs::new());
    restore(&backup, &dir, NODE, false).unwrap();
    let before = files(&dir);
    let found = find(&dir).unwrap();
    assert_eq!(found.last, None);
    let again = InMemoryFs::new();
    snapshot_data_dir(&found.files, &again).unwrap();
    assert_eq!(files(&again), files(&backup));
    assert_eq!(files(&dir), before);
}

#[test]
fn files_without_their_log_are_refused() {
    let dir = InMemoryFs::new();
    assert!(matches!(find(&dir), Err(FilesError::Nothing)));
    let dir = node();
    assert!(matches!(find(&dir), Err(FilesError::Log(_))));
    let raft = dir.subdir(RAFT_DIR).unwrap();
    for name in raft.list().unwrap() {
        raft.remove(&name).unwrap();
    }
    for name in raft.list_subdirs().unwrap() {
        let below = raft.subdir(&name).unwrap().subdir("61").unwrap();
        for name in below.list().unwrap() {
            below.remove(&name).unwrap();
        }
    }
    assert!(matches!(find(&dir), Err(FilesError::LogIsGone)));
    // The one that says who the node is can be gone, too.
    dir.remove("node.ckpt").unwrap();
    assert!(matches!(find(&dir), Err(FilesError::LogIsGone)));
}
