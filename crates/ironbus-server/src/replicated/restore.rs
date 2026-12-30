// SPDX-License-Identifier: MIT OR Apache-2.0
//! A new cluster can begin with what is in a backup, for example in one of a broker without a cluster.
//!
//! One node gets the files before its first start. When all nodes are there, this one makes the list of the members
//! ([`super::identity`]). It serves the clients at once, and the others get its files.

use std::io;

use ironbus_storage::admin::{
    check_target, clear_dir, BackupError, CheckedBackup, RestoreOutcome, LOCK_FILE_NAME,
};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::layout::{
    mark_node_of_a_cluster, mark_unfinished_restore, LAYOUT_MARKER_FILE,
};
use ironbus_storage::segment::StorageError;

use super::identity::{Identity, IdentityError, FILE};
use super::node::FILES_DIR;

/// Makes `dir` the data directory of the node `node` of a new cluster, which begins with what is in the `backup`. If `force` is set, what
/// was in the directory gets deleted, apart from the lock.
///
/// If this is interrupted, no broker starts with a part of the files, and doing it again with `force` completes it.
///
/// # Errors
/// As those of [`ironbus_storage::admin::restore_data_dir`]. If the backup is damaged, or if the directory is not empty, nothing has
/// changed.
pub fn restore<B, F>(
    backup: &B,
    dir: &F,
    node: u64,
    force: bool,
) -> Result<RestoreOutcome, BackupError>
where
    B: Filesystem + Clone,
    F: Filesystem + Clone,
{
    let write = |error: io::Error| BackupError::Write(StorageError::Io(error));
    check_target(dir, force)?;
    let backup = CheckedBackup::open(backup)?;
    let files = dir.subdir(FILES_DIR).map_err(write)?;
    mark_unfinished_restore(&files).map_err(BackupError::Write)?;
    // After this, nobody starts with the directory: a broker without a cluster sees that it belongs to a node, and a node with files needs
    // the one that says who it is. Nothing is gone before that.
    if dir.exists(FILE).map_err(write)? {
        dir.remove(FILE).map_err(write)?;
    }
    mark_node_of_a_cluster(dir).map_err(BackupError::Write)?;
    let stays = |name: &str| [FILES_DIR, LAYOUT_MARKER_FILE, LOCK_FILE_NAME].contains(&name);
    clear_dir(dir, &stays).map_err(write)?;
    let outcome = backup.restore_to(&files)?;
    match Identity::prepare(dir, node) {
        Ok(()) => Ok(outcome),
        Err(IdentityError::Storage(error)) => Err(BackupError::Write(error)),
        Err(error) => Err(write(io::Error::other(error.to_string()))),
    }
}

#[cfg(test)]
pub(super) mod tests;
