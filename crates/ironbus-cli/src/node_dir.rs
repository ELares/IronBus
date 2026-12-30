// SPDX-License-Identifier: MIT OR Apache-2.0
//! The data directory of a node of a cluster. What its broker stores is in a directory below it, and all nodes have the same files there
//! (see [`ironbus_server::replicated`]).
//!
//! A command that works without a broker can look at these files. But it must not change them, because the other nodes would not do the
//! same.

use std::path::{Path, PathBuf};

use ironbus_server::replicated::node::FILES_DIR;
use ironbus_storage::fs::StdFs;
use ironbus_storage::layout::{check_layout_marker, owner, Owner, UNFINISHED_COPY};
use ironbus_storage::segment::StorageError;

use crate::{context, map_offline_err, CliError};

/// The data directory of the node that `dir` belongs to: `dir` itself, or the one above it.
pub(crate) fn node_of(dir: &Path) -> Option<PathBuf> {
    let is_node = |dir: &Path| {
        let owner = owner(&StdFs::read_only(dir.to_path_buf()));
        matches!(owner, Ok(Owner::Node))
    };
    if is_node(dir) {
        return Some(dir.to_path_buf());
    }
    // It can also be called `.`, or be a link.
    let dir = dir.canonicalize().ok()?;
    let above = dir.parent().filter(|_| dir.ends_with(FILES_DIR))?;
    is_node(above).then(|| above.to_path_buf())
}

/// The arguments of a command, with the files of a node in the place of its data directory. `None` if they stay as they are.
///
/// # Errors
/// [`CliError::Usage`] if the command would change these files, and [`CliError::Corrupt`] if the node was still getting them from another
/// one when it ended.
pub(crate) fn look_into_files(
    command: &str,
    args: &[String],
) -> Result<Option<Vec<String>>, CliError> {
    let only_looks = match command {
        "backup" | "migrate" | "top" => true,
        "repair" => !args.iter().any(|arg| arg == "--apply"),
        "restore" | "dict" => false,
        "peek" | "dump" | "scrub" | "verify" | "group" | "stream" | "dlq" => {
            context::only_looks(command, args)
        }
        // The others have no data directory, or know what a node is.
        _ => return Ok(None),
    };
    // It makes the directory of a node, also in the place of another one.
    let is_for_node = command == "restore" && args.iter().any(|arg| arg == "--cluster-id");
    let mut found = None;
    for at in 1..args.len() {
        if args[at - 1] != "--data-dir" {
            continue;
        }
        let Some(node) = node_of(Path::new(&args[at])) else {
            continue;
        };
        if is_for_node && node == Path::new(&args[at]) {
            continue;
        }
        if !only_looks {
            return Err(CliError::Usage(format!(
                "`{command}` cannot change {}: it belongs to a node of a cluster, and all nodes have the same files, \
                 so only the broker of the cluster can change them",
                args[at]
            )));
        }
        let files = node.join(FILES_DIR);
        if let Err(
            error @ StorageError::IncompatibleLayoutVersion {
                found: UNFINISHED_COPY,
                ..
            },
        ) = check_layout_marker(&StdFs::read_only(files.clone()))
        {
            return Err(map_offline_err(&files, &error));
        }
        found.get_or_insert_with(|| args.to_vec())[at] = files.display().to_string();
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_storage::layout::{mark_node_of_a_cluster, open_or_upgrade};
    use ironbus_storage::replicated::Applier;

    #[test]
    fn a_command_looks_into_the_files_of_a_node_and_never_changes_them() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name).display().to_string();
        let (node, files) = (path("node"), path("node/files"));
        for dir in [&files, &path("broker/files")] {
            std::fs::create_dir_all(dir).unwrap();
            open_or_upgrade(&StdFs::new(dir.into())).unwrap();
        }
        mark_node_of_a_cluster(&StdFs::new((&node).into())).unwrap();
        open_or_upgrade(&StdFs::new(path("broker").into())).unwrap();
        // The same directory, as it can be called.
        let link = path("link");
        std::os::unix::fs::symlink(&files, &link).unwrap();
        let look = |command: &str, dir: &str| {
            let words: Vec<_> = command.split(' ').map(str::to_owned).collect();
            let args = [&words[1..], &["--data-dir".to_owned(), dir.to_owned()]].concat();
            look_into_files(&words[0], &args).map(|args| args.map(|args| args.concat()))
        };
        for command in [
            "peek",
            "dump",
            "scrub",
            "verify",
            "backup --out x",
            "migrate",
            "top",
            "repair",
            "group ls",
            "group info g",
            "stream ls",
            "stream info s",
            "dlq ls",
            "dlq peek",
        ] {
            let words = command.split(' ').skip(1).collect::<String>();
            let found = look(command, &node).unwrap();
            assert_eq!(found, Some(format!("{words}--data-dir{files}")));
            for same in [&files, &link] {
                let found = look(command, same).unwrap().unwrap();
                assert!(found.ends_with("node/files"), "{command}: {found}");
            }
            for other in ["broker", "broker/files", "nowhere"] {
                assert!(look(command, &path(other)).unwrap().is_none(), "{command}");
            }
        }
        for command in [
            "repair --apply",
            "restore --from x",
            "dict ls",
            "group reset g --to 1",
            "group rm g",
            "stream create s",
            "stream purge s",
            "dlq redrive",
            "dlq purge",
        ] {
            for of_a_node in [&node, &files, &link] {
                let error = look(command, of_a_node).unwrap_err();
                assert!(matches!(error, CliError::Usage(_)), "{command}: {error}");
            }
            assert!(look(command, &path("broker")).unwrap().is_none());
        }
        // This begins a new cluster, so it may have the directory of a node, but not only the files in it.
        let restore = "restore --from x --cluster-id 1 --force";
        assert!(look(restore, &node).unwrap().is_none());
        for only_files in [&files, &link] {
            assert!(look(restore, only_files).is_err());
        }

        // The text of a message is no directory.
        assert!(look("pub", &node).unwrap().is_none());

        // The node has got only a part of the files so far, which looks like a loss.
        let mut applier = Applier::new(StdFs::new((&files).into()));
        applier.remove_all(&mut || Ok(())).unwrap();
        for command in ["verify", "peek", "backup --out x"] {
            let error = look(command, &node).unwrap_err();
            assert!(matches!(error, CliError::Corrupt(_)), "{command}: {error}");
            let text = error.to_string();
            assert!(text.contains("some of them are still missing"), "{text}");
        }
    }
}
