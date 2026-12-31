// SPDX-License-Identifier: MIT OR Apache-2.0
//! How many files the broker can have open at the same time, and what it uses them for.
//!
//! Each connection takes one, and so does each open log: that of the default stream, of a named stream, of a partition,
//! and those of their dead letters. Segments stay open for a while after they have been read.

use crate::{ServeConfig, StorageArg, StorageModeArg};
use std::io::Write as _;

/// What the broker needs besides connections, streams and segments: for its listeners, checkpoints and health requests.
const OTHER_FILES: usize = 64;

/// What a node of a cluster needs besides that: for the files that it changes for the others, of which at most 256 stay open, for the log
/// of these changes, and for two connections to each other node.
const FILES_OF_A_NODE: usize = 336;

/// What an open stream needs: for its newest segment, for its dead letters, and for the one finished segment that it
/// can always keep open.
const FILES_PER_STREAM: usize = 3;

/// Lets the broker open as many files as the system allows. If that is not enough for the connections and streams in
/// `config`, fewer streams stay open, and the operator is told. The broker itself connects to others with so many
/// `connections`.
pub(crate) fn prepare(config: &mut ServeConfig, is_node: bool, connections: usize) {
    let files = raise_limit();
    // Without a disk, only connections take files.
    let (Some(files), StorageArg::Disk) = (files, config.storage) else {
        return;
    };
    let others = OTHER_FILES + connections + if is_node { FILES_OF_A_NODE } else { 0 };
    let shares = Shares::of(files, config.max_connections, others);
    ironbus_storage::open_segments::set_max_kept_open(shares.segments);
    let max_open_streams = match config.storage_mode {
        StorageModeArg::PerStream => config.max_open_streams,
        // The streams have no log of their own.
        StorageModeArg::SharedWal => 0,
    };
    if let Some(warning) = shares.warning(files, config.max_connections, max_open_streams) {
        // A broken stderr does not keep the broker from starting.
        let _ = writeln!(std::io::stderr(), "WARN: open files: {warning}");
    }
    if max_open_streams == 0 || max_open_streams > shares.streams {
        config.max_open_streams = shares.streams;
    }
}

/// How many files each use of them can have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Shares {
    /// How many segments all logs together keep open after they have been read.
    segments: usize,
    /// How many named streams stay open. The others are closed, and opened again when somebody uses them.
    streams: usize,
    /// How many connections there is room for then.
    connections: usize,
}

impl Shares {
    /// Shares out `files`. A quarter is for segments. Streams get what `max_connections` and `others` leave of the rest, but at
    /// least a quarter as well.
    fn of(files: usize, max_connections: usize, others: usize) -> Shares {
        let segments = files / 4;
        let left = files - segments;
        let for_streams = left
            .saturating_sub(max_connections.saturating_add(others))
            .max(files / 4);
        let streams = (for_streams / FILES_PER_STREAM).max(1);
        Shares {
            segments,
            streams,
            connections: left.saturating_sub(for_streams + others),
        }
    }

    /// What to tell the operator if `files` are not enough for the settings.
    fn warning(
        self,
        files: usize,
        max_connections: usize,
        max_open_streams: usize,
    ) -> Option<String> {
        let mut effects = Vec::new();
        if self.connections < max_connections {
            effects.push(format!(
                "there may be no room for more than {} connections",
                self.connections
            ));
        }
        if self.streams < max_open_streams {
            effects.push(format!("only {} named streams stay open", self.streams));
        }
        if effects.is_empty() {
            return None;
        }
        Some(format!(
            "this process can have only {files} files open, so {}; raise that limit (\"Open files\" in \
             docs/CONFIG.md)",
            effects.join(", and ")
        ))
    }
}

/// Lets this process open as many files as the system allows, and returns how many that is. `None` if that is not
/// known.
///
/// The limit that a process starts with is usually 1024 on Linux and 256 on macOS. It is so low for old programs that
/// cannot handle more. Every process may raise it up to a second limit, which is much higher.
pub(crate) fn raise_limit() -> Option<usize> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` only writes to the struct, which lives until it returns.
    #[allow(unsafe_code)]
    let is_known = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0;
    if !is_known {
        return None;
    }
    let highest = highest_limit(limit.rlim_max);
    if limit.rlim_cur < highest {
        let raised = libc::rlimit {
            rlim_cur: highest,
            ..limit
        };
        // SAFETY: `setrlimit` only reads the struct, which lives until it returns.
        #[allow(unsafe_code)]
        let is_raised = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0;
        if is_raised {
            limit = raised;
        }
    }
    // macOS lets a process have a limit that is higher than what it can get.
    let files = limit.rlim_cur.min(highest);
    Some(usize::try_from(files).unwrap_or(usize::MAX))
}

/// What a process can really get if it may have `max`. macOS says that there is no limit, but has one.
fn highest_limit(max: libc::rlim_t) -> libc::rlim_t {
    #[cfg(target_os = "macos")]
    {
        let mut files: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>();
        // SAFETY: the name ends with a zero, and `len` says how much space there is in `files`. Both live until the
        // call returns, and nothing is changed in the system, because there is no new value.
        #[allow(unsafe_code)]
        let result = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                std::ptr::addr_of_mut!(files).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        match libc::rlim_t::try_from(files) {
            Ok(files) if result == 0 && files > 0 => max.min(files),
            _ => max,
        }
    }
    #[cfg(not(target_os = "macos"))]
    max
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_use_gets_its_share_of_the_files() {
        let shares = |files, max_connections| {
            let shares = Shares::of(files, max_connections, OTHER_FILES);
            (shares.segments, shares.streams, shares.connections)
        };
        assert_eq!(shares(1024, 256), (256, 149, 256));
        assert_eq!(shares(4096, 1024), (1024, 661, 1024));
        // Too few for the connections.
        assert_eq!(shares(1024, 1024), (256, 85, 448));
        assert_eq!(shares(256, 256), (64, 21, 64));
        assert_eq!(shares(10, usize::MAX), (2, 1, 0));
        assert_eq!(shares(0, 1), (0, 1, 0));
        // Those of a node of a cluster leave less for the streams.
        let node = OTHER_FILES + FILES_OF_A_NODE;
        let of_a_node = Shares::of(4096, 1024, node);
        assert_eq!((of_a_node.streams, of_a_node.connections), (549, 1024));
        for others in [OTHER_FILES, node] {
            for files in [others * 4, 4096, 65_535, 1 << 20, usize::MAX] {
                for max_connections in [1, 256, 4096, usize::MAX] {
                    let Shares {
                        segments,
                        streams,
                        connections,
                    } = Shares::of(files, max_connections, others);
                    let used = segments + FILES_PER_STREAM * streams + connections + others;
                    assert!(used <= files, "{used} of {files}");
                    assert!(files - used < FILES_PER_STREAM, "{used} of {files}");
                    assert!(connections <= max_connections);
                }
            }
        }
    }

    #[test]
    fn the_operator_is_told_if_there_are_too_few_files() {
        let effects = |files, max_connections, max_open_streams| {
            let shares = Shares::of(files, max_connections, OTHER_FILES);
            let warning = shares.warning(files, max_connections, max_open_streams)?;
            let text = warning.strip_prefix(&format!(
                "this process can have only {files} files open, so "
            ));
            let effects = text.unwrap().split_once("; raise that limit").unwrap().0;
            Some(effects.to_string())
        };
        assert_eq!(effects(65_536, 1024, 4096), None);
        assert_eq!(effects(1024, 256, 149), None);
        let streams = effects(1024, 256, 150).unwrap();
        assert_eq!(streams, "only 149 named streams stay open");
        let connections = effects(1024, 1024, 85).unwrap();
        assert_eq!(
            connections,
            "there may be no room for more than 448 connections"
        );
        let both = effects(1024, 1024, 86).unwrap();
        assert_eq!(
            both,
            format!("{connections}, and only 85 named streams stay open")
        );
        // `0` means as many streams as there is room for.
        assert_eq!(effects(1024, 256, 0), None);
    }

    #[test]
    fn the_limit_is_raised_once() {
        let files = raise_limit().unwrap();
        assert!(files >= 256, "{files}");
        assert_eq!(raise_limit(), Some(files));
    }
}
