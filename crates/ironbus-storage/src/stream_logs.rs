// SPDX-License-Identifier: MIT OR Apache-2.0
//! Finds the logs that consumers read in a data directory: that of the default stream, of each named stream, and of
//! each partition and priority level. The commands for a stopped broker use this, so that they reach all of them in the
//! same way.
//!
//! Next to the messages, the directory of a log has the positions of its consumer groups, and its dead letters. If all
//! named streams share one log (#597), only the messages are elsewhere.

use crate::fs::Filesystem;
use crate::layout::{PARTITIONED_STREAMS_SUBDIR, PRIORITY_STREAMS_SUBDIR, STREAMS_SUBDIR};
use crate::naming::{
    parse_partition_subdir_name, parse_stream_subdir_name, partition_subdir_name,
    stream_subdir_name,
};
use std::io;

/// A log that consumers read.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StreamLog {
    /// That of the default stream, in the data directory itself.
    Default,
    /// That of a named stream.
    Named(String),
    /// One partition of a stream.
    Partition(String, u32),
    /// One level of a priority stream.
    Level(String, u32),
}

/// Makes the log of a partition or a priority level from the name of its stream and its number.
type LogOfPart = fn(String, u32) -> StreamLog;

impl StreamLog {
    /// All that there are, sorted. Creates nothing. Directories with other names are left out, as the broker does it.
    ///
    /// # Errors
    /// An IO error from listing a directory.
    pub fn all<F: Filesystem>(data: &F) -> io::Result<Vec<StreamLog>> {
        let mut logs = vec![StreamLog::Default];
        for (stream, _) in streams_in(data, STREAMS_SUBDIR)? {
            logs.push(StreamLog::Named(stream));
        }
        let kinds: [(&str, LogOfPart); 2] = [
            (PARTITIONED_STREAMS_SUBDIR, StreamLog::Partition),
            (PRIORITY_STREAMS_SUBDIR, StreamLog::Level),
        ];
        for (parent, log) in kinds {
            for (stream, dir) in streams_in(data, parent)? {
                let parts = dir.list_subdirs()?;
                let parts = parts
                    .iter()
                    .filter_map(|dir| parse_partition_subdir_name(dir));
                logs.extend(parts.map(|part| log(stream.clone(), part)));
            }
        }
        // They are sorted, because the directories are listed that way, and their names sort like those of the streams.
        Ok(logs)
    }

    /// The name of its stream. Empty for the default stream.
    #[must_use]
    pub fn stream(&self) -> &str {
        match self {
            StreamLog::Default => "",
            StreamLog::Named(stream)
            | StreamLog::Partition(stream, _)
            | StreamLog::Level(stream, _) => stream,
        }
    }

    /// The number of the partition or of the priority level.
    #[must_use]
    pub fn part(&self) -> Option<u32> {
        match self {
            StreamLog::Default | StreamLog::Named(_) => None,
            StreamLog::Partition(_, part) | StreamLog::Level(_, part) => Some(*part),
        }
    }

    /// Its directory, or `None` if there is none. Creates nothing.
    ///
    /// # Errors
    /// An IO error from looking for a directory.
    pub fn dir<F: Filesystem + Clone>(&self, data: &F) -> io::Result<Option<F>> {
        let mut dir = data.clone();
        for name in self.path().split('/').filter(|name| !name.is_empty()) {
            if !dir.subdir_exists(name)? {
                return Ok(None);
            }
            dir = dir.subdir(name)?;
        }
        Ok(Some(dir))
    }

    /// The path to its directory, relative to the data directory. Empty for the default stream.
    #[must_use]
    pub fn path(&self) -> String {
        let parent = match self {
            StreamLog::Default => return String::new(),
            StreamLog::Named(_) => STREAMS_SUBDIR,
            StreamLog::Partition(..) => PARTITIONED_STREAMS_SUBDIR,
            StreamLog::Level(..) => PRIORITY_STREAMS_SUBDIR,
        };
        let stream = stream_subdir_name(self.stream());
        match self.part() {
            Some(part) => format!("{parent}/{stream}/{}", partition_subdir_name(part)),
            None => format!("{parent}/{stream}"),
        }
    }

    /// Its directory, which is created if there is none.
    #[cfg(test)]
    pub(crate) fn create_dir<F: Filesystem + Clone>(&self, data: &F) -> F {
        create_dir(data, &self.path())
    }
}

#[cfg(test)]
fn create_dir<F: Filesystem + Clone>(data: &F, path: &str) -> F {
    let mut names = path.split('/').filter(|name| !name.is_empty());
    names
        .try_fold(data.clone(), |dir, name| dir.subdir(name))
        .unwrap()
}

/// The names of the streams with a directory in `parent`, and these directories.
fn streams_in<F: Filesystem>(data: &F, parent: &str) -> io::Result<Vec<(String, F)>> {
    if !data.subdir_exists(parent)? {
        return Ok(Vec::new());
    }
    let parent = data.subdir(parent)?;
    let mut streams = Vec::new();
    for dir in parent.list_subdirs()? {
        if let Some(stream) = parse_stream_subdir_name(&dir) {
            streams.push((stream, parent.subdir(&dir)?));
        }
    }
    Ok(streams)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::InMemoryFs;

    /// Every log is found, in the directory that the broker uses, and nothing is created by looking for it.
    #[test]
    fn every_log_of_a_stream_is_found() {
        let data = InMemoryFs::new();
        assert_eq!(StreamLog::all(&data).unwrap(), [StreamLog::Default]);
        assert_eq!(data.list_subdirs().unwrap(), [""; 0]);

        let logs = [
            StreamLog::Default,
            StreamLog::Named("jobs".to_string()),
            StreamLog::Named("orders".to_string()),
            StreamLog::Partition("orders".to_string(), 0),
            StreamLog::Partition("orders".to_string(), 11),
            StreamLog::Level("alarms".to_string(), 2),
        ];
        let paths = [
            "",
            "streams/6a6f6273",
            "streams/6f7264657273",
            "pstreams/6f7264657273/p-00000000",
            "pstreams/6f7264657273/p-0000000b",
            "prstreams/616c61726d73/p-00000002",
        ];
        let others = ["streams/x", "pstreams/6f7264657273/x", "other"];
        for path in paths.iter().chain(&others) {
            create_dir(&data, path).create_new("file").unwrap();
        }
        assert_eq!(StreamLog::all(&data).unwrap(), logs);
        for (log, path) in logs.iter().zip(paths) {
            assert_eq!(log.path(), path);
            let dir = log.dir(&data).unwrap().unwrap();
            dir.create_new("found").unwrap();
            assert!(create_dir(&data, path).exists("found").unwrap(), "{path}");
        }
        let names: Vec<_> = logs.iter().map(|log| (log.stream(), log.part())).collect();
        let orders = [("orders", None), ("orders", Some(0)), ("orders", Some(11))];
        assert_eq!(names[..2], [("", None), ("jobs", None)]);
        assert_eq!(names[2..5], orders);
        assert_eq!(names[5], ("alarms", Some(2)));

        let absent = [
            StreamLog::Named("alarms".to_string()),
            StreamLog::Partition("jobs".to_string(), 0),
            StreamLog::Partition("orders".to_string(), 1),
            StreamLog::Level("orders".to_string(), 0),
        ];
        for log in absent {
            assert!(log.dir(&data).unwrap().is_none(), "{log:?}");
        }
        assert_eq!(StreamLog::all(&data).unwrap(), logs);
    }
}
