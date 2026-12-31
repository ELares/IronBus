// SPDX-License-Identifier: MIT OR Apache-2.0
//! The logs that messages are in, and what belongs to each of them: a directory, and the groups that read it. Because of
//! this, the code for consumers is the same for every kind of stream.

use super::{read_one, Engine, EngineError, GroupRef, StreamPart, WorkGroup, SHARED_WAL_SUBDIR};
use ironbus_core::clock::Clock;
use ironbus_core::partition::PartitionIndex;
use ironbus_core::types::Offset;
use ironbus_storage::damage::DamagedRange;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::Log;
use ironbus_storage::segment::OwnedRecord;
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::StreamId;
use std::collections::BTreeMap;

/// Names one of the logs that messages are in. A stream has one, or one for each of its partitions or priority levels.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct LogId {
    pub(super) stream: StreamId,
    /// The number of the partition or priority level.
    pub(super) part: Option<u32>,
}

impl LogId {
    /// The log of the default stream.
    pub(super) fn root() -> LogId {
        LogId::of(StreamId::default_stream())
    }

    /// The log of a stream that has only one.
    pub(super) fn of(stream: StreamId) -> LogId {
        LogId { stream, part: None }
    }

    /// The log of the stream with this name, which has only one. The default stream has the name `""`.
    ///
    /// # Errors
    /// [`EngineError::InvalidStreamName`] if no stream can have this name.
    pub(super) fn whole(stream: &str) -> Result<LogId, EngineError> {
        match stream {
            "" => Ok(LogId::root()),
            name => Ok(LogId::of(StreamId::named(name)?)),
        }
    }
}

/// A log, and how many bytes the messages in it have. The one with the most is the greatest.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct StoredLog {
    pub(super) bytes: u64,
    pub(super) log: LogId,
}

/// Where a group gets its messages from.
pub(super) enum Source<'a, F: Filesystem, C: Clock + Clone> {
    Log(&'a Log<F, C>),
    /// The messages of one stream in the log that all named streams share.
    Shared(&'a SharedWal<F, C>, &'a StreamId),
}

impl<F: Filesystem, C: Clock + Clone> Source<'_, F, C> {
    /// The first message that has not been deleted.
    pub(super) fn earliest(&self) -> Offset {
        match self {
            Source::Log(log) => log.earliest_offset(),
            Source::Shared(wal, stream) => Offset::new(wal.stream_earliest(stream)),
        }
    }

    /// The offset after the last message that is on the disk.
    pub(super) fn end(&self) -> Offset {
        match self {
            Source::Log(log) => log.flushed_offset(),
            Source::Shared(wal, stream) => Offset::new(wal.stream_durable_len(stream)),
        }
    }

    /// The message at `offset`, or the next one if compaction has removed that one. `None` if it has also removed all that came
    /// after it.
    pub(super) fn read(
        &self,
        offset: Offset,
    ) -> Result<Result<Option<OwnedRecord>, DamagedRange>, EngineError> {
        let read = match self {
            Source::Log(log) => match read_one(log.read_from(offset, 1), offset) {
                Err(EngineError::MissingRecord { .. }) if log.is_compacted(offset) => {
                    return Ok(Ok(None));
                }
                read => read,
            },
            Source::Shared(wal, stream) => read_one(wal.read_at(stream, offset.get()), offset),
        };
        Ok(read?.map(Some))
    }
}

/// The groups that read a log, by name.
pub(super) type Groups = BTreeMap<String, WorkGroup>;

/// The position of each group that is on the disk, by the name of the group.
pub(super) type SavedPositions = BTreeMap<String, u64>;

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// The logs of `stream`.
    pub(super) fn logs_in(&self, stream: &StreamId) -> Vec<LogId> {
        let log = LogId::of(stream.clone());
        match self.partitioned.get(stream) {
            Some(parts) => (0..parts.count().get())
                .map(|part| LogId {
                    part: Some(part),
                    ..log.clone()
                })
                .collect(),
            None => vec![log],
        }
    }

    /// The logs that `group` reads. There are none if no stream can have the name that it says.
    pub(super) fn logs_of_group(&self, group: &GroupRef<'_>) -> Vec<LogId> {
        match (LogId::whole(group.stream), group.part) {
            (Ok(log), StreamPart::Partition(partition)) => vec![LogId {
                part: Some(partition),
                ..log
            }],
            (Ok(log), StreamPart::Whole | StreamPart::Levels) => self.logs_in(&log.stream),
            (Err(_), _) => Vec::new(),
        }
    }

    /// Every log that a group reads, or has read.
    pub(super) fn logs_with_groups(&self) -> Vec<LogId> {
        let named = self.named_streams.keys().cloned().map(LogId::of);
        let parts = self.partition_consumers.keys().cloned();
        std::iter::once(LogId::root())
            .chain(named)
            .chain(parts)
            .collect()
    }

    /// The groups in memory that are `wanted`, and the log that each of them reads.
    pub(super) fn groups_where(&self, wanted: impl Fn(&WorkGroup) -> bool) -> Vec<(LogId, String)> {
        let mut found = Vec::new();
        for log in self.logs_with_groups() {
            if let Some((groups, _)) = self.groups_of(&log) {
                let groups = groups.iter().filter(|(_, group)| wanted(group));
                found.extend(groups.map(|(name, _)| (log.clone(), name.clone())));
            }
        }
        found
    }

    /// All open logs. The one that all named streams share is there under the name of its directory.
    pub(super) fn stored_logs(&self) -> Vec<StoredLog> {
        let mut logs = vec![StoredLog {
            bytes: self.log.durable_record_bytes(),
            log: LogId::root(),
        }];
        if let (Some(wal), Ok(name)) = (&self.shared_wal, StreamId::named(SHARED_WAL_SUBDIR)) {
            logs.push(StoredLog {
                bytes: wal.shared_log().durable_record_bytes(),
                log: LogId::of(name),
            });
        }
        logs.extend(self.streams.stream_ids().into_iter().map(|id| StoredLog {
            bytes: self.streams.stored_bytes(&id),
            log: LogId::of(id),
        }));
        for id in self.partitioned.keys() {
            logs.extend(self.stored_parts(id));
        }
        logs
    }

    /// The logs of a stream with partitions or priority levels.
    pub(super) fn stored_parts(&self, id: &StreamId) -> impl Iterator<Item = StoredLog> + '_ {
        let stream = id.clone();
        self.partitioned.get(id).into_iter().flat_map(move |parts| {
            let stream = stream.clone();
            (0..parts.count().get()).map(move |part| StoredLog {
                bytes: parts
                    .partition(PartitionIndex::new(part))
                    .map_or(0, Log::durable_record_bytes),
                log: LogId {
                    stream: stream.clone(),
                    part: Some(part),
                },
            })
        })
    }

    /// The log itself, for a change. `None` if there is no such log, if it is closed, or if it is in the one that all named
    /// streams share.
    pub(super) fn log_mut(&mut self, log: &LogId) -> Option<&mut Log<F, C>> {
        match log.part {
            Some(part) => self.partition_log_mut(&log.stream, PartitionIndex::new(part)),
            None if log.stream.is_default() => Some(&mut self.log),
            None => self.streams.get_mut(&log.stream),
        }
    }

    /// The log that all named streams share, if `log` is in it.
    pub(super) fn shared_wal_of(&mut self, log: &LogId) -> Option<&mut SharedWal<F, C>> {
        let wal = self.shared_wal.as_mut();
        wal.filter(|_| !log.stream.is_default())
    }

    /// Deletes messages that no consumer needs from a log, also from the segment that it writes to, as far as retention
    /// allows it. Returns how many bytes they had. If retention has a bound for the size of a log, that is one segment.
    ///
    /// This is for logs that share a limit. All together can reach it before one of them has as much as its bound allows.
    pub(super) fn reap_read(&mut self, stored: &StoredLog) -> u64 {
        let mut bounds = self.retention;
        bounds.max_bytes = bounds.max_bytes.min(stored.bytes.saturating_sub(1));
        let log = &stored.log;
        let shared_floor = Offset::new(self.shared_reap_floor());
        let (name, done) = if let Some(wal) = self.shared_wal_of(log) {
            let done = wal.reap_with_active(bounds, shared_floor);
            (SHARED_WAL_SUBDIR, done)
        } else {
            let head = self.source_of(log).map_or(0, |source| source.end().get());
            let needed = self.first_needed(log, head);
            let reaped = self.log_mut(log);
            let reaped = reaped.map(|log| log.reap_with_active(bounds, needed));
            (log.stream.name(), reaped.unwrap_or_default())
        };
        let deleted = self.record_housekeeping(name, done);
        if deleted > 0 && log.stream.is_default() {
            self.give_up_deleted();
        }
        deleted
    }

    /// What `log` has. `None` if there is no such log, or if it is closed.
    pub(super) fn source_of<'a>(&'a self, log: &'a LogId) -> Option<Source<'a, F, C>> {
        let log = match (log.part, &self.shared_wal) {
            (Some(part), _) => {
                let parts = self.partitioned.get(&log.stream)?;
                parts.partition(PartitionIndex::new(part))?
            }
            (None, _) if log.stream.is_default() => &self.log,
            (None, Some(wal)) => return Some(Source::Shared(wal, &log.stream)),
            (None, None) => self.streams.get(&log.stream)?,
        };
        Some(Source::Log(log))
    }

    /// Does `action` in the directory of `log`. It is there even if the log itself is closed, or is in the one that all
    /// named streams share. Returns `None` if there is no such log.
    ///
    /// # Errors
    /// What `action` returns, or an IO error from finding the directory.
    pub(super) fn in_dir_of<T>(
        &self,
        log: &LogId,
        action: impl FnOnce(&F) -> Result<T, EngineError>,
    ) -> Result<Option<T>, EngineError> {
        match log.part {
            Some(part) => {
                let parts = self.partitioned.get(&log.stream);
                let log = parts.and_then(|parts| parts.partition(PartitionIndex::new(part)));
                log.map(|log| action(log.filesystem())).transpose()
            }
            None if log.stream.is_default() => action(self.log.filesystem()).map(Some),
            None => {
                let dir = self.named_stream_dir(&log.stream)?;
                dir.map(|dir| action(&dir)).transpose()
            }
        }
    }

    /// The groups that read `log`, and what the disk says about them.
    pub(super) fn groups_of(&self, log: &LogId) -> Option<(&Groups, &SavedPositions)> {
        let consumers = match log.part {
            Some(_) => self.partition_consumers.get(log)?,
            None if log.stream.is_default() => {
                return Some((&self.groups, &self.group_last_checkpointed));
            }
            None => self.named_streams.get(&log.stream)?,
        };
        Some((&consumers.groups, &consumers.group_last_checkpointed))
    }

    /// [`Engine::groups_of`] for a change.
    pub(super) fn groups_of_mut(
        &mut self,
        log: &LogId,
    ) -> Option<(&mut Groups, &mut SavedPositions)> {
        let consumers = match log.part {
            Some(_) => self.partition_consumers.get_mut(log)?,
            None if log.stream.is_default() => {
                return Some((&mut self.groups, &mut self.group_last_checkpointed));
            }
            None => self.named_streams.get_mut(&log.stream)?,
        };
        Some((
            &mut consumers.groups,
            &mut consumers.group_last_checkpointed,
        ))
    }

    /// The group `name` that reads `log`. If it is not in memory, it goes on where it was, or is created.
    ///
    /// # Errors
    /// - [`EngineError::UnknownStream`] if there is no such log.
    /// - [`EngineError::InvalidGroupName`], or [`EngineError::TooManyGroups`] if the group would be one too many.
    /// - A storage error from opening the stream, or from reading what the disk says about the group.
    pub(super) fn group_in(
        &mut self,
        log: &LogId,
        name: &str,
        now: u64,
    ) -> Result<&mut WorkGroup, EngineError> {
        match log.part {
            Some(part) => self.group_of_part(&log.stream, part, name, now),
            None if log.stream.is_default() => self.default_stream_group(name, now),
            None => self.named_group(&log.stream, name, now),
        }
    }

    /// The group `name` that reads `log`, if it is in memory.
    pub(super) fn group_at(&self, log: &LogId, name: &str) -> Option<&WorkGroup> {
        self.groups_of(log)?.0.get(name)
    }

    /// [`Engine::group_at`] for a change.
    pub(super) fn group_at_mut(&mut self, log: &LogId, name: &str) -> Option<&mut WorkGroup> {
        self.groups_of_mut(log)?.0.get_mut(name)
    }
}
