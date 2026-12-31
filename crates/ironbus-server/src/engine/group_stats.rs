// SPDX-License-Identifier: MIT OR Apache-2.0
//! How far the consumer groups are (#16), for the metrics and for `/admin`.

use super::logs::LogId;
use super::members::Reader;
use super::Engine;
use crate::registry::OTHER_STREAM_LABEL;
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use std::collections::BTreeMap;

/// Only so many groups are listed on their own. Each stream can have as many as `--max-groups` allows.
pub const MAX_LISTED_GROUPS: usize = 1024;

/// How far a consumer group is. If its stream has partitions or priority levels, these are sums for all of them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupConsumerStat {
    /// The stream that it reads. The default one is `""`.
    pub stream: String,
    /// Its name. `""` is the group without one.
    pub group: String,
    /// It has confirmed all messages before this offset.
    pub committed: u64,
    /// How many offsets come after that.
    pub lag: u64,
    /// How many messages its consumers have got and not confirmed yet.
    pub in_flight: u64,
    /// How many messages its consumers have confirmed since the broker has it in memory.
    pub consumed: u64,
}

impl GroupConsumerStat {
    /// Whether this is the group without a name of the default stream.
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.stream.is_empty() && self.group.is_empty()
    }

    fn of(stream: &str, group: &str) -> GroupConsumerStat {
        GroupConsumerStat {
            stream: stream.to_owned(),
            group: group.to_owned(),
            ..GroupConsumerStat::default()
        }
    }

    /// Adds what it has read of one of the logs of its stream, which ends at `end`.
    fn add(&mut self, reader: &Reader<'_>, end: u64) {
        let committed = reader.committed();
        self.committed = self.committed.saturating_add(committed);
        self.lag = self.lag.saturating_add(end.saturating_sub(committed));
        if let Reader::InMemory(group) = reader {
            self.in_flight += group.backlog.leases().in_flight() as u64;
            self.consumed = self.consumed.saturating_add(group.consumed);
        }
    }

    /// Lets this entry stand for another group, too.
    fn include(&mut self, other: &GroupConsumerStat) {
        self.lag = self.lag.max(other.lag);
        self.in_flight += other.in_flight;
        self.consumed = self.consumed.saturating_add(other.consumed);
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// The groups of all open streams for which the broker keeps messages ([`Engine::readers_of`]), sorted by the names of their streams
    /// and then by their own ones. The default stream is the first one.
    ///
    /// If there are more than [`MAX_LISTED_GROUPS`], the last entry is for the rest. Its stream and its group have the name
    /// [`OTHER_STREAM_LABEL`]. It has the largest lag of them, and the sums of what they have in flight and have confirmed.
    #[must_use]
    pub fn group_consumer_stats(&self) -> Vec<GroupConsumerStat> {
        let mut logs = self.logs_with_groups();
        logs.sort_unstable();
        let (mut stats, mut rest) = (Vec::new(), None);
        for logs in logs.chunk_by(|a, b| a.stream == b.stream) {
            for stat in self.stats_of_stream(logs).into_values() {
                if stats.len() < MAX_LISTED_GROUPS {
                    stats.push(stat);
                    continue;
                }
                rest.get_or_insert_with(|| {
                    GroupConsumerStat::of(OTHER_STREAM_LABEL, OTHER_STREAM_LABEL)
                })
                .include(&stat);
            }
        }
        stats.extend(rest);
        stats
    }

    /// The groups of one stream by their names. `logs` are all logs of this stream.
    fn stats_of_stream(&self, logs: &[LogId]) -> BTreeMap<&str, GroupConsumerStat> {
        let mut stats = BTreeMap::new();
        for log in logs {
            // It is not known where the log of a closed stream ends.
            let Some(source) = self.source_of(log) else {
                continue;
            };
            let end = source.end().get();
            for (group, reader) in self.readers_of(log) {
                let stat = stats
                    .entry(group)
                    .or_insert_with(|| GroupConsumerStat::of(log.stream.name(), group));
                stat.add(&reader, end);
            }
        }
        stats
    }
}
