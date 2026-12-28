// SPDX-License-Identifier: MIT OR Apache-2.0
//! Groups that nobody uses any more (`--group-expiry-ms`).
//!
//! Retention keeps the messages that a group has not confirmed (#424), because its consumers may come back for them. If they
//! never do, nothing is deleted any more, and the group keeps one of the places that `--max-groups` allows. An application
//! that makes a new group each time it starts leaves one behind every time.
//!
//! So groups can expire: if nobody uses one for a certain time, it goes, also from the disk. Whoever reads it after that gets a
//! new group, which starts with the first message that is still there. By default, no group ever expires, because the broker
//! cannot know that nobody comes back.
//!
//! The disk does not say when a group was used last. So its time begins anew when the broker starts, and when a stream is
//! opened again that was closed because too many were open (#565).

use super::logs::LogId;
use super::{Engine, WorkGroup, DEFAULT_GROUP};
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use std::collections::BTreeMap;

/// When groups expire.
#[derive(Debug, Default)]
pub(super) struct Expiry {
    /// How long a group stays that nobody uses, in nanoseconds. 0 means for good.
    after: u64,
    /// The groups of the default stream that are only on the disk (#277), and when each of them was used last.
    on_disk: BTreeMap<String, u64>,
}

impl WorkGroup {
    /// When the group was used last, on the monotonic clock. `None` if it is in use now, because it has consumers or is
    /// paused. The operator has asked for the broadcast groups by name, so they always are.
    fn unused_since(&mut self, now: u64) -> Option<u64> {
        let is_in_use = self.pause_active(now) || self.broadcast || !self.subscribers.is_empty();
        (!is_in_use).then_some(self.last_activity)
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Says for how many milliseconds a group stays that nobody uses. 0 means for good, as without this.
    ///
    /// The broker does not know the consumers of partitions and priority levels, nor those that read the group without a
    /// name and have not subscribed to it. They only use their group when they ask for messages or settle one. So this
    /// should not be shorter than a consumer can hold a message.
    pub fn set_group_expiry(&mut self, millis: u64) {
        self.expiry.after = millis.saturating_mul(1_000_000);
    }

    /// How long a group stays that nobody uses, in nanoseconds. 0 means for good.
    pub(super) fn group_expiry_nanos(&self) -> u64 {
        self.expiry.after
    }

    /// The group `name` of the default stream is only on the disk from now on. It was used last at `used_at`.
    pub(super) fn note_only_on_disk(&mut self, name: &str, used_at: u64) {
        if self.expiry.after != 0 {
            self.expiry.on_disk.insert(name.to_string(), used_at);
        }
    }

    /// Removes one of the groups that read `log`, if nobody has used it for too long. Returns whether there was one. Then
    /// there can be more.
    ///
    /// If one cannot be removed from the disk, it stays as it is, and the broker tries again in the next round.
    pub(super) fn expire_a_group(&mut self, log: &LogId) -> bool {
        if self.expiry.after == 0 {
            return false;
        }
        let Some(name) = self.find_expired(log) else {
            return false;
        };
        let in_memory = self.group_at(log, &name);
        let confirmed = match in_memory {
            Some(group) => Some(group.backlog.committed().get()),
            None => self.group_last_checkpointed.get(&name).copied(),
        };
        let end = self.source_of(log).map(|source| source.end().get());
        if let Err(error) = self.remove_group(log, &name) {
            self.housekeeping_failures.idle_groups += 1;
            self.log_housekeeping_failure(log.stream.name(), "idle_groups", &error);
            return false;
        }
        tracing::info!(
            stream = log.stream.name(),
            partition = log.part,
            group = name.as_str(),
            confirmed,
            end,
            "removed a consumer group that nobody has used for the time in --group-expiry-ms"
        );
        true
    }

    /// The name of a group that reads `log`, or has read it, and that nobody has used for too long.
    fn find_expired(&mut self, log: &LogId) -> Option<String> {
        let (now, after) = (self.log.now_monotonic(), self.expiry.after);
        let is_over = |used_at: u64| now.saturating_sub(used_at) >= after;
        let is_root = log.stream.is_default();
        let (groups, _) = self.groups_of_mut(log)?;
        for (name, group) in groups.iter_mut() {
            // The group without a name is always there. If nobody has read it yet, there is nothing to remove.
            let is_new = is_root && name == DEFAULT_GROUP && !group.touched;
            if !is_new && group.unused_since(now).is_some_and(is_over) {
                return Some(name.clone());
            }
        }
        if !is_root {
            return None;
        }
        // Those that are in memory again, or that somebody has given up, do not count here any more.
        let (groups, saved) = (&self.groups, &self.group_last_checkpointed);
        let on_disk = &mut self.expiry.on_disk;
        on_disk.retain(|name, _| saved.contains_key(name) && !groups.contains_key(name));
        let expired = on_disk.iter().find(|(_, used_at)| is_over(**used_at));
        expired.map(|(name, _)| name.clone())
    }
}
