// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the broker does on its own, without a request.
//!
//! Some things are due at a certain time: messages get too old, nobody uses a group any more, somebody has to end a
//! transaction, and with the level `interval`, messages must be synced soon after they were confirmed. Others go wrong without anybody
//! noticing: somebody removes a file that the broker writes to, or the disk loses something in one that nobody reads. The broker looks
//! after all this whenever it has answered requests ([`Engine::do_what_is_due`]). If there are none, it waits for the next one only until
//! something is due ([`Engine::rest_time`]).

use super::logs::LogId;
use super::{DiskFullPolicy, Engine};
use ironbus_core::clock::Clock;
use ironbus_core::partition::PartitionIndex;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Log, RetentionBounds};
use ironbus_storage::streamset::StreamId;
use ironbus_storage::txn::TxnStore;
use std::collections::BTreeSet;
use std::time::Duration;

/// The broker goes through all logs at least so often, to look for messages and groups to delete.
const ROUND_MILLIS: u64 = 10_000;

/// If messages are not kept for long, it does that more often, but not more often than this.
const SHORTEST_ROUND_MILLIS: u64 = 1_000;

/// A request does not have to wait much longer than this because of such a round.
const AT_ONCE_NANOS: u64 = 5_000_000;

/// While a compaction goes on in the background, the broker looks after it so often. Each of its steps begins with such a look.
const COMPACTION_LOOK_NANOS: u64 = 20_000_000;

/// The broker always rests for so long, so it never takes a whole processor when there are no requests.
const SHORTEST_REST: Duration = Duration::from_millis(1);

/// A round through all logs.
#[derive(Debug, Default)]
pub(super) struct Round {
    /// The logs with new messages whose files the broker still has to look after in this round.
    unseen: Vec<LogId>,
    /// The logs in which it still has to look for something to delete.
    left: Vec<LogId>,
    /// When the next one begins, on the monotonic clock.
    next_at: u64,
}

impl Round {
    fn is_over(&self) -> bool {
        self.unseen.is_empty() && self.left.is_empty()
    }
}

/// The log that is being compacted in the background. There is only one at a time.
#[derive(Debug, Default)]
pub(super) struct Compacting {
    log: Option<LogId>,
    /// When the broker looks after it again, on the monotonic clock.
    look_at: u64,
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Does what is due without a request. The broker calls this after each round of requests, never in the middle of one,
    /// and also after [`Engine::rest_time`] if there are none.
    pub(crate) fn do_what_is_due(&mut self) {
        self.look_after_transactions();
        if self.owes_sync() && self.interval_flush_is_due() {
            // If this fails, the log is frozen, and has said so.
            let _ = self.commit_batch();
        }
        let now = self.log.now_monotonic();
        if self.round.is_over() && now >= self.round.next_at {
            self.round = Round {
                unseen: self.logs_with_unseen_messages(),
                left: self.logs_to_clean(),
                next_at: now.saturating_add(self.round_nanos()),
            };
            self.look_after_written();
            self.sweep_idle_groups(now);
            self.sweep_l2_confirm_timeouts();
        }
        if now >= self.compacting.look_at {
            // It can have been closed. Then this was the last look.
            if let Some(log) = self.compacting.log.take() {
                self.clean_log(&log);
                self.compacting.look_at = now.saturating_add(if self.is_write_budget_used_up() {
                    self.round_nanos()
                } else {
                    COMPACTION_LOOK_NANOS
                });
            }
        }
        self.rewrite_small_files(now);
        while !self.round.is_over() {
            if let Some(log) = self.round.unseen.pop() {
                self.look_after_file(&log);
            } else if let Some(log) = self.round.left.pop() {
                if self.expire_a_group(&log) {
                    // There can be more.
                    self.round.left.push(log);
                } else {
                    self.clean_log(&log);
                }
            }
            if self.log.now_monotonic().saturating_sub(now) >= AT_ONCE_NANOS {
                break;
            }
        }
    }

    /// How long the broker can wait for a request before something is due.
    pub(crate) fn rest_time(&self) -> Duration {
        let mut due_at = self.round.next_at;
        if !self.round.is_over() {
            due_at = 0;
        }
        if self.compacting.log.is_some() {
            due_at = due_at.min(self.compacting.look_at);
        }
        if let Some(at) = self.txn.as_ref().and_then(TxnStore::due_at) {
            due_at = due_at.min(at);
        }
        if self.owes_sync() && self.flush_interval_nanos != 0 {
            let at = self.last_sync_monotonic_nanos;
            due_at = due_at.min(at.saturating_add(self.flush_interval_nanos));
        }
        let nanos = due_at.saturating_sub(self.log.now_monotonic());
        Duration::from_nanos(nanos).max(SHORTEST_REST)
    }

    /// Whether there are confirmed messages that the level `interval` has to sync soon.
    fn owes_sync(&self) -> bool {
        let is_interval = matches!(self.durability_level, super::DurabilityLevel::Interval);
        is_interval && self.log.has_unsynced_records() && self.log.is_writable()
    }

    fn round_nanos(&self) -> u64 {
        let millis = match self.retention.max_age_ms {
            0 => ROUND_MILLIS,
            max_age => (max_age / 8).clamp(SHORTEST_ROUND_MILLIS, ROUND_MILLIS),
        };
        millis * 1_000_000
    }

    /// The logs that have got messages since the broker last looked after their files. That of the default stream is always there. It
    /// stands for those that belong to no stream, too.
    fn logs_with_unseen_messages(&self) -> Vec<LogId> {
        let named = self.streams.stream_ids().into_iter().filter(|id| {
            let log = self.streams.get(id);
            log.is_some_and(Log::has_unseen_messages)
        });
        let parts = self.partitioned.iter().flat_map(|(id, stream)| {
            let logs = (0..).zip(stream.logs());
            let unseen = logs.filter(|(_, log)| log.has_unseen_messages());
            unseen.map(|(part, _)| LogId {
                stream: id.clone(),
                part: Some(part),
            })
        });
        let root = std::iter::once(LogId::root());
        root.chain(named.map(LogId::of)).chain(parts).collect()
    }

    /// Looks whether the file that `log` writes to is still there ([`Log::look_after_file`]). It can have been closed in the meantime.
    fn look_after_file(&mut self, log: &LogId) {
        if let Some(log) = self.log_mut(log) {
            log.look_after_file();
        }
        if log.stream.is_default() {
            if let Some(shared) = &mut self.shared_wal {
                shared.look_after_file();
            }
            if let Some(transactions) = &mut self.txn {
                transactions.look_after_file();
            }
            self.dead_letters.look_after_files();
        } else {
            // If the log has stopped now, this counts the stream.
            let _ = self.check_not_stopped(&log.stream);
        }
    }

    /// The logs that can have something to delete or to compact. That of the default stream stands for the shared one, too.
    fn logs_to_clean(&self) -> Vec<LogId> {
        let mut logs = BTreeSet::from([LogId::root()]);
        if self.group_expiry_nanos() != 0 {
            logs.extend(self.logs_with_groups());
        }
        if self.retention != RetentionBounds::default() || self.compaction.enabled {
            logs.extend(self.streams.stream_ids().into_iter().map(LogId::of));
            for (id, stream) in &self.partitioned {
                logs.extend((0..stream.count().get()).map(|part| LogId {
                    stream: id.clone(),
                    part: Some(part),
                }));
            }
        }
        logs.into_iter().collect()
    }

    /// Remembers whether a log is being compacted in the background: that of `stream`, or of one of its parts.
    pub(super) fn track_compaction(
        &mut self,
        stream: &StreamId,
        part: Option<u32>,
        is_going_on: bool,
    ) {
        let known = self.compacting.log.as_ref();
        let is_known = known.is_some_and(|log| log.stream == *stream && log.part == part);
        if is_going_on != is_known {
            self.compacting.log = is_going_on.then(|| LogId {
                stream: stream.clone(),
                part,
            });
        }
    }

    /// How the logs are compacted at the moment.
    pub(super) fn current_compaction(&self) -> CompactionConfig {
        CompactionConfig {
            // Otherwise, the oldest messages make room for new ones.
            when_full: self.disk_full_policy == DiskFullPolicy::DropNew,
            is_paused: self.is_write_budget_used_up(),
            ..self.compaction
        }
    }

    /// Does for one log what otherwise happens when a message is published to it. It can have been closed in the meantime.
    pub(super) fn clean_log(&mut self, log: &LogId) {
        let id = &log.stream;
        match log.part {
            Some(part) => self.reap_partition_for_retention(id, PartitionIndex::new(part)),
            None if id.is_default() => {
                self.shared_reap_for_retention();
                self.reap_for_retention()
            }
            None => self.reap_named_for_retention(id),
        };
    }
}
