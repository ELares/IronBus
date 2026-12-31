// SPDX-License-Identifier: MIT OR Apache-2.0
//! The dead letters: copies of messages that a group could not deal with, has rejected, or did not get in time. This is
//! the same for every kind of stream.

use super::{Engine, EngineError, LogId, RecoveryArtifact};
use ironbus_core::clock::Clock;
use ironbus_storage::dlq::{DeadLetterExchange, DeadLetterReason, DlqSink, DLQ_SUBDIR};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{AtRestCrypto, LogConfig};
use ironbus_storage::loss::LossReport;
use ironbus_storage::segment::{OwnedRecord, StorageError};
use ironbus_storage::streamset::StreamId;
use std::collections::BTreeMap;

/// The dead letters of all logs. Each log has its own, in its directory.
pub(super) struct DeadLetters<F: Filesystem, C: Clock> {
    /// The subdirectories that get a copy of each dead letter: those of the dead-letter exchange (#551), or `dlq/`.
    targets: Vec<String>,
    /// Whether there is an exchange. Then the copies say why they are there, and there are also some of messages that a
    /// consumer has rejected.
    has_exchange: bool,
    config: LogConfig,
    /// They are encrypted as the messages are (#780).
    at_rest: AtRestCrypto,
    /// The open ones, by log and target. They know which messages they have.
    sinks: BTreeMap<LogId, BTreeMap<String, DlqSink<F, C>>>,
}

impl<F: Filesystem, C: Clock + Clone> DeadLetters<F, C> {
    pub(super) fn new(
        exchange: Option<&DeadLetterExchange>,
        config: LogConfig,
        at_rest: AtRestCrypto,
    ) -> DeadLetters<F, C> {
        DeadLetters {
            targets: exchange.map_or_else(
                || vec![DLQ_SUBDIR.to_string()],
                |exchange| exchange.targets().to_vec(),
            ),
            has_exchange: exchange.is_some(),
            config,
            at_rest,
            sinks: BTreeMap::new(),
        }
    }

    pub(super) fn has_exchange(&self) -> bool {
        self.has_exchange
    }

    /// Opens the dead letters that there are in `dir`, the directory of `log`. It creates none.
    ///
    /// # Errors
    /// A storage error from opening or reading them.
    pub(super) fn open_existing(
        &mut self,
        log: &LogId,
        dir: &F,
        clock: &C,
    ) -> Result<(), EngineError> {
        let mut sinks = BTreeMap::new();
        for target in &self.targets {
            if dir.subdir_exists(target).unwrap_or(false) {
                let sink = self.open(dir, target, clock.clone())?;
                sinks.insert(target.clone(), sink);
            }
        }
        if !sinks.is_empty() {
            self.sinks.insert(log.clone(), sinks);
        }
        Ok(())
    }

    /// Opens those of a log with the directory `dir` in the subdirectory `target`, or creates them.
    fn open(&self, dir: &F, target: &str, clock: C) -> Result<DlqSink<F, C>, StorageError> {
        let opened = DlqSink::open_at(dir, target, clock, self.config, self.at_rest.clone());
        opened.map_err(|error| {
            if !(error.is_damage() && dir.must_be_whole()) {
                return error;
            }
            let place = dir.location();
            let text = format!("the dead letters in {place}/{target} are damaged: {error}");
            StorageError::not_whole(dir, text)
        })
    }

    /// Closes the dead letters of `stream`. They are opened again when the next one comes. Those that have stopped stay as they
    /// are: only the next start finds out which of them are on the disk.
    pub(super) fn close(&mut self, stream: &StreamId) {
        self.sinks.retain(|log, sinks| {
            sinks.retain(|_, sink| log.stream != *stream || !sink.log().is_writable());
            !sinks.is_empty()
        });
    }

    /// Forgets which messages before `committed` are among the dead letters of `group` (#800). It cannot get them again,
    /// so only those that it is working on have to be remembered.
    pub(super) fn prune(&mut self, log: &LogId, group: &str, committed: u64) {
        for sink in self.open_ones(log) {
            sink.prune_below(group, committed);
        }
    }

    /// Forgets which messages are among the dead letters of `group`, because the group is gone (#905).
    pub(super) fn forget_group(&mut self, log: &LogId, group: &str) {
        for sink in self.open_ones(log) {
            sink.forget_group(group);
        }
    }

    /// Looks whether the files that new dead letters go to are still there ([`DlqSink::look_after_file`]).
    pub(super) fn look_after_files(&mut self) {
        let sinks = self.sinks.values_mut().flat_map(BTreeMap::values_mut);
        sinks.for_each(DlqSink::look_after_file);
    }

    fn open_ones(&mut self, log: &LogId) -> impl Iterator<Item = &mut DlqSink<F, C>> + '_ {
        let sinks = self.sinks.get_mut(log).into_iter();
        sinks.flat_map(BTreeMap::values_mut)
    }

    /// How many dead letters there are in those that are open. Each copy counts.
    pub(super) fn count(&self) -> u64 {
        let sinks = self.sinks.values().flat_map(BTreeMap::values);
        sinks.map(DlqSink::records).fold(0, u64::saturating_add)
    }

    /// What was lost in those that are open.
    pub(super) fn loss_reports(&self) -> impl Iterator<Item = &LossReport> + '_ {
        let sinks = self.sinks.values().flat_map(BTreeMap::values);
        sinks.map(|sink| sink.log().loss_report())
    }

    /// The dead letters of `log` in the subdirectory `target`, if they are open.
    #[cfg(test)]
    pub(super) fn get(&self, log: &LogId, target: &str) -> Option<&DlqSink<F, C>> {
        self.sinks.get(log)?.get(target)
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Copies `message` from `log` to the dead letters, because `group` does not get it any more. All copies are on the
    /// disk when this returns, and only then may the group move past the message.
    ///
    /// If the broker ends before that, or a copy cannot be written, the message comes here again, because the group gets
    /// it again. What has been copied already is not copied twice (#63, #800). Such a failure is logged and counted here.
    ///
    /// If the broker stores everything in memory, there are no copies. Nobody could read them, since that needs a data
    /// directory without a broker, and they would take the place of messages.
    ///
    /// # Errors
    /// A storage error from writing a copy. It does not end the connection of a consumer: only this message cannot leave its
    /// group now.
    pub(super) fn keep_dead_letter(
        &mut self,
        log: &LogId,
        group: &str,
        attempt: u32,
        message: &OwnedRecord,
        reason: DeadLetterReason,
    ) -> Result<(), EngineError> {
        let kept = self.copy_dead_letter(log, group, attempt, message, reason);
        if let Err(error) = &kept {
            self.housekeeping_failures.dead_letters += 1;
            let now = self.log.now_monotonic();
            if let Some(held_back) = self.log_throttles.dead_letters.admit(now) {
                tracing::warn!(
                    stream = log.stream.name(),
                    group,
                    offset = message.offset.get(),
                    %error,
                    held_back,
                    "cannot store a dead letter; its group goes on, and gets back to this message later"
                );
            }
        }
        kept
    }

    fn copy_dead_letter(
        &mut self,
        log: &LogId,
        group: &str,
        attempt: u32,
        message: &OwnedRecord,
        reason: DeadLetterReason,
    ) -> Result<(), EngineError> {
        if self.is_in_memory() {
            return Ok(());
        }
        let has_exchange = self.dead_letters.has_exchange;
        for target in self.dead_letters.targets.clone() {
            let sink = self.dead_letters_in(log, &target)?;
            if sink.already_dead_lettered(group, message) {
                continue;
            }
            let bytes_before = sink.log().durable_record_bytes();
            let copied = if has_exchange {
                sink.append_dead_letter(group, message, attempt, reason)
            } else {
                sink.append_poison(group, message, attempt)
            };
            copied.map_err(|error| match sink.log().freeze_reason() {
                Some(reason) => EngineError::LogStopped {
                    what: "dead letters",
                    reason: reason.to_string(),
                },
                None => error.into(),
            })?;
            let bytes = sink.log().durable_record_bytes();
            self.count_side_bytes(&log.stream, bytes.saturating_sub(bytes_before));
        }
        Ok(())
    }

    /// The dead letters of `log` in the subdirectory `target`. If they are not open, they are opened or created.
    fn dead_letters_in(
        &mut self,
        log: &LogId,
        target: &str,
    ) -> Result<&mut DlqSink<F, C>, EngineError> {
        let sinks = self.dead_letters.sinks.get(log);
        let new = if sinks.is_some_and(|sinks| sinks.contains_key(target)) {
            None
        } else {
            let clock = self.log.clock_clone();
            self.in_dir_of(log, |dir| Ok(self.dead_letters.open(dir, target, clock)?))?
        };
        if let Some(sink) = &new {
            self.count_loss(RecoveryArtifact::Dlq, sink.log().loss_report());
        }
        let sinks = self.dead_letters.sinks.entry(log.clone()).or_default();
        if let Some(sink) = new {
            sinks.insert(target.to_string(), sink);
        }
        sinks.get_mut(target).ok_or(EngineError::UnknownStream {
            name: log.stream.name().to_string(),
        })
    }
}
