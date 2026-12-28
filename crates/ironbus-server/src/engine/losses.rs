// SPDX-License-Identifier: MIT OR Apache-2.0
//! What was lost when the logs were opened. After a crash, a log can end in an unfinished write, which is cut off, and any
//! log can have damaged messages. A log reports what is new each time it is opened. Here, this goes into the counters and
//! the metrics, for all logs of the broker together.

use super::{Counters, Engine, RecoveryArtifact, RecoveryOutcome};
use ironbus_core::clock::Clock;
use ironbus_core::types::Offset;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::loss::{LossAggregate, LossEvent, LossReport};

/// What a log has reported that was opened, and what is in that log.
pub(super) type Loss<'a> = (RecoveryArtifact, &'a LossReport);

impl Counters {
    /// Counts a start of the broker with the `losses` in the logs that it has opened. `loss_end` is where the log of the
    /// default stream goes on after its last loss. Returns whether there were any.
    ///
    /// `undecodable` is how many messages of the shared log belong to no stream. They stay on the disk, so every start finds
    /// them again, and they are not added to anything.
    pub(super) fn count_start(
        &mut self,
        losses: &[Loss<'_>],
        loss_end: Option<Offset>,
        undecodable: u64,
    ) -> bool {
        let events = || losses.iter().flat_map(|(_, report)| &report.events);
        let outcome = if undecodable > 0 {
            // These are not in the quarantine, unlike everything else.
            RecoveryOutcome::DataLoss
        } else if events().any(LossEvent::is_data_loss) {
            RecoveryOutcome::Quarantined
        } else if events().next().is_some() {
            RecoveryOutcome::TornTailTruncated
        } else {
            RecoveryOutcome::Clean
        };
        let runs = &mut self.recovery.runs_by_outcome[outcome.index()];
        *runs = runs.saturating_add(1);

        let lost = |c: &Counters| (c.records_skipped, c.bytes_skipped, c.last_skip_offset);
        let before = lost(self);
        for (artifact, report) in losses {
            self.count_loss(*artifact, report);
        }
        self.last_skip_offset = self.last_skip_offset.max(loss_end.map_or(0, Offset::get));
        if lost(self) != before {
            self.counter_checkpoint_repairs = self.counter_checkpoint_repairs.saturating_add(1);
        }
        events().next().is_some()
    }

    /// Adds what was lost in one log.
    fn count_loss(&mut self, artifact: RecoveryArtifact, report: &LossReport) {
        let (records, bytes) = (
            report.total_records_lost_estimate(),
            report.total_bytes_skipped(),
        );
        self.records_skipped = self.records_skipped.saturating_add(records);
        self.bytes_skipped = self.bytes_skipped.saturating_add(bytes);
        for event in &report.events {
            let repairs = if event.reason_code.is_data_loss() {
                &mut self.recovery.corruption_repairs_by_artifact[artifact.index()]
            } else {
                &mut self.recovery.torn_tail_repairs
            };
            *repairs = repairs.saturating_add(1);
        }
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// What was lost in all logs since the broker was started. Unlike the counters, this does not have what earlier starts
    /// have found.
    #[must_use]
    pub fn recovery_loss(&self) -> &LossAggregate {
        &self.recovery_loss
    }

    /// Counts what was lost in a log that was opened again while the broker runs.
    pub(super) fn count_loss(&mut self, artifact: RecoveryArtifact, report: &LossReport) {
        if report.is_empty() {
            return;
        }
        self.recovery_loss.add(report);
        self.counters.count_loss(artifact, report);
        self.save_losses();
    }

    /// Saves the counters at once after something was lost. The log does not report it again, so otherwise a crash before
    /// the next save would leave no trace of it. If this fails, the next save has it, as for all other counters.
    pub(super) fn save_losses(&mut self) {
        let _ = self.checkpoint_counters();
    }
}
