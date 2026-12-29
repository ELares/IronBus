// SPDX-License-Identifier: MIT OR Apache-2.0
//! The messages for named streams on their way through the actor (#1193).
//!
//! The actor appends all messages that are there, whichever streams they are for. At the end of the pass, it syncs each log
//! that has got some once, and answers all of their producers.

use super::returning::Returning;
use super::{
    failed, is_too_much, take_message, Command, OwnedAppend, OwnedDestination, ProduceBatch,
    ProduceOutcome,
};
use crate::engine::{Appended, Engine};
use crate::queue_room::QueueRoom;
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use std::sync::mpsc::{Receiver, SyncSender};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// The messages that have been appended in this pass. Their producers wait until they are durable.
#[derive(Default)]
pub(super) struct NamedPublishes {
    waiting: Vec<(Appended, SyncSender<ProduceOutcome>)>,
    /// The producers that will probably be back soon.
    returning: Returning,
    /// When the last commit had synced everything, on the engine's monotonic clock.
    answered_at: u64,
    /// How long all syncs of the last commit took together.
    sync_nanos: u64,
}

impl NamedPublishes {
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Appends a message. If that does not work, its producer hears it at once.
    pub(super) fn add<F: Filesystem, C: Clock + Clone>(
        &mut self,
        engine: &mut Engine<F, C>,
        to: &OwnedDestination,
        append: &OwnedAppend,
        reply: SyncSender<ProduceOutcome>,
    ) {
        if is_too_much(engine, append) {
            let _ = reply.send(ProduceOutcome::FireAndForgetDropped);
            return;
        }
        let (message, dedup) = (append.message(), append.dedup_request());
        match engine.append_to_named(&to.destination(), &message, dedup.as_ref()) {
            Ok(appended) => {
                if appended.is_new() {
                    // The per-ack-level PRODUCE throughput (#571) is the count of all messages that are stored.
                    engine.record_produce_ack_level(append.ack_level);
                }
                if append.enqueue_monotonic_nanos < self.answered_at {
                    // It has waited for the end of the last commit.
                    self.returning.add_waiting();
                }
                self.waiting.push((appended, reply));
            }
            Err(error) => {
                let _ = reply.send(failed(error));
            }
        }
    }

    /// Makes all of the messages durable, with one sync for each log, and answers their producers.
    pub(super) fn commit<F: Filesystem, C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) {
        if self.is_empty() {
            return;
        }
        let sync_nanos = engine.commit_named();
        if sync_nanos > 0 {
            // Otherwise, a transaction has synced these messages with its own.
            self.sync_nanos = sync_nanos;
        }
        self.answered_at = engine.now_monotonic();
        let (end, answered) = (Instant::now(), self.waiting.len());
        for (appended, reply) in self.waiting.drain(..) {
            let outcome = engine.final_outcome(&appended);
            let _ = reply.send(outcome.map_or_else(failed, ProduceOutcome::from));
        }
        if self.returning.next_waits(self.sync_nanos) {
            self.returning.wait_for(answered, end, self.sync_nanos, 0);
        }
    }

    fn time_left(&mut self) -> Option<Duration> {
        if self.is_empty() {
            return None;
        }
        self.returning.time_left(Instant::now(), self.waiting.len())
    }
}

/// Before the commit for `named`, waits a moment for the producers that will probably be back soon ([`Returning`]).
///
/// It ends early if there is another command, and returns it. That is the first one of the next pass then.
pub(super) fn wait_for_more<F: Filesystem, C: Clock + Clone>(
    engine: &mut Engine<F, C>,
    batch: &mut impl ProduceBatch<F, C>,
    named: &mut NamedPublishes,
    rx: &Receiver<Command<F, C>>,
    queue_room: &QueueRoom,
) -> Option<Command<F, C>> {
    while let Some(left) = named.time_left() {
        let other = take_message(left, rx, engine, batch, named, queue_room);
        if other.is_some() {
            return other;
        }
    }
    None
}
