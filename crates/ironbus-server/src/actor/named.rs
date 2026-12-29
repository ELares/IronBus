// SPDX-License-Identifier: MIT OR Apache-2.0
//! The messages for named streams on their way through the actor (#1193).
//!
//! The actor appends all messages that are there, whichever streams they are for. At the end of the pass, it syncs each log
//! that has got some once, and answers all of their producers.

use super::{
    failed, is_too_much, process_publish, Command, OwnedAppend, OwnedDestination, ProduceBatch,
    ProduceOutcome,
};
use crate::engine::{Appended, Engine};
use crate::flusher::SLOW_SYNC_NANOS;
use crate::queue_room::QueueRoom;
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use std::sync::mpsc::{Receiver, SyncSender};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// The longest time to wait for more messages before a commit ([`wait_for_more`]).
const LONGEST_WAIT_NANOS: u64 = 1_000_000;

/// The messages that have been appended in this pass. Their producers wait until they are durable.
#[derive(Default)]
pub(super) struct NamedPublishes {
    waiting: Vec<(Appended, SyncSender<ProduceOutcome>)>,
    /// How many messages will probably be there soon, because most producers wait for an answer and then send the next message:
    /// one from each producer that the last commit has answered, and those that came during it.
    expected: usize,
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
                    // It has waited for the end of the last commit. So its producer is none of those that got an answer then.
                    self.expected += 1;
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
        self.expected = self.waiting.len();
        for (appended, reply) in self.waiting.drain(..) {
            let outcome = engine.final_outcome(&appended);
            let _ = reply.send(outcome.map_or_else(failed, ProduceOutcome::from));
        }
    }

    /// How long it is worth to wait for more messages, so that they share the syncs of those that are there. This is at most a
    /// tenth of the time that these take. If they are quick, the wait would cost more than it saves.
    fn patience(&self) -> Option<Duration> {
        let nanos = LONGEST_WAIT_NANOS.min(self.sync_nanos / 10);
        let is_worth_it =
            !self.is_empty() && self.expects_more() && self.sync_nanos >= SLOW_SYNC_NANOS;
        is_worth_it.then(|| Duration::from_nanos(nanos))
    }

    fn expects_more(&self) -> bool {
        self.waiting.len() < self.expected
    }
}

/// Before the commit for `named`, waits a moment for the messages that will probably come. Without this, two producers would take
/// turns: while one waits for its sync, the next message of the other one comes too late for it, and so each would only get
/// every second sync.
///
/// It ends early if there is another command, and returns it. That is the first one of the next pass then.
pub(super) fn wait_for_more<F: Filesystem, C: Clock + Clone>(
    engine: &mut Engine<F, C>,
    batch: &mut impl ProduceBatch<F, C>,
    named: &mut NamedPublishes,
    rx: &Receiver<Command<F, C>>,
    queue_room: &QueueRoom,
) -> Option<Command<F, C>> {
    let end = Instant::now() + named.patience()?;
    take_until(end, engine, batch, named, rx, queue_room)
}

fn take_until<F: Filesystem, C: Clock + Clone>(
    end: Instant,
    engine: &mut Engine<F, C>,
    batch: &mut impl ProduceBatch<F, C>,
    named: &mut NamedPublishes,
    rx: &Receiver<Command<F, C>>,
    queue_room: &QueueRoom,
) -> Option<Command<F, C>> {
    while named.expects_more() {
        let left = end.checked_duration_since(Instant::now())?;
        match rx.recv_timeout(left).ok()? {
            Command::Publish(publish, bytes) => {
                process_publish(engine, batch, named, publish);
                queue_room.give_back(bytes);
            }
            Command::Wake => {}
            other => return Some(other),
        }
    }
    None
}
