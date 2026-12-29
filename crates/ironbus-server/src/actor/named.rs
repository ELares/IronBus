// SPDX-License-Identifier: MIT OR Apache-2.0
//! The messages for named streams on their way through the actor (#1193).
//!
//! The actor appends all messages that are there, whichever streams they are for. At the end of the pass, a commit starts for
//! them: each log that has got some is synced once, and then their producers get their answers.
//!
//! Where these answers wait for a sync anyway, another thread does the syncs ([`Syncer`]), so that the other requests do not
//! wait for the disk. There is one commit at a time. Messages that come in the meantime are for the next one.

use super::patience::Patience;
use super::{
    failed, is_too_much, take_message, Command, OwnedAppend, OwnedDestination, ProduceBatch,
    ProduceOutcome,
};
use crate::engine::{Appended, Engine, FilesToSync, NamedCommit};
use crate::flusher::{spawn_named_flusher, NamedFlushJob, Synced};
use crate::liveness::ActorWatchdog;
use crate::queue_room::QueueRoom;
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::io::RandomAccessFile;
use std::sync::mpsc::{channel, sync_channel, Receiver, SyncSender, TryRecvError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// The thread that syncs the logs of named streams.
pub(super) struct Syncer<File> {
    jobs: SyncSender<NamedFlushJob<File>>,
    results: Receiver<Synced>,
    thread: JoinHandle<()>,
}

impl<File: RandomAccessFile + 'static> Syncer<File> {
    /// Starts the thread. It calls `wake` after each job.
    pub(super) fn start(wake: impl Fn() + Send + 'static) -> Syncer<File> {
        // There is only one job at a time, so nobody waits to send one.
        let (jobs, to_do) = sync_channel(1);
        let (done, results) = channel();
        let thread = spawn_named_flusher(to_do, done, wake);
        Syncer {
            jobs,
            results,
            thread,
        }
    }
}

/// Messages whose producers wait until they are durable.
#[derive(Default)]
struct Messages {
    /// What was appended, and where its producer waits for the answer.
    all: Vec<(Appended, SyncSender<ProduceOutcome>)>,
    /// How many bytes they have together.
    bytes: u64,
}

/// The messages that are not durable yet.
pub(super) struct NamedPublishes<'a, F: Filesystem> {
    /// Those for the next commit.
    waiting: Messages,
    /// The commit that runs, and its messages.
    running: Option<(NamedCommit, Messages)>,
    /// Does the syncs, and who notices if one does not end. `None` if the actor does them itself.
    syncer: Option<(Syncer<F::File>, &'a ActorWatchdog)>,
    /// There are no more bytes than this in `waiting` and `running` together, or only one message. 0 if any number can be
    /// there.
    most_bytes: u64,
    /// What the next commit waits for.
    pub(super) patience: Patience,
    /// When the last commit had synced everything, on the engine's monotonic clock.
    answered_at: u64,
    /// How long all syncs of the last commit took together.
    sync_nanos: u64,
}

impl<F: Filesystem> Default for NamedPublishes<'_, F> {
    fn default() -> Self {
        NamedPublishes {
            waiting: Messages::default(),
            running: None,
            syncer: None,
            most_bytes: 0,
            patience: Patience::default(),
            answered_at: 0,
            sync_nanos: 0,
        }
    }
}

impl<'a, F: Filesystem> NamedPublishes<'a, F> {
    pub(super) fn with_thread(
        syncer: Syncer<F::File>,
        watchdog: &'a ActorWatchdog,
        most_bytes: u64,
    ) -> Self {
        NamedPublishes {
            syncer: Some((syncer, watchdog)),
            most_bytes,
            ..NamedPublishes::default()
        }
    }

    /// How many messages wait for the next commit.
    pub(super) fn count(&self) -> usize {
        self.waiting.all.len()
    }

    /// Whether a commit runs.
    pub(super) fn is_running(&self) -> bool {
        self.running.is_some()
    }

    /// Appends a message. If that does not work, its producer hears it at once.
    pub(super) fn add<C: Clock + Clone>(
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
        self.make_room(engine, append.body_len());
        let (message, dedup) = (append.message(), append.dedup_request());
        match engine.append_to_named(&to.destination(), &message, dedup.as_ref()) {
            Ok(appended) => {
                if appended.is_new() {
                    // The per-ack-level PRODUCE throughput (#571) is the count of all messages that are stored.
                    engine.record_produce_ack_level(append.ack_level);
                    self.waiting.bytes += append.body_len();
                }
                if append.enqueue_monotonic_nanos < self.answered_at {
                    // It has waited for the end of the last commit.
                    self.patience.add_waiting();
                }
                self.waiting.all.push((appended, reply));
            }
            Err(error) => {
                let _ = reply.send(failed(error));
            }
        }
    }

    /// Waits for syncs until there is room for a message with so many bytes. So no commit takes very long, even if the disk is
    /// slower than the producers.
    fn make_room<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>, bytes: u64) {
        while self.most_bytes > 0 {
            let running = self.running.as_ref();
            let running = running.map_or(0, |(_, messages)| messages.bytes);
            let there = self.waiting.bytes + running;
            if there == 0 || there.saturating_add(bytes) <= self.most_bytes {
                return;
            }
            self.start(engine);
            self.wait(engine);
        }
    }

    /// Starts the next commit, unless it waits for more messages. Returns how much longer in this case.
    pub(super) fn start_if_due<C: Clock + Clone>(
        &mut self,
        engine: &mut Engine<F, C>,
    ) -> Option<Duration> {
        let left = self.time_left();
        if left.is_none() {
            self.start(engine);
        }
        left
    }

    /// In the middle of a pass, only starts a commit that has waited long enough for more messages. Otherwise, there can be some
    /// in this pass.
    pub(super) fn start_if_overdue<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) {
        if self.patience.may_wait() {
            self.start_if_due(engine);
        }
    }

    /// At the end of a pass, there may be several messages that no running commit holds up. Then the next one waits for more of
    /// them.
    pub(super) fn wait_for_burst(&mut self) {
        if !self.is_running() && !self.waiting.all.is_empty() {
            let waiting = self.count();
            self.patience
                .wait_for_burst(Instant::now(), self.sync_nanos, waiting);
        }
    }

    fn time_left(&mut self) -> Option<Duration> {
        if self.waiting.all.is_empty() {
            return None;
        }
        self.patience.time_left(Instant::now(), self.count())
    }

    /// Starts the next commit if there are messages for it, and none runs.
    fn start<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) {
        if self.is_running() || self.waiting.all.is_empty() {
            return;
        }
        let files = self.begin(engine);
        let Some((thread, watchdog)) = self.syncer.as_ref().filter(|_| !files.is_empty()) else {
            let synced = engine.sync_here(&files);
            return self.complete(engine, synced);
        };
        watchdog.publish_named_sync(Some(engine.now_monotonic()));
        let job = (files, engine.named_sync_nanos());
        if thread.jobs.send(job).is_err() {
            // The thread has ended. So nobody has synced the files.
            self.complete(engine, Synced::default());
        }
    }

    fn begin<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) -> FilesToSync<F::File> {
        self.patience.has_started();
        let (commit, files) = engine.begin_named_commit();
        self.running = Some((commit, std::mem::take(&mut self.waiting)));
        files
    }

    /// Ends the commit that runs if its syncs are over.
    pub(super) fn poll<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) {
        let Some((thread, _)) = self.syncer.as_ref().filter(|_| self.is_running()) else {
            return;
        };
        match thread.results.try_recv() {
            Ok(synced) => self.complete(engine, synced),
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => self.complete(engine, Synced::default()),
        }
    }

    /// Ends the commit that runs, now that its syncs are over, and answers the producers of its messages.
    fn complete<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>, synced: Synced) {
        let Some((commit, mut messages)) = self.running.take() else {
            return;
        };
        if let Some((_, watchdog)) = &self.syncer {
            watchdog.publish_named_sync(None);
        }
        if synced.rounds > 0 {
            // Otherwise, a transaction has synced these messages with its own.
            self.sync_nanos = synced.nanos;
        }
        engine.complete_named_commit(commit, synced);
        self.answered_at = engine.now_monotonic();
        let (end, answered) = (Instant::now(), messages.all.len());
        let next_waits = self.patience.next_waits(self.sync_nanos);
        if !next_waits {
            // This comes before the answers, because many of them take their time.
            self.start(engine);
        }
        for (appended, reply) in messages.all.drain(..) {
            let outcome = engine.final_outcome(&appended);
            let _ = reply.send(outcome.map_or_else(failed, ProduceOutcome::from));
        }
        if self.waiting.all.capacity() == 0 {
            // A new list for each commit would take time.
            self.waiting.all = messages.all;
        }
        if next_waits {
            let waiting = self.count();
            self.patience
                .wait_for(answered, end, self.sync_nanos, waiting);
            self.start_if_due(engine);
        }
    }

    /// Waits for the commit that runs, if there is one, and ends it. This may start the next one.
    fn wait<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) {
        if self.is_running() {
            let thread = self.syncer.as_ref();
            let synced = thread.and_then(|(thread, _)| thread.results.recv().ok());
            self.complete(engine, synced.unwrap_or_default());
        }
    }

    /// Makes all messages durable, and answers their producers. The actor waits for the disk.
    pub(super) fn commit<C: Clock + Clone>(&mut self, engine: &mut Engine<F, C>) {
        while self.is_running() {
            self.wait(engine);
        }
        if !self.waiting.all.is_empty() {
            let files = self.begin(engine);
            let synced = engine.sync_here(&files);
            self.complete(engine, synced);
        }
    }

    /// Ends the thread. No commit may run any more.
    pub(super) fn stop(self) {
        if let Some((Syncer { jobs, thread, .. }, _)) = self.syncer {
            drop(jobs);
            let _ = thread.join();
        }
    }
}

/// Before the actor commits the messages in `named` itself, waits a moment if there will probably be more of them soon
/// ([`Patience`]).
///
/// It ends early if there is another command, and returns it. That is the first one of the next pass then.
pub(super) fn wait_for_more<F: Filesystem, C: Clock + Clone>(
    engine: &mut Engine<F, C>,
    batch: &mut impl ProduceBatch<F, C>,
    named: &mut NamedPublishes<'_, F>,
    rx: &Receiver<Command<F, C>>,
    queue_room: &QueueRoom,
) -> Option<Command<F, C>> {
    named.wait_for_burst();
    while let Some(left) = named.time_left() {
        let other = take_message(left, rx, engine, batch, named, queue_room);
        if other.is_some() {
            return other;
        }
    }
    None
}
