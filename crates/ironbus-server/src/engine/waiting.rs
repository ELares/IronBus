// SPDX-License-Identifier: MIT OR Apache-2.0
//! Consumers that wait until there is something for them (`--consume-longpoll-ms`, #1100).
//!
//! If a poll or a streaming fetch finds nothing, [`Engine::wait_for`] says how the consumer waits. This has to be asked
//! before anything else changes in the engine. After that, no change is missed: everything that can give the group
//! something new wakes up all of its consumers. They look again, and wait again if others were faster. (Only switching off a
//! mode of the group, such as its key order, does not wake up anybody. No client can do that.) Some things change only
//! because time passes. For these, a consumer has to look again by itself, and it knows when.

use super::{Engine, GroupRef, LogId};
use ironbus_core::clock::Clock;
use ironbus_core::keyshared::{KeyRouter, MemberId};
use ironbus_core::types::Offset;
use ironbus_storage::fs::Filesystem;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How long a consumer keeps looking for its signal before it sleeps, if new messages need no sync. Then the next one can
/// come within microseconds, and it takes longer than that to wake up a thread (#1100).
const SPIN: Duration = Duration::from_micros(100);

/// A consumer sleeps at least this long if it gets no signal. So it cannot keep the engine busy, whatever the clock does.
const SHORTEST_SLEEP: Duration = Duration::from_millis(1);

/// What wakes up consumers. It is given once.
#[derive(Debug, Default)]
struct Signal {
    is_given: AtomicBool,
    /// Whoever gives the signal holds this. So nobody goes to sleep between a last look at `is_given` and the signal.
    lock: Mutex<()>,
    given: Condvar,
}

impl Signal {
    fn is_given(&self) -> bool {
        self.is_given.load(Ordering::Acquire)
    }

    fn give(&self) {
        let guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.is_given.store(true, Ordering::Release);
        drop(guard);
        self.given.notify_all();
    }

    /// Waits for the signal, but not longer than `time`.
    fn wait(&self, time: Duration, spins: bool) {
        let started = Instant::now();
        while spins && started.elapsed() < SPIN.min(time) {
            if self.is_given() {
                return;
            }
            std::hint::spin_loop();
        }
        let left = time.saturating_sub(started.elapsed());
        let guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let is_missing = |(): &mut ()| !self.is_given();
        let _ = self.given.wait_timeout_while(guard, left, is_missing);
    }
}

/// The consumers of a group that wait.
#[derive(Debug, Default)]
pub(super) struct Sleepers {
    signal: Arc<Signal>,
    /// The group has as many messages in flight as it may ([`super::EngineConfig::max_in_flight`]), and there are more. So
    /// it gets some of them when its position moves.
    is_full: bool,
}

impl Drop for Sleepers {
    /// Whoever has forgotten them cannot wake them up later.
    fn drop(&mut self) {
        self.signal.give();
    }
}

/// The groups that have consumers waiting, by the log that they read. The levels of a priority stream are read together, so
/// they are here as one log without a part.
pub(super) type Waiting = BTreeMap<LogId, BTreeMap<String, Sleepers>>;

/// A consumer that waits ([`Engine::wait_for`]).
#[derive(Debug)]
pub(crate) struct Waiter {
    signal: Arc<Signal>,
    /// It has to look again after this time even without a signal.
    pub(super) look_again: Duration,
    /// It should not wait longer than this in all.
    limit: Duration,
}

impl Waiter {
    /// How long the consumer can wait before it runs out of time for the messages that it holds. It cannot settle them while
    /// it waits.
    pub(crate) fn limit(&self) -> Duration {
        self.limit
    }

    /// Sleeps until it is time to poll again, but not longer than `patience`.
    pub(crate) fn sleep(&self, patience: Duration, spins: bool) {
        let time = self.look_again.max(SHORTEST_SLEEP).min(patience);
        self.signal.wait(time, spins);
    }

    /// Whether the consumer has its signal.
    #[cfg(test)]
    pub(super) fn is_woken(&self) -> bool {
        self.signal.is_given()
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// How the consumer `member` of `group` can wait. The poll or the fetch before this must have found nothing for it, and
    /// nothing may have changed since then.
    ///
    /// `None` if it should not wait: the group has as many messages in flight as it may, and this consumer holds the first
    /// one of them. New messages only come after it has settled that one, and it cannot do so while it waits.
    pub(crate) fn wait_for(&mut self, group: &GroupRef<'_>, member: MemberId) -> Option<Waiter> {
        let now = self.log.now_monotonic();
        let now_unix_millis = self.log.now_unix_millis();
        let millis_to = |unix_millis: u64| {
            let millis = unix_millis.saturating_sub(now_unix_millis);
            millis.saturating_mul(1_000_000)
        };
        let (mut look_again, mut limit) = (u64::MAX, u64::MAX);
        let mut is_any_full = false;
        let logs = self.logs_of_group(group);
        for log in &logs {
            let (Some(source), Some(g)) = (self.source_of(log), self.group_at(log, group.name))
            else {
                continue;
            };
            if let Some(pause) = g.paused {
                // Until its end, nobody gets anything, and the time does not run for any message.
                look_again = look_again.min(pause.until.saturating_sub(now));
                continue;
            }
            let (backlog, position) = (&g.backlog, g.backlog.committed());
            let window_end = position.get().saturating_add(u64::from(self.max_in_flight));
            let is_full = Offset::new(window_end) < source.end();
            if is_full && backlog.leases().holder_of(position) == Some(member) {
                return None;
            }
            is_any_full |= is_full;
            if let Some(deadline) = backlog.leases().first_deadline() {
                let left = deadline.saturating_sub(now);
                look_again = look_again.min(left);
                if backlog.leases().held_by(member).messages > 0 {
                    // The first message that runs out of time can be its own one.
                    limit = limit.min(left / 2);
                }
            }
            if let Some(due_at) = g.due_at {
                look_again = look_again.min(millis_to(due_at.as_unix_millis()));
            }
            let router = backlog.router().filter(|_| is_full);
            if let Some(deadline) = router.and_then(KeyRouter::first_deadline) {
                look_again = look_again.min(millis_to(deadline.as_unix_millis()));
            }
        }
        let place = self.place_of(logs.first()?);
        let groups = self.waiting.entry(place).or_default();
        let sleepers = groups.entry(group.name.to_string()).or_default();
        sleepers.is_full |= is_any_full;
        Some(Waiter {
            signal: Arc::clone(&sleepers.signal),
            look_again: Duration::from_nanos(look_again),
            limit: Duration::from_nanos(limit),
        })
    }

    /// How many consumers wait and have no signal yet.
    #[cfg(test)]
    pub(crate) fn count_waiting(&self) -> usize {
        let groups = self.waiting.values().flat_map(BTreeMap::values);
        let consumers = groups.map(|sleepers| Arc::strong_count(&sleepers.signal) - 1);
        consumers.sum()
    }

    /// Where the consumers that read `log` are in [`Waiting`].
    fn place_of(&self, log: &LogId) -> LogId {
        let has_levels = self.priority_streams.contains(&log.stream);
        LogId {
            stream: log.stream.clone(),
            part: log.part.filter(|_| !has_levels),
        }
    }

    /// Wakes up all consumers that wait for `log`, because it has a new message.
    pub(super) fn wake_all(&mut self, log: &LogId) {
        if !self.waiting.is_empty() {
            let place = self.place_of(log);
            self.waiting.remove(&place);
        }
    }

    /// Wakes up the consumers of `group` that wait for `log`, because something else has changed for them.
    pub(super) fn wake(&mut self, log: &LogId, group: &str) {
        self.wake_if(log, group, |_| true);
    }

    /// Wakes up the consumers of `group` that wait for `log` if the group had no room for more messages in flight. It has
    /// some now, because it has finished some.
    pub(super) fn wake_if_full(&mut self, log: &LogId, group: &str) {
        self.wake_if(log, group, |sleepers| sleepers.is_full);
    }

    fn wake_if(&mut self, log: &LogId, group: &str, condition: impl Fn(&Sleepers) -> bool) {
        if self.waiting.is_empty() {
            return;
        }
        let place = self.place_of(log);
        if let Some(groups) = self.waiting.get_mut(&place) {
            if groups.get(group).is_some_and(condition) {
                groups.remove(group);
            }
            if groups.is_empty() {
                self.waiting.remove(&place);
            }
        }
    }
}
