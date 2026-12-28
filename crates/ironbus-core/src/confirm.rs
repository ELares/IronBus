// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which producers wait until a consumer has confirmed their message (#497).
//!
//! A message with ack level 2 (#499) has two acks. The first one says that it is stored (the ordinary `PubAck`). The second
//! one, the `ProduceConfirm`, says what became of it. This remembers who waits for the second one, and what each producer
//! still has to hear. The caller says when something becomes of a message.
//!
//! # Whose confirmation counts
//!
//! Every group gets every message. So "a consumer has confirmed it" only means something if it is clear which group that is.
//! The engine chooses one, the default group. The first of all groups would be a matter of chance, and all of them would be
//! too many: groups come and go, and one without consumers would hold up everything.
//!
//! # What can become of a message
//!
//! - A consumer of the group confirms it: [`ConfirmStatus::Consumed`].
//! - The group does not get it, or not any more: [`ConfirmStatus::DeadLettered`]. It was delivered too often, it is too old,
//!   the group does not want it, or it was deleted, compacted or damaged.
//! - None of this happens for a time ([`ConfirmConfig::ttl_nanos`]): [`ConfirmStatus::TimedOut`].
//! - Too many producers wait: [`ConfirmStatus::Dropped`], for the oldest message.
//! - The producer goes away. Then nobody waits any more ([`ConfirmRegistry::drop_member`]).
//!
//! All of this is only in memory. After a restart of the broker, no producer waits any more, because the connections are gone,
//! too. Its messages are still there. The caller gives the time, from the monotonic clock.

use crate::types::Offset;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::ops::Range;

/// How many messages producers can wait for at the same time, and also how many answers can wait for their producers. This
/// takes a few megabytes at most.
pub const DEFAULT_MAX_PENDING: usize = 65_536;

/// How long a producer waits for a consumer, in nanoseconds: 5 minutes.
pub const DEFAULT_CONFIRM_TTL_NANOS: u64 = 5 * 60 * 1_000_000_000;

/// What became of a message. The wire has a number for each (`produce_confirm_status`, #494), but this crate does not know
/// the protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfirmStatus {
    /// A consumer of the group has confirmed it. On the wire: `CONSUMED` (0).
    Consumed,
    /// Nothing for a long time. On the wire: `TIMED_OUT` (1).
    TimedOut,
    /// No consumer of the group will ever confirm it. On the wire: `DEAD_LETTERED` (2).
    DeadLettered,
    /// The broker has forgotten that somebody waits for it, because there were too many. On the wire: `DEAD_LETTERED` (2).
    Dropped,
}

/// What a producer still has to hear.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadyConfirm {
    /// Which message it is about. Its `PubAck` had the same offset.
    pub offset: u64,
    /// Which connection has published it.
    pub member: u64,
    /// What became of it.
    pub status: ConfirmStatus,
}

/// The limits of a [`ConfirmRegistry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfirmConfig {
    /// How many messages producers can wait for at the same time, and also how many answers can wait for their producers. If
    /// there is one more, the oldest goes. 0 counts as 1.
    pub max_pending: usize,
    /// How long a producer waits, in nanoseconds. With 0, there is no limit.
    pub ttl_nanos: u64,
}

impl Default for ConfirmConfig {
    fn default() -> ConfirmConfig {
        ConfirmConfig {
            max_pending: DEFAULT_MAX_PENDING,
            ttl_nanos: DEFAULT_CONFIRM_TTL_NANOS,
        }
    }
}

/// Who waits for a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pending {
    member: u64,
    /// Since when.
    registered_nanos: u64,
}

/// Which producers wait for which messages, and the answers that they have not got yet. See the module.
#[derive(Clone, Debug, Default)]
pub struct ConfirmRegistry {
    config: ConfirmConfig,
    /// By offset. The producer of an earlier message waits for longer.
    pending: BTreeMap<u64, Pending>,
    /// The answers for each connection, the oldest first.
    ready: BTreeMap<u64, VecDeque<ReadyConfirm>>,
    /// How many answers these are.
    ready_len: usize,
}

impl ConfirmRegistry {
    /// A registry in which nobody waits.
    #[must_use]
    pub fn new(config: ConfirmConfig) -> ConfirmRegistry {
        ConfirmRegistry {
            config: ConfirmConfig {
                max_pending: config.max_pending.max(1),
                ttl_nanos: config.ttl_nanos,
            },
            pending: BTreeMap::new(),
            ready: BTreeMap::new(),
            ready_len: 0,
        }
    }

    /// For how many messages somebody waits.
    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// How many answers have not been fetched yet.
    #[must_use]
    pub fn ready_len(&self) -> usize {
        self.ready_len
    }

    /// The connection `member` waits for the message at `offset`, which it has just published, from `now` on. This has to come
    /// before any consumer can get the message, and in the order of the messages.
    pub fn register(&mut self, offset: Offset, member: u64, now: u64) {
        let offset = offset.get();
        while self.pending.len() >= self.config.max_pending && !self.pending.contains_key(&offset) {
            let Some((oldest, pending)) = self.pending.pop_first() else {
                break;
            };
            self.answer(oldest, pending, ConfirmStatus::Dropped);
        }
        let pending = Pending {
            member,
            registered_nanos: now,
        };
        self.pending.insert(offset, pending);
    }

    /// This has become of `messages`. The producers that wait for one of them get an answer. Returns how many there are.
    pub fn end(&mut self, messages: Range<Offset>, status: ConfirmStatus) -> usize {
        let before = self.pending.len();
        while let Some((&offset, _)) = self.pending.range(messages.start.get()..).next() {
            if offset >= messages.end.get() {
                break;
            }
            if let Some(pending) = self.pending.remove(&offset) {
                self.answer(offset, pending, status);
            }
        }
        before - self.pending.len()
    }

    /// Those who have waited for too long get an answer. Returns how many there are.
    pub fn sweep_timed_out(&mut self, now: u64) -> usize {
        let before = self.pending.len();
        while let Some(oldest) = self.pending.first_entry() {
            let waits_for = now.saturating_sub(oldest.get().registered_nanos);
            if self.config.ttl_nanos == 0 || waits_for < self.config.ttl_nanos {
                break;
            }
            let (offset, pending) = oldest.remove_entry();
            self.answer(offset, pending, ConfirmStatus::TimedOut);
        }
        before - self.pending.len()
    }

    /// The connection `member` is gone, so it waits for nothing any more. Returns for how many messages it did, and how many
    /// answers it has not fetched.
    pub fn drop_member(&mut self, member: u64) -> usize {
        let before = self.pending.len();
        self.pending.retain(|_, p| p.member != member);
        before - self.pending.len() + self.drain_ready_for(member).len()
    }

    /// Takes out the answers for the connection `member`, the oldest first.
    pub fn drain_ready_for(&mut self, member: u64) -> Vec<ReadyConfirm> {
        let mine = self.ready.remove(&member).unwrap_or_default();
        self.ready_len -= mine.len();
        Vec::from(mine)
    }

    /// Keeps an answer for its producer. If there are too many, the producer that has not fetched the most of them loses its
    /// oldest one. So one that never fetches any takes neither more and more memory nor the answers of the others.
    fn answer(&mut self, offset: u64, pending: Pending, status: ConfirmStatus) {
        if self.ready_len >= self.config.max_pending {
            let most = self.ready.values_mut().max_by_key(|answers| answers.len());
            let lost = most.and_then(VecDeque::pop_front);
            self.ready_len -= usize::from(lost.is_some());
        }
        let member = pending.member;
        self.ready
            .entry(member)
            .or_default()
            .push_back(ReadyConfirm {
                offset,
                member,
                status,
            });
        self.ready_len += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::ConfirmStatus::{Consumed, DeadLettered, Dropped, TimedOut};
    use super::*;

    fn at(offsets: Range<u64>) -> Range<Offset> {
        Offset::new(offsets.start)..Offset::new(offsets.end)
    }

    /// A registry in which one producer waits for each of these messages. It begins to do so at the time that is the offset.
    fn waiting(config: ConfirmConfig, messages: &[(u64, u64)]) -> ConfirmRegistry {
        let mut registry = ConfirmRegistry::new(config);
        for &(offset, member) in messages {
            registry.register(Offset::new(offset), member, offset);
        }
        registry
    }

    fn limits(max_pending: usize, ttl_nanos: u64) -> ConfirmConfig {
        ConfirmConfig {
            max_pending,
            ttl_nanos,
        }
    }

    /// What a producer hears now.
    fn told(registry: &mut ConfirmRegistry, member: u64) -> Vec<(u64, ConfirmStatus)> {
        let answers = registry.drain_ready_for(member);
        assert!(answers.iter().all(|answer| answer.member == member));
        answers.iter().map(|a| (a.offset, a.status)).collect()
    }

    #[test]
    fn a_producer_hears_what_became_of_its_messages() {
        let all = [(3, 1), (4, 1), (7, 1), (10, 1)];
        let mut registry = waiting(ConfirmConfig::default(), &all);
        assert_eq!(registry.end(at(0..3), Consumed), 0);
        assert_eq!(registry.end(at(5..7), Consumed), 0);
        assert_eq!(registry.end(at(7..7), Consumed), 0);
        assert_eq!(told(&mut registry, 1), []);
        assert_eq!(registry.end(at(7..8), Consumed), 1);
        assert_eq!(registry.end(at(0..10), DeadLettered), 2);
        assert_eq!((registry.pending_len(), registry.ready_len()), (1, 3));
        let expected = [(7, Consumed), (3, DeadLettered), (4, DeadLettered)];
        assert_eq!(told(&mut registry, 1), expected);
        // Only once.
        assert_eq!(registry.end(at(0..10), Consumed), 0);
        assert_eq!(told(&mut registry, 1), []);
        assert_eq!(registry.end(at(0..11), Consumed), 1);
        assert_eq!(told(&mut registry, 1), [(10, Consumed)]);
    }

    #[test]
    fn a_producer_does_not_wait_for_ever() {
        let mut registry = waiting(limits(16, 1_000), &[(0, 9), (5, 9), (6, 9)]);
        assert_eq!(registry.sweep_timed_out(999), 0);
        assert_eq!(registry.sweep_timed_out(1_005), 2);
        assert_eq!(told(&mut registry, 9), [(0, TimedOut), (5, TimedOut)]);
        assert_eq!(registry.pending_len(), 1);
        let mut registry = waiting(limits(16, 0), &[(0, 9)]);
        assert_eq!(registry.sweep_timed_out(u64::MAX), 0);
        assert_eq!(registry.pending_len(), 1);
    }

    #[test]
    fn each_producer_hears_only_about_its_own_messages() {
        let all = [(0, 1), (1, 2), (2, 1), (3, 2), (4, 1)];
        let mut registry = waiting(ConfirmConfig::default(), &all);
        registry.end(at(0..4), Consumed);
        assert_eq!(told(&mut registry, 3), []);
        assert_eq!(told(&mut registry, 1), [(0, Consumed), (2, Consumed)]);
        assert_eq!(told(&mut registry, 2), [(1, Consumed), (3, Consumed)]);
        assert_eq!(registry.ready_len(), 0);
    }

    #[test]
    fn nothing_is_kept_for_a_producer_that_is_gone() {
        let all = [(0, 1), (1, 2), (2, 1), (3, 2)];
        let mut registry = waiting(ConfirmConfig::default(), &all);
        registry.end(at(0..2), Consumed);
        assert_eq!(registry.drop_member(1), 2);
        assert_eq!(registry.end(at(0..9), Consumed), 1);
        assert_eq!(told(&mut registry, 1), []);
        assert_eq!(told(&mut registry, 2), [(1, Consumed), (3, Consumed)]);
    }

    #[test]
    fn only_so_many_messages_can_be_waited_for() {
        let mut registry = waiting(limits(3, 0), &[(0, 1), (1, 1), (2, 1), (3, 1)]);
        assert_eq!(registry.pending_len(), 3);
        assert_eq!(told(&mut registry, 1), [(0, Dropped)]);
        // The same message once more takes no more space.
        registry.register(Offset::new(3), 2, 0);
        assert_eq!((registry.pending_len(), registry.ready_len()), (3, 0));
        registry.end(at(0..9), Consumed);
        assert_eq!(told(&mut registry, 1), [(1, Consumed), (2, Consumed)]);
        assert_eq!(told(&mut registry, 2), [(3, Consumed)]);
    }

    #[test]
    fn a_producer_that_fetches_no_answers_takes_only_so_much_memory() {
        let mut registry = waiting(limits(2, 0), &[]);
        for offset in 0..5 {
            registry.register(Offset::new(offset), 1, 0);
            registry.end(at(offset..offset + 1), DeadLettered);
        }
        assert_eq!(registry.ready_len(), 2);
        let expected = [(3, DeadLettered), (4, DeadLettered)];
        assert_eq!(told(&mut registry, 1), expected);
        assert_eq!(registry.ready_len(), 0);
    }

    #[test]
    fn a_producer_that_fetches_no_answers_costs_the_others_none() {
        let mut registry = waiting(limits(4, 0), &[]);
        let mut answer = |offset: u64, member| {
            registry.register(Offset::new(offset), member, 0);
            registry.end(at(offset..offset + 1), Consumed);
        };
        answer(0, 2);
        for offset in 1..9 {
            answer(offset, 1);
        }
        answer(9, 3);
        assert_eq!(registry.ready_len(), 4);
        assert_eq!(told(&mut registry, 2), [(0, Consumed)]);
        assert_eq!(told(&mut registry, 3), [(9, Consumed)]);
        assert_eq!(told(&mut registry, 1), [(7, Consumed), (8, Consumed)]);
        assert_eq!(registry.drop_member(1), 0);
        assert_eq!(registry.ready_len(), 0);
    }
}
