// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a work-group still has to do in a log: its position, its leases, and which message comes next.
//!
//! The next message for a consumer is the first one that is neither confirmed nor leased. A group can have thousands of
//! messages in flight, so [`Backlog`] does not look at all of them for each delivery. It remembers how far it has looked,
//! and which messages before that can be delivered again.

use crate::cursor::{AckCursor, BoundedAck};
use crate::lease::{AckOutcome, Claim, ExtendOutcome, LeaseTable, LeaseToken, NackOutcome};
use crate::types::Offset;
use std::collections::BTreeSet;

/// The position of a work-group in a log and its leases.
///
/// They only change through this type, so that no message is overlooked. A message is free if it is neither confirmed nor
/// leased. All times are from the same monotonic clock.
#[derive(Clone, Debug)]
pub struct Backlog {
    cursor: AckCursor,
    leases: LeaseTable,
    /// Each message before this one is confirmed, or in `open`, or it has a lease that [`LeaseTable::take_expired`] will
    /// still report.
    seen_to: u64,
    /// The messages before `seen_to` that are free, or were when somebody asked last.
    open: BTreeSet<u64>,
}

impl Backlog {
    /// The backlog of a group that goes on at `cursor`. `leases` can already know how often messages were delivered.
    #[must_use]
    pub fn new(cursor: AckCursor, leases: LeaseTable) -> Backlog {
        Backlog {
            cursor,
            leases,
            seen_to: 0,
            open: BTreeSet::new(),
        }
    }

    /// The position: all messages before it are confirmed.
    #[must_use]
    pub fn committed(&self) -> Offset {
        self.cursor.committed()
    }

    /// The position and what is confirmed after it.
    #[must_use]
    pub fn cursor(&self) -> &AckCursor {
        &self.cursor
    }

    /// The messages that were delivered and not confirmed.
    #[must_use]
    pub fn leases(&self) -> &LeaseTable {
        &self.leases
    }

    /// The first free message from `from` on at the time `now`. It need not exist yet.
    ///
    /// Whoever does not want it asks again from the message after it. It stays free then.
    pub fn next_free(&mut self, from: Offset, now: u64) -> Offset {
        while let Some(offset) = self.leases.take_expired(now) {
            self.open.insert(offset.get());
        }
        // This passes each message only once, unlike a search from the position.
        loop {
            let offset = self.cursor.next_unacked(Offset::new(self.seen_to));
            self.seen_to = offset.get();
            let is_free = self.leases.is_claimable(offset, now);
            if is_free && offset >= from {
                break;
            }
            let Some(next) = offset.checked_next() else {
                break;
            };
            if is_free {
                self.open.insert(offset.get());
            }
            self.seen_to = next.get();
        }
        let is_free = |&&offset: &&u64| self.leases.is_claimable(Offset::new(offset), now);
        let open = self.open.range(from.get()..self.seen_to).find(is_free);
        Offset::new(open.copied().unwrap_or(self.seen_to))
    }

    /// Leases a message to a consumer ([`LeaseTable::claim`]).
    pub fn claim(&mut self, offset: Offset, now: u64) -> Claim {
        let claim = self.leases.claim(offset, now);
        if matches!(claim, Claim::Granted { .. }) {
            self.open.remove(&offset.get());
        }
        claim
    }

    /// Confirms the message of a lease, and remembers at most `max_runs` runs of messages that are confirmed after the
    /// position ([`AckCursor::ack_bounded`]). `None` if the message was delivered again meanwhile, or is done.
    ///
    /// After [`BoundedAck::Shed`] the message is free: it comes again.
    pub fn confirm(&mut self, token: &LeaseToken, max_runs: usize) -> Option<BoundedAck> {
        if self.leases.ack(token) == AckOutcome::Fenced {
            return None;
        }
        let ack = self.cursor.ack_bounded(token.offset, max_runs);
        if ack == BoundedAck::Shed {
            self.open.insert(token.offset.get());
        } else {
            self.open.remove(&token.offset.get());
        }
        Some(ack)
    }

    /// Gives a leased message back, so that it is free again after `delay_nanos` ([`LeaseTable::nack`]).
    pub fn nack(&mut self, token: &LeaseToken, now: u64, delay_nanos: u64) -> NackOutcome {
        let outcome = self.leases.nack(token, now, delay_nanos);
        if matches!(outcome, NackOutcome::Requeued { .. }) {
            self.open.remove(&token.offset.get());
        }
        outcome
    }

    /// Gives a consumer more time ([`LeaseTable::extend`]).
    pub fn extend(&mut self, token: &LeaseToken, now: u64) -> ExtendOutcome {
        let outcome = self.leases.extend(token, now);
        if matches!(outcome, ExtendOutcome::Extended(_)) {
            self.open.remove(&token.offset.get());
        }
        outcome
    }

    /// Lets a message whose lease is over wait for `delay_nanos` more ([`LeaseTable::defer_redelivery`]).
    pub fn defer_redelivery(&mut self, offset: Offset, now: u64, delay_nanos: u64) -> bool {
        let is_deferred = self.leases.defer_redelivery(offset, now, delay_nanos);
        if is_deferred {
            self.open.remove(&offset.get());
        }
        is_deferred
    }

    /// See [`LeaseTable::reseal_from_to`].
    pub fn reseal_from_to(&mut self, offset: Offset, from: u64, generation: u64) -> bool {
        self.leases.reseal_from_to(offset, from, generation)
    }

    /// See [`LeaseTable::shift_deadlines`].
    pub fn shift_deadlines(&mut self, delta_nanos: u64) {
        self.leases.shift_deadlines(delta_nanos);
    }

    /// See [`LeaseTable::note_attempts_flushed`].
    pub fn note_attempts_flushed(&mut self) {
        self.leases.note_attempts_flushed();
    }

    /// Moves the group past a message that it does not get, or not any more. A consumer that still holds it cannot confirm
    /// it any more.
    pub fn pass(&mut self, offset: Offset) {
        if let Some(next) = offset.checked_next() {
            self.finish(offset, next);
        }
    }

    /// Moves the group past the messages from `from` up to `to`, which nobody can get. Returns where it goes on. That is
    /// before `to` if one of them is confirmed already, or if a consumer still holds it.
    pub fn skip(&mut self, from: Offset, to: Offset, now: u64) -> Offset {
        let held = self.leases.next_held(from, to, now);
        let known = self.cursor.next_acked(from).into_iter().chain(held);
        let to = known.fold(to, Offset::min);
        self.finish(from, to);
        to
    }

    /// Moves the group to `to`, because the messages before it are done, or have been deleted. What is known about later
    /// ones stays. Returns how far the position has moved. It never moves back.
    pub fn move_up_to(&mut self, to: Offset) -> u64 {
        let before = self.committed();
        self.cursor.commit_up_to(to);
        self.forget(Offset::ZERO, to);
        self.committed().get() - before.get()
    }

    /// Forgets everything about the messages from `end` on, because the log ends there now. Returns whether there was
    /// anything.
    pub fn forget_from(&mut self, end: Offset) -> bool {
        let is_moved = self.cursor.forget_from(end);
        let had_leases = self.forget(end, Offset::new(u64::MAX));
        self.seen_to = self.seen_to.min(end.get());
        is_moved || had_leases
    }

    /// Confirms the messages from `from` up to `to`, whoever holds them.
    fn finish(&mut self, from: Offset, to: Offset) {
        self.cursor.ack_range(from, to);
        self.forget(from, to);
    }

    /// Forgets who holds the messages from `from` up to `to`, and which of them are free. Returns whether anything was known
    /// about their deliveries.
    fn forget(&mut self, from: Offset, to: Offset) -> bool {
        let to = to.max(from);
        while let Some(&offset) = self.open.range(from.get()..to.get()).next() {
            self.open.remove(&offset);
        }
        self.leases.forget_range(from, to)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::LeaseConfig;
    use proptest::prelude::*;

    const CONFIG: LeaseConfig = LeaseConfig {
        visibility_nanos: 30,
        hard_cap_nanos: 100,
    };
    const MAX_RUNS: usize = 2;
    /// The steps are about the messages before this one.
    const MESSAGES: u64 = 24;

    fn off(offset: u64) -> Offset {
        Offset::new(offset)
    }

    fn empty() -> Backlog {
        Backlog::new(AckCursor::new(), LeaseTable::new(CONFIG))
    }

    fn token(claim: Claim) -> LeaseToken {
        match claim {
            Claim::Granted { token, .. } => token,
            other => panic!("expected a grant, got {other:?}"),
        }
    }

    /// Delivers the next message.
    fn take(backlog: &mut Backlog, now: u64) -> LeaseToken {
        let offset = backlog.next_free(backlog.committed(), now);
        token(backlog.claim(offset, now))
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn no_message_is_looked_at_again_while_it_is_leased() {
        let mut backlog = empty();
        let tokens: Vec<_> = (0..1000).map(|_| take(&mut backlog, 0)).collect();
        assert_eq!(backlog.next_free(Offset::ZERO, 29), off(1000));
        assert_eq!((backlog.seen_to, backlog.open.len()), (1000, 0));

        // One is given back, one is confirmed, and the leases of the others end.
        backlog.nack(&tokens[500], 10, 0);
        assert_eq!(backlog.next_free(Offset::ZERO, 10), off(500));
        assert_eq!(backlog.open.len(), 1);
        backlog.confirm(&tokens[0], MAX_RUNS);
        assert_eq!(backlog.next_free(Offset::ZERO, 30), off(1));
        assert_eq!((backlog.seen_to, backlog.open.len()), (1000, 999));
    }

    #[test]
    fn a_message_that_is_left_alone_stays_free() {
        let mut backlog = empty();
        assert_eq!(backlog.next_free(off(0), 0), off(0));
        assert_eq!(backlog.next_free(off(1), 0), off(1));
        token(backlog.claim(off(1), 0));
        assert_eq!(backlog.next_free(off(0), 0), off(0));
        assert_eq!(backlog.next_free(off(1), 0), off(2));
    }

    #[test]
    fn a_message_whose_confirmation_is_not_remembered_comes_again() {
        let mut backlog = empty();
        let tokens: Vec<_> = (0..8).map(|_| take(&mut backlog, 0)).collect();
        let mut confirm = |offset: usize| backlog.confirm(&tokens[offset], MAX_RUNS);
        assert_eq!(confirm(1), Some(BoundedAck::Recorded));
        assert_eq!(confirm(3), Some(BoundedAck::Recorded));
        assert_eq!(confirm(5), Some(BoundedAck::Shed));
        assert_eq!(confirm(5), None, "its lease is gone");
        assert_eq!(backlog.next_free(Offset::ZERO, 0), off(5));
        assert_eq!(take(&mut backlog, 0).offset, off(5));
        assert_eq!(backlog.next_free(Offset::ZERO, 0), off(8));
    }

    /// The same as a [`Backlog`], but it looks at one message after the other each time.
    struct Plain {
        cursor: AckCursor,
        leases: LeaseTable,
    }

    impl Plain {
        fn is_free(&self, offset: u64, now: u64) -> bool {
            !self.cursor.is_acked(off(offset)) && self.leases.is_claimable(off(offset), now)
        }

        fn next_free(&self, from: u64, now: u64) -> u64 {
            let mut offsets = from..100;
            offsets.find(|&offset| self.is_free(offset, now)).unwrap()
        }

        fn pass(&mut self, offset: u64) {
            self.cursor.ack(off(offset));
            self.leases.forget_range(off(offset), off(offset + 1));
        }

        fn skip(&mut self, from: u64, to: u64, now: u64) -> u64 {
            for offset in from..to {
                if !self.is_free(offset, now) {
                    return offset;
                }
                self.pass(offset);
            }
            to
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        /// Asks for a message from this offset on, and takes it or leaves it alone.
        Take(u64),
        Leave(u64),
        /// These are about one of the deliveries so far.
        Confirm(usize),
        Nack(usize, u64),
        Extend(usize),
        Defer(u64, u64),
        Pass(u64),
        Skip(u64, u64),
        MoveUpTo(u64),
        ForgetFrom(u64),
        /// The leases stand still for this time.
        Pause(u64),
    }

    fn steps() -> impl Strategy<Value = Vec<(u64, Step)>> {
        let offset = 0..MESSAGES;
        let delivery = 0..100usize;
        let delay = 0..60u64;
        let step = prop_oneof![
            8 => offset.clone().prop_map(|offset| Step::Take(offset / 4)),
            1 => offset.clone().prop_map(Step::Leave),
            4 => delivery.clone().prop_map(Step::Confirm),
            2 => (delivery.clone(), delay.clone()).prop_map(|(i, delay)| Step::Nack(i, delay)),
            1 => delivery.prop_map(Step::Extend),
            1 => (offset.clone(), delay.clone()).prop_map(|(at, delay)| Step::Defer(at, delay)),
            2 => offset.clone().prop_map(Step::Pass),
            1 => (offset.clone(), offset.clone()).prop_map(|(from, to)| Step::Skip(from, to)),
            1 => offset.clone().prop_map(|offset| Step::MoveUpTo(offset / 2)),
            1 => offset.prop_map(Step::ForgetFrom),
            1 => delay.prop_map(Step::Pause),
        ];
        prop::collection::vec((0..20u64, step), 0..80)
    }

    proptest! {
        /// Whatever happens, the backlog finds the same messages as somebody who looks at all of them.
        #[test]
        #[cfg_attr(miri, ignore = "takes too long")]
        fn the_backlog_overlooks_nothing(steps in steps(), jumps in any::<bool>()) {
            let mut backlog = empty();
            let mut plain = Plain { cursor: AckCursor::new(), leases: LeaseTable::new(CONFIG) };
            let mut tokens = Vec::new();
            let mut now = 0;
            for (time, step) in steps {
                // The time goes on, or somebody asks with any time.
                now = if jumps { time * 10 } else { now + time };
                match step {
                    Step::Take(from) => {
                        let offset = backlog.next_free(off(from), now);
                        prop_assert_eq!(offset.get(), plain.next_free(from, now));
                        let claim = backlog.claim(offset, now);
                        prop_assert_eq!(claim, plain.leases.claim(offset, now));
                        tokens.push(token(claim));
                    }
                    Step::Leave(from) => {
                        let offset = backlog.next_free(off(from), now);
                        prop_assert_eq!(offset.get(), plain.next_free(from, now));
                    }
                    Step::Confirm(_) | Step::Nack(..) | Step::Extend(_) if tokens.is_empty() => {}
                    Step::Confirm(i) => {
                        let token = tokens[i % tokens.len()];
                        let is_held = plain.leases.ack(&token) == AckOutcome::Acked;
                        let ack = is_held.then(|| plain.cursor.ack_bounded(token.offset, MAX_RUNS));
                        prop_assert_eq!(backlog.confirm(&token, MAX_RUNS), ack);
                    }
                    Step::Nack(i, delay) => {
                        let token = tokens[i % tokens.len()];
                        let outcome = plain.leases.nack(&token, now, delay);
                        prop_assert_eq!(backlog.nack(&token, now, delay), outcome);
                    }
                    Step::Extend(i) => {
                        let token = tokens[i % tokens.len()];
                        prop_assert_eq!(backlog.extend(&token, now), plain.leases.extend(&token, now));
                    }
                    Step::Defer(offset, delay) => {
                        let is_deferred = plain.leases.defer_redelivery(off(offset), now, delay);
                        prop_assert_eq!(backlog.defer_redelivery(off(offset), now, delay), is_deferred);
                    }
                    Step::Pass(offset) => {
                        backlog.pass(off(offset));
                        plain.pass(offset);
                    }
                    Step::Skip(from, to) => {
                        let skipped_to = backlog.skip(off(from), off(to), now);
                        prop_assert_eq!(skipped_to.get(), plain.skip(from, to, now));
                    }
                    Step::MoveUpTo(to) => {
                        let before = plain.cursor.committed().get();
                        plain.cursor.commit_up_to(off(to));
                        plain.leases.forget_range(off(0), off(to));
                        let moved = plain.cursor.committed().get() - before;
                        prop_assert_eq!(backlog.move_up_to(off(to)), moved);
                    }
                    Step::ForgetFrom(end) => {
                        let counts = plain.leases.all_attempt_counts();
                        let was_known = plain.cursor.forget_from(off(end))
                            | counts.iter().any(|&(offset, _)| offset >= end);
                        plain.leases.forget_range(off(end), off(u64::MAX));
                        prop_assert_eq!(backlog.forget_from(off(end)), was_known);
                        prop_assert_eq!(backlog.open.range(end..).next(), None);
                    }
                    Step::Pause(time) => {
                        now += time;
                        backlog.shift_deadlines(time);
                        plain.leases.shift_deadlines(time);
                    }
                }
                prop_assert_eq!(backlog.cursor(), &plain.cursor);
                let counts = plain.leases.all_attempt_counts();
                prop_assert_eq!(backlog.leases().all_attempt_counts(), counts);
                let is_free = |&offset: &u64| plain.is_free(offset, now);
                prop_assert!(jumps || backlog.open.iter().all(is_free), "it remembers too much");
                // Of a copy, because a backlog remembers what it was asked.
                for time in [now, now + 25, now + 200] {
                    let mut backlog = backlog.clone();
                    for from in (0..=MESSAGES).rev() {
                        let offset = backlog.next_free(off(from), time).get();
                        prop_assert_eq!(offset, plain.next_free(from, time));
                    }
                }
            }
        }
    }
}
