// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a work-group still has to do in a log: its position, its leases, and which message comes next.
//!
//! The next message for a consumer is the first one that is neither confirmed nor leased. In a key-shared group (#64), it
//! must be the turn of the message, too. A group can have thousands of messages in flight, or waiting for their turn, so
//! [`Backlog`] does not look at all of them for each delivery. It remembers how far it has looked, and which messages
//! before that can be delivered.

use crate::cursor::{AckCursor, BoundedAck};
use crate::keyshared::{KeyRouter, MemberId, RouteDecision};
use crate::lease::{AckOutcome, Claim, ExtendOutcome, Held, LeaseTable, LeaseToken, NackOutcome};
use crate::ttl::Deadline;
use crate::types::Offset;
use std::collections::BTreeSet;

/// The position of a work-group in a log, its leases, and in a key-shared group, the consumers that share its keys.
///
/// They only change through this type, so that no message is overlooked. A message is free if it is neither confirmed nor
/// leased. All times are from the same monotonic clock, which never goes back, unless they are in Unix milliseconds.
#[derive(Clone, Debug)]
pub struct Backlog {
    cursor: AckCursor,
    leases: LeaseTable,
    /// Each message before this one is confirmed, or in `open`, or filed with the router, or it has a lease that
    /// [`LeaseTable::take_expired`] will still report.
    seen_to: u64,
    /// The messages before `seen_to` that are free, or were when somebody asked last. Each consumer looks at them.
    open: BTreeSet<u64>,
    /// Who gets which message in a key-shared group.
    router: Option<KeyRouter>,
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
            router: None,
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

    /// The consumers of a key-shared group and their keys. `None` if any consumer gets any message.
    #[must_use]
    pub fn router(&self) -> Option<&KeyRouter> {
        self.router.as_ref()
    }

    /// Makes the group key-shared, unless it is already. It has no members at first.
    pub fn share_keys(&mut self) {
        self.router.get_or_insert_with(KeyRouter::new);
    }

    /// From now on, any consumer gets any message.
    pub fn stop_sharing_keys(&mut self) {
        self.look_again();
        self.router = None;
    }

    /// Adds a consumer to a key-shared group. Returns whether that changes anything.
    pub fn join(&mut self, member: MemberId) -> bool {
        self.router
            .as_mut()
            .is_some_and(|router| router.join(member))
    }

    /// Takes a consumer away from a key-shared group. Returns whether that changes anything.
    pub fn leave(&mut self, member: MemberId) -> bool {
        self.router
            .as_mut()
            .is_some_and(|router| router.leave(member))
    }

    /// What `member` is working on at `now`: the messages that it has got and not settled, and still has time for.
    pub fn held_by(&mut self, member: MemberId, now: u64) -> Held {
        self.find_expired(now);
        self.leases.held_by(member)
    }

    /// Lets the next consumer look at each free message again, because something else has changed that decides who gets it.
    pub fn look_again(&mut self) {
        if let Some(router) = &mut self.router {
            while let Some(offset) = router.take_first() {
                self.open.insert(offset.get());
            }
        }
    }

    /// The first free message from `from` on that `member` has to look at. It need not exist yet.
    ///
    /// The consumer asks with [`Backlog::admit`] whether it gets the message. If it does not, or does not want it, it asks
    /// here again, from the message after it. The message stays free then.
    pub fn next_free(
        &mut self,
        member: MemberId,
        from: Offset,
        now: u64,
        now_unix_millis: u64,
    ) -> Offset {
        self.find_expired(now);
        if let Some(router) = &mut self.router {
            while let Some(offset) = router.take_expired(now_unix_millis) {
                self.open.insert(offset.get());
            }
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
        let is_free = |offset: &Offset| self.leases.is_claimable(*offset, now);
        let open = self.open.range(from.get()..self.seen_to);
        let open = open.map(|&offset| Offset::new(offset)).find(is_free);
        let router = self.router.as_ref();
        let turn = router.and_then(|router| router.turns_of(member, from).next());
        let seen_to = Offset::new(self.seen_to);
        open.into_iter().chain(turn).fold(seen_to, Offset::min)
    }

    /// Whether `member` gets the free message `offset` with this key, which it has read. It always does if the group is not
    /// key-shared.
    ///
    /// If it does not, the message is filed: only the consumer whose turn it is finds it again, or anybody once `deadline`
    /// has passed.
    pub fn admit(
        &mut self,
        member: MemberId,
        offset: Offset,
        key: &[u8],
        deadline: Option<Deadline>,
    ) -> bool {
        let Some(router) = &mut self.router else {
            return true;
        };
        if router.decide(member, key, offset) == RouteDecision::Deliver {
            return true;
        }
        if offset.get() == self.seen_to {
            self.seen_to = after(offset).get();
        }
        self.open.remove(&offset.get());
        router.file(key, offset, deadline);
        false
    }

    /// Leases a message to a consumer ([`LeaseTable::claim`]).
    pub fn claim(&mut self, offset: Offset, now: u64) -> Claim {
        let claim = self.leases.claim(offset, now);
        if matches!(claim, Claim::Granted { .. }) {
            self.hold(offset);
        }
        claim
    }

    /// Notes that a leased message with this key and size goes to `member` ([`LeaseTable::mark_delivered`]). In a key-shared
    /// group, no other message with its key is delivered until it is done.
    pub fn mark_delivered(&mut self, member: MemberId, offset: Offset, key: &[u8], bytes: usize) {
        self.leases.mark_delivered(member, offset, bytes);
        if let Some(router) = &mut self.router {
            router.mark_in_flight(key, offset);
        }
    }

    /// Notes that a message has not reached its consumer ([`LeaseTable::mark_undelivered`]). Its key stays busy with it.
    pub fn mark_undelivered(&mut self, token: &LeaseToken) {
        self.leases.mark_undelivered(token);
    }

    /// Whether the next message with the key of `offset` goes to another consumer than the one that holds `offset`. This
    /// happens in a key-shared group if a consumer has come or gone meanwhile.
    #[must_use]
    pub fn is_key_of_another(&self, offset: Offset) -> bool {
        let router = self.router.as_ref();
        let owner = router.and_then(|router| router.owner_at(offset));
        owner.is_some() && owner != self.leases.holder_of(offset)
    }

    /// Confirms the message of a lease, and remembers at most `max_runs` runs of messages that are confirmed after the
    /// position ([`AckCursor::ack_bounded`]). `None` if the message was delivered again meanwhile, or is done.
    ///
    /// After [`BoundedAck::Shed`] the message is free: it comes again. Until then, its key is still busy with it.
    pub fn confirm(&mut self, token: &LeaseToken, max_runs: usize) -> Option<BoundedAck> {
        if self.leases.ack(token) == AckOutcome::Fenced {
            return None;
        }
        let ack = self.cursor.ack_bounded(token.offset, max_runs);
        if ack == BoundedAck::Shed {
            self.open.insert(token.offset.get());
        } else {
            self.forget(token.offset, after(token.offset));
        }
        Some(ack)
    }

    /// Gives a leased message back, so that it is free again after `delay_nanos` ([`LeaseTable::nack`]).
    pub fn nack(&mut self, token: &LeaseToken, now: u64, delay_nanos: u64) -> NackOutcome {
        let outcome = self.leases.nack(token, now, delay_nanos);
        if matches!(outcome, NackOutcome::Requeued { .. }) {
            self.hold(token.offset);
        }
        outcome
    }

    /// Gives a consumer more time ([`LeaseTable::extend`]).
    pub fn extend(&mut self, token: &LeaseToken, now: u64) -> ExtendOutcome {
        let outcome = self.leases.extend(token, now);
        if matches!(outcome, ExtendOutcome::Extended(_)) {
            self.hold(token.offset);
        }
        outcome
    }

    /// Lets a message whose lease is over wait for `delay_nanos` more ([`LeaseTable::defer_redelivery`]).
    pub fn defer_redelivery(&mut self, offset: Offset, now: u64, delay_nanos: u64) -> bool {
        let is_deferred = self.leases.defer_redelivery(offset, now, delay_nanos);
        if is_deferred {
            self.hold(offset);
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
        self.finish(offset, after(offset));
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

    /// The messages whose leases are over at `now` are free.
    fn find_expired(&mut self, now: u64) {
        while let Some(offset) = self.leases.take_expired(now) {
            self.open.insert(offset.get());
        }
    }

    /// The message has a lease that still runs, so nobody finds it until that is over.
    fn hold(&mut self, offset: Offset) {
        self.open.remove(&offset.get());
        if let Some(router) = &mut self.router {
            router.take_back(offset);
        }
    }

    /// Confirms the messages from `from` up to `to`, whoever holds them.
    fn finish(&mut self, from: Offset, to: Offset) {
        self.cursor.ack_range(from, to);
        self.forget(from, to);
    }

    /// Forgets who holds the messages from `from` up to `to`, and which of them are free. No key is busy with them any more.
    /// Returns whether anything was known about their deliveries.
    fn forget(&mut self, from: Offset, to: Offset) -> bool {
        let to = to.max(from);
        while let Some(&offset) = self.open.range(from.get()..to.get()).next() {
            self.open.remove(&offset);
        }
        if let Some(router) = &mut self.router {
            router.forget_range(from, to);
        }
        self.leases.forget_range(from, to)
    }
}

/// The end of the range that begins with this message and has only this one.
fn after(offset: Offset) -> Offset {
    offset.checked_next().unwrap_or(offset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::LeaseConfig;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    const CONFIG: LeaseConfig = LeaseConfig {
        visibility_nanos: 30,
        hard_cap_nanos: 100,
    };
    const MAX_RUNS: usize = 2;
    /// The steps are about the messages before this one.
    const MESSAGES: u64 = 24;
    const KEYS: [&[u8]; 4] = [b"", b"a", b"b", b"c"];
    const MEMBERS: u64 = 3;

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

    /// The first free message from `from` on, for any consumer.
    fn free(backlog: &mut Backlog, from: u64, now: u64) -> u64 {
        backlog
            .next_free(MemberId::default(), off(from), now, 0)
            .get()
    }

    /// Delivers the next message.
    fn take(backlog: &mut Backlog, now: u64) -> LeaseToken {
        let offset = off(free(backlog, 0, now));
        token(backlog.claim(offset, now))
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn no_message_is_looked_at_again_while_it_is_leased() {
        let mut backlog = empty();
        let tokens: Vec<_> = (0..1000).map(|_| take(&mut backlog, 0)).collect();
        assert_eq!(free(&mut backlog, 0, 29), 1000);
        assert_eq!((backlog.seen_to, backlog.open.len()), (1000, 0));

        // One is given back, one is confirmed, and the leases of the others end.
        backlog.nack(&tokens[500], 10, 0);
        assert_eq!(free(&mut backlog, 0, 10), 500);
        assert_eq!(backlog.open.len(), 1);
        backlog.confirm(&tokens[0], MAX_RUNS);
        assert_eq!(free(&mut backlog, 0, 30), 1);
        assert_eq!((backlog.seen_to, backlog.open.len()), (1000, 999));
    }

    #[test]
    fn a_message_that_is_left_alone_stays_free() {
        let mut backlog = empty();
        assert_eq!(free(&mut backlog, 0, 0), 0);
        assert_eq!(free(&mut backlog, 1, 0), 1);
        token(backlog.claim(off(1), 0));
        assert_eq!(free(&mut backlog, 0, 0), 0);
        assert_eq!(free(&mut backlog, 1, 0), 2);
    }

    #[test]
    fn a_message_whose_confirmation_is_not_remembered_comes_again() {
        let mut backlog = empty();
        backlog.share_keys();
        let tokens: Vec<_> = (0..8).map(|_| take(&mut backlog, 0)).collect();
        backlog.mark_delivered(MemberId::default(), off(5), b"k", 0);
        let mut confirm = |offset: usize| backlog.confirm(&tokens[offset], MAX_RUNS);
        assert_eq!(confirm(1), Some(BoundedAck::Recorded));
        assert_eq!(confirm(3), Some(BoundedAck::Recorded));
        assert_eq!(confirm(5), Some(BoundedAck::Shed));
        assert_eq!(confirm(5), None, "its lease is gone");
        assert_eq!(backlog.router().unwrap().busy_keys(), 1);
        assert_eq!(free(&mut backlog, 0, 0), 5);
        assert_eq!(take(&mut backlog, 0).offset, off(5));
        assert_eq!(free(&mut backlog, 0, 0), 8);
    }

    /// The consumers of a key-shared group read a message when they come across it, and once more when it is delivered. That
    /// is so even if one of them does not take its messages, and they go to the others when it leaves.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_message_that_waits_for_its_turn_is_not_looked_at_meanwhile() {
        const COUNT: u64 = 1000;
        let mut backlog = empty();
        backlog.share_keys();
        let members = [1, 2, 3].map(MemberId::new);
        for member in members {
            assert!(backlog.join(member));
        }
        let mut looks = BTreeMap::new();
        let mut held = Vec::new();
        let mut confirmed = 0;
        for round in 0..COUNT {
            if round == COUNT / 2 {
                assert!(confirmed > COUNT / 2);
                assert!(backlog.leave(members[2]));
            }
            for member in &members[..2] {
                let mut at = Offset::ZERO;
                loop {
                    let offset = backlog.next_free(*member, at, 0, 0);
                    if offset.get() >= COUNT {
                        break;
                    }
                    *looks.entry(offset).or_insert(0) += 1;
                    let key = (offset.get() % 100).to_le_bytes();
                    if backlog.admit(*member, offset, &key, None) {
                        held.push(token(backlog.claim(offset, 0)));
                        backlog.mark_delivered(*member, offset, &key, 0);
                        break;
                    }
                    at = after(offset);
                }
            }
            // The oldest ones first, but the consumers always have some more.
            let count = held.len().saturating_sub(10).max(1).min(held.len());
            for token in held.drain(..count) {
                backlog.confirm(&token, usize::MAX);
                confirmed += 1;
            }
        }
        assert_eq!((confirmed, backlog.committed().get()), (COUNT, COUNT));
        assert!(looks.values().all(|looks| (1..=2).contains(looks)));
    }

    #[test]
    fn a_message_whose_time_is_over_does_not_count_even_if_nobody_has_asked_for_it() {
        let mut backlog = empty();
        let [a, b] = [1, 2].map(MemberId::new);
        for (member, now) in [(a, 0), (a, 10), (b, 10)] {
            let offset = take(&mut backlog, now).offset;
            backlog.mark_delivered(member, offset, b"", 100);
        }
        let mut held_by = |member, now| {
            let held = backlog.held_by(member, now);
            (held.messages, held.bytes)
        };
        assert_eq!((held_by(a, 29), held_by(b, 29)), ((2, 200), (1, 100)));
        assert_eq!((held_by(a, 30), held_by(b, 30)), ((1, 100), (1, 100)));
        assert_eq!((held_by(a, 40), held_by(b, 40)), ((0, 0), (0, 0)));
        // They come again.
        assert_eq!(
            [0, 1, 2, 3].map(|from| free(&mut backlog, from, 40)),
            [0, 1, 2, 3]
        );
    }

    #[test]
    fn a_message_whose_lease_is_over_waits_for_its_turn_again() {
        let mut backlog = empty();
        backlog.share_keys();
        let members = [1, 2].map(MemberId::new);
        for member in members {
            assert!(backlog.join(member));
        }
        token(backlog.claim(off(0), 0));
        backlog.mark_delivered(members[0], off(0), b"k", 0);
        let owner = backlog.router().unwrap().owner(b"k").unwrap();
        let other = members.into_iter().find(|&member| member != owner).unwrap();
        assert_eq!(backlog.next_free(other, off(0), 30, 0), off(0));
        assert!(!backlog.admit(other, off(0), b"k", None));
        assert_eq!(backlog.next_free(other, off(0), 30, 0), off(1));
        assert_eq!(backlog.next_free(owner, off(0), 30, 0), off(0));
        assert!(backlog.admit(owner, off(0), b"k", None));
    }

    /// The key and the deadline of each message. There is no end: all later messages have neither.
    #[derive(Clone, Debug)]
    struct Shapes(Vec<(usize, Option<u64>)>);

    impl Shapes {
        fn get(&self, offset: u64) -> (&'static [u8], Option<Deadline>) {
            let shape = self.0.get(usize::try_from(offset).unwrap());
            let &(key, deadline) = shape.unwrap_or(&(0, None));
            (KEYS[key], deadline.map(Deadline::at_unix_millis))
        }
    }

    /// The times on both clocks.
    #[derive(Clone, Copy, Debug)]
    struct Now {
        nanos: u64,
        unix_millis: u64,
    }

    /// Finds the next message for a consumer, as the engine does. Those that are too old are done.
    fn poll(backlog: &mut Backlog, shapes: &Shapes, id: u64, from: u64, now: Now) -> u64 {
        let member = MemberId::new(id);
        let mut at = off(from);
        loop {
            let offset = backlog.next_free(member, at, now.nanos, now.unix_millis);
            let (key, deadline) = shapes.get(offset.get());
            if deadline.is_some_and(|deadline| deadline.is_expired_at(now.unix_millis)) {
                backlog.pass(offset);
            } else if backlog.admit(member, offset, key, deadline) {
                return offset.get();
            }
            at = after(offset);
        }
    }

    /// The same as a [`Backlog`], but it looks at one message after the other each time.
    #[derive(Clone)]
    struct Plain {
        cursor: AckCursor,
        leases: LeaseTable,
        /// The members of a key-shared group, and the messages that keys are busy with.
        sharing: Option<(KeyRouter, BTreeMap<&'static [u8], u64>)>,
        /// The messages whose next delivery was put off.
        put_off: BTreeSet<u64>,
    }

    impl Plain {
        fn is_free(&self, offset: u64, now: u64) -> bool {
            !self.cursor.is_acked(off(offset)) && self.leases.is_claimable(off(offset), now)
        }

        fn poll(&mut self, shapes: &Shapes, id: u64, from: u64, now: Now) -> u64 {
            // The keys of the messages that it does not get. No later one overtakes them.
            let mut waiting = BTreeSet::new();
            for offset in from..100 {
                if !self.is_free(offset, now.nanos) {
                    continue;
                }
                let (key, deadline) = shapes.get(offset);
                if deadline.is_some_and(|deadline| deadline.is_expired_at(now.unix_millis)) {
                    self.finish(offset, offset + 1);
                    continue;
                }
                let is_for_it = match &self.sharing {
                    Some((members, busy)) if !key.is_empty() => {
                        let is_first = waiting.insert(key);
                        let is_its_turn = busy.get(key).map_or(is_first, |&busy| busy == offset);
                        is_its_turn && members.owner(key) == Some(MemberId::new(id))
                    }
                    _ => true,
                };
                if is_for_it {
                    return offset;
                }
            }
            panic!("nobody has got the messages without a key");
        }

        fn finish(&mut self, from: u64, to: u64) {
            self.cursor.ack_range(off(from), off(to));
            self.forget(from, to);
        }

        /// Whether this consumer can settle the message.
        fn holds(&self, claimed: &Claimed, id: u64) -> bool {
            claimed.holder == Some(id) && self.leases.deliveries(&claimed.token).is_some()
        }

        /// Whether it still has time for it.
        fn is_in_time(&self, claimed: &Claimed, now: u64) -> bool {
            let offset = claimed.token.offset.get();
            !self.is_free(offset, now) && !self.put_off.contains(&offset)
        }

        /// Whether this key belongs to another consumer, and whether it is busy with this message.
        fn state_of(&self, key: &[u8], offset: u64, id: u64) -> (bool, bool) {
            self.sharing.as_ref().map_or((false, false), |sharing| {
                let (members, busy) = sharing;
                let owner = members.owner(key).map(MemberId::get);
                let is_of_another = owner.is_some_and(|owner| owner != id);
                (is_of_another, busy.get(key) == Some(&offset))
            })
        }

        fn forget(&mut self, from: u64, to: u64) {
            self.leases.forget_range(off(from), off(to));
            if let Some((_, busy)) = &mut self.sharing {
                busy.retain(|_, offset| !(from..to).contains(offset));
            }
        }

        fn skip(&mut self, from: u64, to: u64, now: u64) -> u64 {
            let mut offsets = from..to;
            let held = offsets.find(|&offset| !self.is_free(offset, now));
            let to = held.unwrap_or(to);
            self.finish(from, to);
            to
        }
    }

    /// A lease that was granted, and the consumer that got the message.
    #[derive(Clone, Copy, Debug)]
    struct Claimed {
        token: LeaseToken,
        holder: Option<u64>,
    }

    impl Claimed {
        /// The size of the message says which one it is, among those near it.
        fn bytes(&self) -> usize {
            1 << (self.token.offset.get() % 30)
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        /// A consumer asks for a message from this offset on. It gets it, or somebody else claims it for the dead letters,
        /// or it leaves it alone.
        Take(u64, u64),
        Bury(u64, u64),
        Leave(u64, u64),
        /// These are about one of the deliveries so far.
        Miss(usize),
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
        ShareKeys(bool),
        Join(u64),
        Quit(u64),
        LookAgain,
    }

    fn steps() -> impl Strategy<Value = Vec<(u64, u64, Step)>> {
        let offset = 0..MESSAGES;
        let delivery = 0..100usize;
        let delay = 0..60u64;
        let member = 0..MEMBERS;
        let asks = (member.clone(), offset.clone());
        let step = prop_oneof![
            10 => asks.clone().prop_map(|(id, offset)| Step::Take(id, offset / 4)),
            1 => asks.clone().prop_map(|(id, offset)| Step::Bury(id, offset / 4)),
            2 => asks.prop_map(|(id, offset)| Step::Leave(id, offset)),
            1 => delivery.clone().prop_map(Step::Miss),
            5 => delivery.clone().prop_map(Step::Confirm),
            2 => (delivery.clone(), delay.clone()).prop_map(|(i, delay)| Step::Nack(i, delay)),
            1 => delivery.prop_map(Step::Extend),
            1 => (offset.clone(), delay.clone()).prop_map(|(at, delay)| Step::Defer(at, delay)),
            2 => offset.clone().prop_map(Step::Pass),
            1 => (offset.clone(), offset.clone()).prop_map(|(from, to)| Step::Skip(from, to)),
            1 => offset.clone().prop_map(|offset| Step::MoveUpTo(offset / 2)),
            1 => offset.prop_map(Step::ForgetFrom),
            1 => delay.prop_map(Step::Pause),
            1 => (0..4).prop_map(|kind| Step::ShareKeys(kind > 0)),
            2 => member.clone().prop_map(Step::Join),
            1 => member.prop_map(Step::Quit),
            1 => Just(Step::LookAgain),
        ];
        prop::collection::vec((0..20u64, 0..4u64, step), 0..80)
    }

    fn shapes() -> impl Strategy<Value = Shapes> {
        let deadline = prop::option::weighted(0.2, 1..100u64);
        prop::collection::vec((0..KEYS.len(), deadline), 40).prop_map(Shapes)
    }

    /// Both a [`Backlog`] and what it should do.
    #[derive(Clone)]
    struct Pair {
        backlog: Backlog,
        plain: Plain,
        shapes: Shapes,
        claims: Vec<Claimed>,
    }

    impl Pair {
        fn new(shapes: Shapes) -> Pair {
            let plain = Plain {
                cursor: AckCursor::new(),
                leases: LeaseTable::new(CONFIG),
                sharing: None,
                put_off: BTreeSet::new(),
            };
            Pair {
                backlog: empty(),
                plain,
                shapes,
                claims: Vec::new(),
            }
        }

        fn poll(&mut self, id: u64, from: u64, now: Now) -> u64 {
            // A key-shared group always looks from its position on.
            let from = self.plain.sharing.as_ref().map_or(from, |_| 0);
            let offset = poll(&mut self.backlog, &self.shapes, id, from, now);
            assert_eq!(offset, self.plain.poll(&self.shapes, id, from, now));
            offset
        }

        fn claim(&mut self, id: u64, from: u64, now: Now) -> &mut Claimed {
            let offset = self.poll(id, from, now);
            let claim = self.backlog.claim(off(offset), now.nanos);
            assert_eq!(claim, self.plain.leases.claim(off(offset), now.nanos));
            self.plain.put_off.remove(&offset);
            let (token, holder) = (token(claim), None);
            self.claims.push(Claimed { token, holder });
            self.claims.last_mut().unwrap()
        }

        fn deliver(&mut self, id: u64, from: u64, now: Now) {
            let claimed = self.claim(id, from, now);
            claimed.holder = Some(id);
            let (offset, bytes) = (claimed.token.offset.get(), claimed.bytes());
            let (key, _) = self.shapes.get(offset);
            let member = MemberId::new(id);
            self.backlog.mark_delivered(member, off(offset), key, bytes);
            if let Some((_, busy)) = &mut self.plain.sharing {
                if !key.is_empty() {
                    busy.insert(key, offset);
                }
            }
        }

        fn confirm(&mut self, token: &LeaseToken) {
            let plain = &mut self.plain;
            let is_held = plain.leases.ack(token) == AckOutcome::Acked;
            let ack = is_held.then(|| plain.cursor.ack_bounded(token.offset, MAX_RUNS));
            if ack.is_some_and(|ack| ack != BoundedAck::Shed) {
                plain.forget(token.offset.get(), token.offset.get() + 1);
            }
            assert_eq!(self.backlog.confirm(token, MAX_RUNS), ack);
        }

        fn join(&mut self, id: u64) {
            let member = MemberId::new(id);
            let members = self.plain.sharing.as_mut().map(|(members, _)| members);
            let is_new = members.is_some_and(|members| members.join(member));
            assert_eq!(self.backlog.join(member), is_new);
        }

        fn quit(&mut self, id: u64) {
            let member = MemberId::new(id);
            let members = self.plain.sharing.as_mut().map(|(members, _)| members);
            let was_there = members.is_some_and(|members| members.leave(member));
            assert_eq!(self.backlog.leave(member), was_there);
        }

        fn forget_from(&mut self, end: u64) {
            let plain = &mut self.plain;
            let counts = plain.leases.all_attempt_counts();
            let was_known = plain.cursor.forget_from(off(end))
                | counts.iter().any(|&(offset, _)| offset >= end);
            plain.forget(end, u64::MAX);
            assert_eq!(self.backlog.forget_from(off(end)), was_known);
            assert_eq!(self.backlog.open.range(end..).next(), None);
        }

        fn step(&mut self, step: Step, now: Now) {
            let Pair {
                backlog,
                plain,
                claims,
                ..
            } = self;
            let nanos = now.nanos;
            match step {
                Step::Miss(_) | Step::Confirm(_) | Step::Nack(..) | Step::Extend(_)
                    if claims.is_empty() => {}
                Step::Take(id, from) => self.deliver(id, from, now),
                Step::Bury(id, from) => {
                    self.claim(id, from, now);
                }
                Step::Leave(id, from) => {
                    self.poll(id, from, now);
                }
                Step::Miss(i) => {
                    let i = i % claims.len();
                    backlog.mark_undelivered(&claims[i].token);
                    claims[i].holder = None;
                }
                Step::Confirm(i) => {
                    let token = claims[i % claims.len()].token;
                    self.confirm(&token);
                }
                Step::Nack(i, delay) => {
                    let token = claims[i % claims.len()].token;
                    let outcome = plain.leases.nack(&token, nanos, delay);
                    assert_eq!(backlog.nack(&token, nanos, delay), outcome);
                }
                Step::Extend(i) => {
                    let token = claims[i % claims.len()].token;
                    let outcome = plain.leases.extend(&token, nanos);
                    assert_eq!(backlog.extend(&token, nanos), outcome);
                    if matches!(outcome, ExtendOutcome::Extended(_)) {
                        plain.put_off.remove(&token.offset.get());
                    }
                }
                Step::Defer(offset, delay) => {
                    let is_deferred = plain.leases.defer_redelivery(off(offset), nanos, delay);
                    let deferred = backlog.defer_redelivery(off(offset), nanos, delay);
                    assert_eq!(deferred, is_deferred);
                    if is_deferred {
                        plain.put_off.insert(offset);
                    }
                }
                Step::Pass(offset) => {
                    backlog.pass(off(offset));
                    plain.finish(offset, offset + 1);
                }
                Step::Skip(from, to) => {
                    let skipped_to = backlog.skip(off(from), off(to), nanos);
                    assert_eq!(skipped_to.get(), plain.skip(from, to, nanos));
                }
                Step::MoveUpTo(to) => {
                    let before = plain.cursor.committed().get();
                    plain.cursor.commit_up_to(off(to));
                    plain.forget(0, to);
                    let moved = plain.cursor.committed().get() - before;
                    assert_eq!(backlog.move_up_to(off(to)), moved);
                }
                Step::ForgetFrom(end) => self.forget_from(end),
                Step::Pause(time) => {
                    backlog.shift_deadlines(time);
                    plain.leases.shift_deadlines(time);
                }
                Step::ShareKeys(true) => {
                    backlog.share_keys();
                    plain.sharing.get_or_insert_with(Default::default);
                }
                Step::ShareKeys(false) => {
                    backlog.stop_sharing_keys();
                    plain.sharing = None;
                }
                Step::Join(id) => self.join(id),
                Step::Quit(id) => self.quit(id),
                Step::LookAgain => backlog.look_again(),
            }
        }

        /// Checks who holds what.
        fn check_held(&self, now: u64) {
            let mut backlog = self.backlog.clone();
            for id in 0..MEMBERS {
                let member = MemberId::new(id);
                let mut expected = Held::default();
                for claimed in &self.claims {
                    let holds = self.plain.holds(claimed, id);
                    let found = backlog.leases().holds(member, &claimed.token);
                    assert_eq!(found, holds, "{claimed:?}");
                    if holds {
                        let offset = claimed.token.offset;
                        assert_eq!(backlog.leases().holder_of(offset), Some(member));
                        let (key, _) = self.shapes.get(offset.get());
                        let (is_of_another, is_busy) = self.plain.state_of(key, offset.get(), id);
                        let found = backlog.is_key_of_another(offset);
                        // The router may not know a message that is held since before the group shared its keys.
                        assert_eq!(found, is_of_another && (is_busy || found));
                    }
                    if holds && self.plain.is_in_time(claimed, now) {
                        expected.messages += 1;
                        expected.bytes += claimed.bytes() as u64;
                    }
                }
                assert_eq!(backlog.held_by(member, now), expected);
            }
        }

        fn check(&self, now: Now, goes_on: bool) {
            let Pair { backlog, plain, .. } = self;
            assert_eq!(backlog.cursor(), &plain.cursor);
            let counts = plain.leases.all_attempt_counts();
            assert_eq!(backlog.leases().all_attempt_counts(), counts);
            let is_free = |&offset: &u64| plain.is_free(offset, now.nanos);
            let remembers_too_much = !backlog.open.iter().all(is_free);
            assert!(!goes_on || !remembers_too_much);
            for (nanos, millis) in [(0, 0), (25, 0), (200, 0), (25, 5), (0, 100)] {
                let nanos = now.nanos + nanos;
                let unix_millis = now.unix_millis + millis;
                let now = Now { nanos, unix_millis };
                if goes_on {
                    self.check_held(nanos);
                }
                if self.plain.sharing.is_some() {
                    for id in 0..MEMBERS {
                        self.clone().poll(id, 0, now);
                    }
                } else {
                    let mut pair = self.clone();
                    for from in (0..=MESSAGES).rev() {
                        pair.poll(0, from, now);
                    }
                }
            }
        }
    }

    proptest! {
        /// Whatever happens, each consumer finds the same messages as if it looked at all of them, and what it holds is
        /// what a look at each of its deliveries says.
        #[test]
        #[cfg_attr(miri, ignore = "takes too long")]
        fn the_backlog_overlooks_nothing(
            shapes in shapes(),
            shares_keys in any::<bool>(),
            steps in steps(),
            jumps in any::<bool>(),
        ) {
            let mut pair = Pair::new(shapes);
            let mut now = Now { nanos: 0, unix_millis: 0 };
            if shares_keys {
                pair.step(Step::ShareKeys(true), now);
                pair.step(Step::Join(0), now);
            }
            // The time of day can be set back at any time. The monotonic clock cannot, but only a key-shared group needs that.
            let goes_on = shares_keys || !jumps;
            for (nanos, millis, step) in steps {
                if !shares_keys && matches!(step, Step::ShareKeys(true)) {
                    continue;
                }
                now = Now {
                    nanos: if goes_on { now.nanos + nanos } else { nanos * 10 },
                    unix_millis: if jumps { millis * 25 } else { now.unix_millis + millis },
                };
                pair.step(step, now);
                if let Step::Pause(time) = step {
                    now.nanos += time;
                }
                pair.check(now, goes_on);
            }
        }
    }
}
