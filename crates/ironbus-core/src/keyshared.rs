// SPDX-License-Identifier: MIT OR Apache-2.0
//! `key_shared` work-group routing: per-key affinity over a competing group (#64).
//!
//! A competing work-group drains a single log in parallel: each record goes to exactly one
//! member, with no per-key affinity. The optional `key_shared` ordering mode layers per-key
//! affinity on top: a record's KEY maps to exactly one of the group's CURRENT live members,
//! so every record sharing a key is delivered to the same member, and the group still drains
//! in parallel ACROSS keys. The default ordering mode is [`KeyOrdering::None`] (plain
//! competing distribution, this module is not even consulted), so an unconfigured group is
//! completely unaffected.
//!
//! This module is pure and IO-free, like the rest of `ironbus-core`. It owns the state of a
//! `key_shared` group that is about keys and members, and nothing else. The cursor and the leases
//! of the group are in [`crate::backlog`], which also keeps this state in step with them.
//!
//! ## Routing
//! A key maps to a member by RENDEZVOUS (highest-random-weight) hashing: of every live
//! member, the one whose `hash(member, hash(key))` is largest owns the key. Rendezvous hashing has
//! the minimal-reshuffle property a single sticky cursor lacks: adding or removing one member
//! moves only the keys that hashed to (or away from) that member, never the whole keyspace, so
//! a membership change re-routes the smallest possible set of keys. A record with an EMPTY key
//! has no affinity and keeps plain competing distribution (any member may take it).
//!
//! The caller (the server engine) registers a member when a consumer joins the group and removes
//! it when the consumer leaves or disconnects. Membership is driven by explicit join/leave events,
//! never a clock, so routing is deterministic.
//!
//! ## Per-key serialization and the drain-or-expire guard
//! A member never receives key K's NEXT record until K's prior record is acked or its lease
//! expires. The router tracks, per key, the offset of K's currently-outstanding record; while
//! that entry is present the router refuses to route any HIGHER offset of K to anyone. The
//! lease layer still decides whether the outstanding offset ITSELF is redeliverable (in-flight
//! while its visibility holds, reclaimable once it expires), so per-key order is preserved even
//! across parallel members AND across a rebalance: if a key's owner changes while it has an
//! in-flight record, the new owner cannot receive K's next record until that in-flight record
//! drains (is acked, clearing the entry) or expires and is redelivered, so an old in-flight and
//! a newly-routed record can never interleave out of order on the same key.
//!
//! ## Messages that wait
//! A consumer that looks for its next message comes across messages for other members, and across some whose key is
//! busy. It has read them to find that out. So that nobody has to do that again, they are filed here by key
//! ([`KeyRouter::file`]), and each member finds the ones whose turn it is ([`KeyRouter::turns_of`]).

use crate::ttl::Deadline;
use crate::types::Offset;
use std::collections::{BTreeMap, BTreeSet};
use xxhash_rust::xxh3::xxh3_64;

/// The per-group ordering mode of a competing work-group (#64). The default,
/// [`KeyOrdering::None`], is plain competing distribution (no per-key affinity), so an
/// unconfigured group behaves exactly as before; [`KeyOrdering::KeyShared`] opts in to per-key
/// routing through a [`KeyRouter`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyOrdering {
    /// Plain competing distribution: each record goes to whichever member claims it next, with
    /// no per-key affinity. The default, so an unconfigured group is unaffected.
    #[default]
    None,
    /// `key_shared`: a record's key routes to one current live member (rendezvous hash), and
    /// per-key order is preserved while the group drains in parallel across keys.
    KeyShared,
}

/// A stable, opaque identity for one member (one consumer connection) of a `key_shared` group.
///
/// The value only has to be stable for the life of a membership and distinct between
/// concurrently-live members; the router uses it solely as the rendezvous-hash seed for a key.
/// The server mints it from the per-connection identity it already tracks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberId(u64);

impl MemberId {
    /// Wraps a raw `u64` connection identity as a [`MemberId`].
    #[must_use]
    pub const fn new(id: u64) -> MemberId {
        MemberId(id)
    }

    /// The raw `u64` this id wraps.
    #[must_use]
    pub fn get(self) -> u64 {
        self.0
    }
}

/// What a key is called here: its hash, because a key can be long. Keys with the same hash count as one key. So the
/// messages of one of them wait for those of the other, and nothing worse happens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct KeyId(u64);

impl KeyId {
    /// `None` for the empty key: its messages have no order, and any member can have them.
    fn of(key: &[u8]) -> Option<KeyId> {
        (!key.is_empty()).then(|| KeyId(xxh3_64(key)))
    }
}

/// The rendezvous (highest-random-weight) rank of a member for a key: the member whose rank is the highest owns the key.
/// Pure: it depends on the member id and on the key only, so the same inputs always yield the same rank regardless of
/// iteration order, machine, or run (the determinism gate depends on this). On a tie of the hashes (astronomically
/// unlikely) the LARGER `MemberId` wins, so the choice is total.
fn rank(member: MemberId, key: KeyId) -> (u64, MemberId) {
    // Both in one hash. Mixing the id INTO the hash (not xoring two independent hashes) avoids the symmetry pitfalls of
    // naive HRW combiners.
    let mut both = [0; 16];
    both[..8].copy_from_slice(&member.get().to_le_bytes());
    both[8..].copy_from_slice(&key.0.to_le_bytes());
    (xxh3_64(&both), member)
}

/// The deadline of a message that is never too old.
const NEVER: Deadline = Deadline::at_unix_millis(u64::MAX);

/// A message that the router knows.
#[derive(Clone, Copy, Debug)]
struct Message {
    key: KeyId,
    /// When it is too old, if it is filed.
    deadline: Deadline,
}

/// Per-`key_shared`-group routing state (#64): the live members, the messages in flight, and the ones that wait. Created
/// only when a group's [`KeyOrdering`] is [`KeyOrdering::KeyShared`]; a [`KeyOrdering::None`] group has no router and is
/// routed by plain competing claim.
#[derive(Clone, Debug, Default)]
pub struct KeyRouter {
    /// The current live members. Routing is over THIS set, so a join or leave re-routes only
    /// the keys whose rendezvous owner changed (the minimal-reshuffle property).
    members: BTreeSet<MemberId>,
    /// The messages in `busy` and `filed`, by their offset.
    messages: BTreeMap<u64, Message>,
    /// For each key with a currently delivered-but-unacked record, the log offset of that
    /// record. Present means the key is BUSY: no higher offset of the key may be routed until
    /// this one is acked (the entry is cleared) or expires and is redelivered as the SAME
    /// offset (the entry stays, so the redelivery precedes the next key record).
    busy: BTreeMap<KeyId, u64>,
    /// The messages that wait for their turn. Nobody holds them. One whose key is busy with itself is here once its lease is
    /// over.
    filed: BTreeSet<(KeyId, u64)>,
    /// For each key, the filed message whose turn it is ([`KeyRouter::next_of`]), with the owner of the key. That is `None`
    /// while the group has no members.
    ready: BTreeSet<(Option<MemberId>, u64)>,
    /// The filed messages that will be too old one day.
    deadlines: BTreeSet<(Deadline, u64)>,
}

/// Whether a `key_shared` group may route a given offset to a given member right now (#64).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteDecision {
    /// The member owns this key (or the key is empty, plain competing) and the key is free, so
    /// the offset may be claimed for this member.
    Deliver,
    /// The key is owned by a DIFFERENT member, so this member must not take the offset.
    NotOwner,
    /// The key already has an earlier in-flight record (per-key serialization / drain guard):
    /// no member may take a higher offset of this key until the earlier one drains or expires.
    /// The same goes for an earlier one that waits.
    KeyBusy,
}

impl KeyRouter {
    /// A new router with no members and nothing in flight.
    #[must_use]
    pub fn new() -> KeyRouter {
        KeyRouter::default()
    }

    /// Registers `member` as live (a consumer joined the group). Idempotent: re-adding a live
    /// member is a no-op. Returns `true` if the set changed, so the caller can tell a genuine
    /// join (which may re-route keys) from a repeat.
    pub fn join(&mut self, member: MemberId) -> bool {
        if !self.members.insert(member) {
            return false;
        }
        // It takes keys from the others, and no other key moves.
        let is_taken = |&(owner, offset): &(Option<MemberId>, u64)| {
            let key = self.messages.get(&offset).map(|message| message.key);
            key.is_some_and(|key| owner.map(|owner| rank(owner, key)) < Some(rank(member, key)))
        };
        let taken: Vec<_> = self.ready.iter().copied().filter(is_taken).collect();
        for (owner, offset) in taken {
            self.ready.remove(&(owner, offset));
            self.ready.insert((Some(member), offset));
        }
        true
    }

    /// Removes `member` from the live set (a consumer left or disconnected). Idempotent.
    /// Returns `true` if the set changed. The keys of records still in flight to the departed member
    /// stay busy: they drain or expire through the lease layer, and only then is the
    /// key free to re-route to its new owner, which is exactly the drain-or-expire guard.
    pub fn leave(&mut self, member: MemberId) -> bool {
        if !self.members.remove(&member) {
            return false;
        }
        let left: Vec<_> = self.turns_of(member, Offset::ZERO).collect();
        for offset in left {
            let offset = offset.get();
            self.ready.remove(&(Some(member), offset));
            if let Some(message) = self.messages.get(&offset) {
                self.ready.insert((self.owner_of(message.key), offset));
            }
        }
        true
    }

    /// The number of live members.
    #[must_use]
    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    /// Whether `member` is currently live.
    #[must_use]
    pub fn contains(&self, member: MemberId) -> bool {
        self.members.contains(&member)
    }

    /// The current rendezvous owner of `key`: the live member with the highest rank for it. `None` only when the group
    /// has no live members, or for the empty key: under plain competing distribution, that one has no single owner.
    #[must_use]
    pub fn owner(&self, key: &[u8]) -> Option<MemberId> {
        self.owner_of(KeyId::of(key)?)
    }

    /// The owner of the key of `offset`, which is a message that is in flight or filed.
    #[must_use]
    pub fn owner_at(&self, offset: Offset) -> Option<MemberId> {
        self.owner_of(self.messages.get(&offset.get())?.key)
    }

    fn owner_of(&self, key: KeyId) -> Option<MemberId> {
        let ranks = self.members.iter().map(|&member| rank(member, key));
        ranks.max().map(|(_, member)| member)
    }

    /// The routing decision for delivering `offset` (carrying `key`) to `member` right now
    /// (#64). An EMPTY key keeps plain competing distribution: it has no affinity and no per-key
    /// order, so any live member may take any free empty-keyed offset, and empty-keyed records
    /// drain IN PARALLEL across members (the lease layer alone guarantees a single member claims a
    /// given offset). A non-empty key is deliverable to `member` only if `member` is its rendezvous
    /// owner AND the key is not already busy with an EARLIER offset AND no EARLIER offset waits.
    ///
    /// A key that is busy with THIS SAME offset returns [`RouteDecision::Deliver`]: that is a
    /// redelivery of the outstanding record itself (its lease expired), which the lease layer
    /// gates, and it must precede the key's next record, so it is allowed through here.
    #[must_use]
    pub fn decide(&self, member: MemberId, key: &[u8], offset: Offset) -> RouteDecision {
        // An empty key has no affinity and no per-key order: it competes plainly, so it bypasses
        // the per-key serialization gate entirely and any live member may take any free empty-keyed
        // offset in parallel. The lease layer (the is_claimable peek the caller already applied)
        // bounds it to one member per offset; serializing the empty key here would falsely throttle
        // empty-keyed traffic to a single in-flight record across the whole group.
        let Some(key) = KeyId::of(key) else {
            return RouteDecision::Deliver;
        };
        let offset = offset.get();
        let is_its_turn = match self.busy.get(&key) {
            // Per-key serialization / drain guard: if the key holds an EARLIER in-flight offset, no
            // member may take this (higher) one yet. The same offset is the outstanding record's own
            // redelivery and is allowed.
            Some(&busy) => busy == offset,
            // No message overtakes one that waits.
            None => self.first_filed(key).map_or(true, |first| offset <= first),
        };
        if !is_its_turn {
            return RouteDecision::KeyBusy;
        }
        // Ownership is checked in any case, so a rebalance that moved the key cannot deliver even its own
        // redelivery to a non-owner.
        match self.owner_of(key) {
            Some(owner) if owner == member => RouteDecision::Deliver,
            // No members cannot happen here (this `member` is polling, so it is live), but treat
            // an absent owner conservatively as not-this-member rather than delivering.
            _ => RouteDecision::NotOwner,
        }
    }

    /// Records that `offset` (carrying `key`) is now in flight for its key, so the key is busy
    /// until the offset is acked or redelivered. Called right after a successful claim. A key
    /// only ever has one outstanding offset at a time (the serialization gate guarantees the
    /// next is not routed until this clears), so this overwrites at most a stale equal entry.
    pub fn mark_in_flight(&mut self, key: &[u8], offset: Offset) {
        // An empty key is plain competing with no per-key order, so it is never tracked here: the
        // lease layer alone bounds empty-keyed records. Tracking b"" would falsely serialize them
        // (and `decide` already bypasses the gate for the empty key), so this is a no-op for it.
        let Some(key) = KeyId::of(key) else {
            return;
        };
        self.take_back(offset);
        let offset = offset.get();
        self.change(key, |router| {
            let deadline = NEVER;
            router.messages.insert(offset, Message { key, deadline });
            router.busy.insert(key, offset);
        });
    }

    /// Files a message (carrying `key`) that a member has looked at and cannot have now. The owner of its key finds it with
    /// [`KeyRouter::turns_of`] once its turn has come, and [`KeyRouter::take_expired`] returns it once `deadline` has
    /// passed. A message with an empty key does not wait for a turn, so it is not filed.
    pub fn file(&mut self, key: &[u8], offset: Offset, deadline: Option<Deadline>) {
        let Some(key) = KeyId::of(key) else {
            return;
        };
        self.take_back(offset);
        let offset = offset.get();
        let deadline = deadline.unwrap_or(NEVER);
        self.change(key, |router| {
            router.messages.insert(offset, Message { key, deadline });
            router.filed.insert((key, offset));
            if deadline < NEVER {
                router.deadlines.insert((deadline, offset));
            }
        });
    }

    /// The filed messages from `from` on whose turn it is, and that go to `member`.
    pub fn turns_of(&self, member: MemberId, from: Offset) -> impl Iterator<Item = Offset> + '_ {
        let all = (Some(member), from.get())..=(Some(member), u64::MAX);
        self.ready
            .range(all)
            .map(|&(_, offset)| Offset::new(offset))
    }

    /// A message is not filed any more, because somebody holds it, or because it has to be looked at again. If its key is
    /// busy with it, that does not change.
    pub fn take_back(&mut self, offset: Offset) {
        let offset = offset.get();
        let Some(&Message { key, deadline }) = self.messages.get(&offset) else {
            return;
        };
        self.change(key, |router| {
            router.filed.remove(&(key, offset));
            router.deadlines.remove(&(deadline, offset));
            if router.busy.get(&key) != Some(&offset) {
                router.messages.remove(&offset);
            }
        });
    }

    /// Takes back a filed message that is too old, if there is one.
    pub fn take_expired(&mut self, now_unix_millis: u64) -> Option<Offset> {
        let &(deadline, offset) = self.deadlines.first()?;
        if !deadline.is_expired_at(now_unix_millis) {
            return None;
        }
        let offset = Offset::new(offset);
        self.take_back(offset);
        Some(offset)
    }

    /// When the next one of the filed messages is too old ([`KeyRouter::take_expired`]).
    #[must_use]
    pub fn first_deadline(&self) -> Option<Deadline> {
        self.deadlines.first().map(|&(deadline, _)| deadline)
    }

    /// Takes back the first filed message, if there is one.
    pub fn take_first(&mut self) -> Option<Offset> {
        let &(_, offset) = self.filed.first()?;
        let offset = Offset::new(offset);
        self.take_back(offset);
        Some(offset)
    }

    /// Forgets the messages from `from` up to but not including `to`: they are done, or gone. That frees their keys.
    pub fn forget_range(&mut self, from: Offset, to: Offset) {
        let all = from.get()..to.max(from).get();
        while let Some((&offset, &Message { key, deadline })) =
            self.messages.range(all.clone()).next()
        {
            self.change(key, |router| {
                router.messages.remove(&offset);
                router.filed.remove(&(key, offset));
                router.deadlines.remove(&(deadline, offset));
                if router.busy.get(&key) == Some(&offset) {
                    router.busy.remove(&key);
                }
            });
        }
    }

    /// The filed message with this key whose turn it is: the one that the key is busy with, or else the first one.
    fn next_of(&self, key: KeyId) -> Option<u64> {
        if let Some(&busy) = self.busy.get(&key) {
            return self.filed.contains(&(key, busy)).then_some(busy);
        }
        self.first_filed(key)
    }

    fn first_filed(&self, key: KeyId) -> Option<u64> {
        let all = (key, 0)..=(key, u64::MAX);
        let (_, offset) = self.filed.range(all).next()?;
        Some(*offset)
    }

    /// Changes the messages with this key, so that `ready` stays right.
    fn change(&mut self, key: KeyId, change: impl FnOnce(&mut KeyRouter)) {
        let before = self.next_of(key);
        change(self);
        let after = self.next_of(key);
        if before == after {
            return;
        }
        let owner = self.owner_of(key);
        if let Some(offset) = before {
            self.ready.remove(&(owner, offset));
        }
        if let Some(offset) = after {
            self.ready.insert((owner, offset));
        }
    }

    /// The number of keys currently busy (with a delivered-but-unacked record). A small
    /// hot-spot signal: a `key_shared` group whose busy keys cluster on one member skews load,
    /// which #16 can surface as per-member in-flight depth.
    #[must_use]
    pub fn busy_keys(&self) -> usize {
        self.busy.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(id: u64) -> MemberId {
        MemberId::new(id)
    }

    #[test]
    fn an_empty_group_has_no_owner() {
        let router = KeyRouter::new();
        assert_eq!(router.owner(b"k"), None);
        assert_eq!(router.member_count(), 0);
    }

    #[test]
    fn join_and_leave_track_membership_idempotently() {
        let mut router = KeyRouter::new();
        assert!(router.join(member(1)), "a new join changes the set");
        assert!(!router.join(member(1)), "re-joining is a no-op");
        assert_eq!(router.member_count(), 1);
        assert!(router.contains(member(1)));
        assert!(router.leave(member(1)), "a leave changes the set");
        assert!(!router.leave(member(1)), "leaving twice is a no-op");
        assert_eq!(router.member_count(), 0);
    }

    #[test]
    fn the_same_key_always_maps_to_the_same_owner() {
        let mut router = KeyRouter::new();
        for id in 1..=5 {
            router.join(member(id));
        }
        let owner = router.owner(b"order-42").unwrap();
        // Stable across repeated lookups with the same membership.
        for _ in 0..10 {
            assert_eq!(router.owner(b"order-42"), Some(owner));
        }
        // The owner is one of the live members.
        assert!(router.contains(owner));
    }

    #[test]
    fn keys_spread_across_members_not_all_to_one() {
        // Rendezvous hashing should distribute distinct keys across members, not pin them all
        // to a single member (a sanity check that the score actually varies by member).
        let mut router = KeyRouter::new();
        for id in 1..=4 {
            router.join(member(id));
        }
        let mut seen = BTreeSet::new();
        for k in 0..200u32 {
            let key = format!("key-{k}");
            seen.insert(router.owner(key.as_bytes()).unwrap());
        }
        assert!(
            seen.len() >= 2,
            "distinct keys should reach more than one member, got {}",
            seen.len()
        );
    }

    #[test]
    fn removing_a_member_remaps_only_its_keys_minimal_reshuffle() {
        // The minimal-reshuffle property: removing one member moves ONLY the keys it owned, and
        // every other key keeps its owner. This is the consistent-hash guarantee a sticky cursor
        // lacks (which would remap half the keyspace on a single change).
        let mut router = KeyRouter::new();
        for id in 1..=5 {
            router.join(member(id));
        }
        let keys: Vec<String> = (0..500).map(|k| format!("k{k}")).collect();
        let before: Vec<MemberId> = keys
            .iter()
            .map(|k| router.owner(k.as_bytes()).unwrap())
            .collect();
        // Remove the member that owned the most keys, so the test is non-vacuous.
        let victim = member(3);
        router.leave(victim);
        for (key, &was) in keys.iter().zip(before.iter()) {
            let now = router.owner(key.as_bytes()).unwrap();
            if was == victim {
                assert_ne!(now, victim, "the victim's keys must move");
            } else {
                assert_eq!(now, was, "a key not owned by the victim must NOT move");
            }
        }
    }

    #[test]
    fn adding_a_member_remaps_only_the_keys_that_move_to_it() {
        // Adding a member only steals the keys whose new rendezvous owner is the newcomer; every
        // other key keeps its owner.
        let mut router = KeyRouter::new();
        for id in 1..=4 {
            router.join(member(id));
        }
        let keys: Vec<String> = (0..500).map(|k| format!("k{k}")).collect();
        let before: Vec<MemberId> = keys
            .iter()
            .map(|k| router.owner(k.as_bytes()).unwrap())
            .collect();
        let newcomer = member(99);
        router.join(newcomer);
        let mut moved = 0;
        for (key, &was) in keys.iter().zip(before.iter()) {
            let now = router.owner(key.as_bytes()).unwrap();
            if now == newcomer {
                moved += 1; // a key that moved to the newcomer
            } else {
                assert_eq!(now, was, "a key not stolen by the newcomer must NOT move");
            }
        }
        assert!(moved > 0, "the newcomer should own at least one key");
    }

    #[test]
    fn an_owner_gets_deliver_and_a_non_owner_gets_not_owner() {
        let mut router = KeyRouter::new();
        router.join(member(1));
        router.join(member(2));
        let key = b"route-me";
        let owner = router.owner(key).unwrap();
        let other = if owner == member(1) {
            member(2)
        } else {
            member(1)
        };
        assert_eq!(
            router.decide(owner, key, Offset::new(0)),
            RouteDecision::Deliver
        );
        assert_eq!(
            router.decide(other, key, Offset::new(0)),
            RouteDecision::NotOwner
        );
    }

    #[test]
    fn an_empty_key_is_deliverable_to_any_member() {
        let mut router = KeyRouter::new();
        router.join(member(1));
        router.join(member(2));
        // No affinity: both members get Deliver for the empty key.
        assert_eq!(
            router.decide(member(1), b"", Offset::new(0)),
            RouteDecision::Deliver
        );
        assert_eq!(
            router.decide(member(2), b"", Offset::new(0)),
            RouteDecision::Deliver
        );
    }

    #[test]
    fn empty_keys_drain_in_parallel_and_are_not_serialized() {
        // Plain competing distribution for the empty key (#64 review S1): unlike a real key, an
        // empty key is NOT throttled to one in-flight record at a time. Even with one empty-keyed
        // offset outstanding, a HIGHER empty-keyed offset is still deliverable (to either member),
        // so empty-keyed traffic drains in parallel; the lease layer alone bounds each offset.
        let mut router = KeyRouter::new();
        router.join(member(1));
        router.join(member(2));
        // mark_in_flight is a no-op for the empty key, so it never goes "busy".
        router.mark_in_flight(b"", Offset::new(0));
        assert_eq!(
            router.busy_keys(),
            0,
            "an empty key is never tracked as busy"
        );
        // A higher empty-keyed offset is still deliverable to a DIFFERENT member in parallel.
        assert_eq!(
            router.decide(member(2), b"", Offset::new(1)),
            RouteDecision::Deliver
        );
        assert_eq!(
            router.decide(member(1), b"", Offset::new(1)),
            RouteDecision::Deliver
        );
    }

    #[test]
    fn a_busy_key_blocks_a_higher_offset_until_cleared() {
        let mut router = KeyRouter::new();
        router.join(member(1));
        let key = b"k";
        let owner = router.owner(key).unwrap();
        // First record of the key is deliverable and marked in flight.
        assert_eq!(
            router.decide(owner, key, Offset::new(0)),
            RouteDecision::Deliver
        );
        router.mark_in_flight(key, Offset::new(0));
        // The key's NEXT record (a higher offset) is blocked until offset 0 drains.
        assert_eq!(
            router.decide(owner, key, Offset::new(5)),
            RouteDecision::KeyBusy
        );
        // Offset 0 itself stays deliverable (its own redelivery on lease expiry).
        assert_eq!(
            router.decide(owner, key, Offset::new(0)),
            RouteDecision::Deliver
        );
        // Acking offset 0 clears the key, freeing the next record.
        router.forget_range(Offset::new(0), Offset::new(1));
        assert_eq!(
            router.decide(owner, key, Offset::new(5)),
            RouteDecision::Deliver
        );
    }

    #[test]
    fn a_busy_key_blocks_its_next_record_for_a_new_owner_after_a_rebalance() {
        // The drain-or-expire guard across a rebalance: a key with an in-flight record does not
        // deliver its NEXT record to the NEW owner until the in-flight one clears, so an old
        // in-flight and a newly routed record cannot interleave out of order.
        let mut router = KeyRouter::new();
        for id in 1..=4 {
            router.join(member(id));
        }
        // Find a key and a membership change that actually moves the key's owner.
        let key = (0..1000)
            .map(|k| format!("k{k}"))
            .find(|k| {
                let before = router.owner(k.as_bytes()).unwrap();
                before == member(2)
            })
            .expect("some key must be owned by member 2");
        let old_owner = router.owner(key.as_bytes()).unwrap();
        // The old owner takes offset 0; it is now busy for the key.
        router.mark_in_flight(key.as_bytes(), Offset::new(0));
        // Member 2 leaves: the key's owner changes.
        router.leave(member(2));
        let new_owner = router.owner(key.as_bytes()).unwrap();
        assert_ne!(new_owner, old_owner, "the key's owner moved");
        // The new owner still cannot take the key's NEXT record while offset 0 is in flight.
        assert_eq!(
            router.decide(new_owner, key.as_bytes(), Offset::new(7)),
            RouteDecision::KeyBusy
        );
        // Once offset 0 drains (acked or expired-and-redelivered-then-acked), the new owner gets it.
        router.forget_range(Offset::new(0), Offset::new(1));
        assert_eq!(
            router.decide(new_owner, key.as_bytes(), Offset::new(7)),
            RouteDecision::Deliver
        );
    }

    #[test]
    fn same_offset_redelivery_rechecks_ownership_after_a_rebalance() {
        // The same-offset fall-through in `decide` (the outstanding record's own redelivery) does
        // NOT short-circuit to Deliver: it still re-checks CURRENT ownership. So after a rebalance
        // that moved the key, the redelivery of the in-flight offset routes to the NEW owner, and
        // the departed OLD owner is refused even its own redelivery. This pins both sides of that
        // recheck on the same-offset branch (a regression that returned Deliver unconditionally on
        // the same-offset branch would route the stale old owner its redelivery and pass every
        // other test).
        let mut router = KeyRouter::new();
        for id in 1..=4 {
            router.join(member(id));
        }
        // A key currently owned by member 2, so leaving member 2 moves it.
        let key = (0..1000)
            .map(|k| format!("k{k}"))
            .find(|k| router.owner(k.as_bytes()).unwrap() == member(2))
            .expect("some key must be owned by member 2");
        let old_owner = router.owner(key.as_bytes()).unwrap();
        // Offset 0 is in flight for the key; the key is busy with THIS same offset.
        router.mark_in_flight(key.as_bytes(), Offset::new(0));
        // Member 2 leaves: the key's rendezvous owner changes.
        router.leave(member(2));
        let new_owner = router.owner(key.as_bytes()).unwrap();
        assert_ne!(new_owner, old_owner, "the key's owner moved");
        // The departed old owner no longer gets even its OWN redelivery of the same offset: the
        // same-offset branch falls through to the ownership recheck, which now denies it.
        assert_eq!(
            router.decide(old_owner, key.as_bytes(), Offset::new(0)),
            RouteDecision::NotOwner,
            "same-offset redelivery must re-check ownership and refuse the stale old owner"
        );
        // The same-offset redelivery reaches the owner check and delivers to the NEW owner while
        // the key is busy only with this same offset (busy == offset, not a higher one).
        assert_eq!(
            router.decide(new_owner, key.as_bytes(), Offset::new(0)),
            RouteDecision::Deliver,
            "same-offset redelivery must deliver to the new owner"
        );
    }

    #[test]
    fn only_the_keys_of_forgotten_messages_are_free_again() {
        let mut router = KeyRouter::new();
        for offset in 1..=5u8 {
            router.mark_in_flight(&[offset], Offset::new(offset.into()));
        }
        let mut busy_after = |from, to| {
            router.forget_range(Offset::new(from), Offset::new(to));
            assert_eq!(router.busy_keys(), router.messages.len());
            router.messages.keys().copied().collect::<Vec<_>>()
        };
        assert_eq!(busy_after(2, 4), [1, 4, 5]);
        assert_eq!(busy_after(6, u64::MAX), [1, 4, 5]);
        assert_eq!(busy_after(5, 1), [1, 4, 5]);
        assert_eq!(busy_after(0, 5), [5]);
    }

    /// The filed messages that this member finds.
    fn turns(router: &KeyRouter, id: u64) -> Vec<u64> {
        let turns = router.turns_of(member(id), Offset::ZERO);
        turns.map(Offset::get).collect()
    }

    #[test]
    fn a_message_that_waits_is_found_when_its_turn_has_come() {
        let mut router = KeyRouter::new();
        router.join(member(1));
        router.mark_in_flight(b"k", Offset::new(0));
        for offset in [5, 3, 5] {
            router.file(b"k", Offset::new(offset), None);
        }
        router.file(b"other", Offset::new(4), None);
        // This one does not have to wait.
        router.file(b"", Offset::new(6), None);
        assert_eq!(turns(&router, 1), [4]);
        assert_eq!(turns(&router, 2), []);

        router.forget_range(Offset::new(0), Offset::new(1));
        assert_eq!(turns(&router, 1), [3, 4]);
        let mut later = router.turns_of(member(1), Offset::new(4));
        assert_eq!(later.next(), Some(Offset::new(4)));
        drop(later);

        router.mark_in_flight(b"k", Offset::new(3));
        assert_eq!(turns(&router, 1), [4]);
        // It was not confirmed, and somebody else has come across it.
        router.file(b"k", Offset::new(3), None);
        assert_eq!(turns(&router, 1), [3, 4]);
        router.take_back(Offset::new(3));
        assert_eq!(turns(&router, 1), [4], "the key is still busy with it");
        router.forget_range(Offset::new(3), Offset::new(5));
        assert_eq!(turns(&router, 1), [5]);
        assert_eq!(router.take_first(), Some(Offset::new(5)));
        assert_eq!(router.take_first(), None);
    }

    #[test]
    fn no_message_overtakes_one_that_waits() {
        let mut router = KeyRouter::new();
        router.join(member(1));
        router.file(b"k", Offset::new(3), None);
        let decide = |offset| router.decide(member(1), b"k", Offset::new(offset));
        assert_eq!(decide(2), RouteDecision::Deliver);
        assert_eq!(decide(3), RouteDecision::Deliver);
        assert_eq!(decide(4), RouteDecision::KeyBusy);
    }

    #[test]
    fn a_message_that_waits_can_be_too_old() {
        let mut router = KeyRouter::new();
        router.join(member(1));
        router.mark_in_flight(b"k", Offset::new(0));
        for (offset, deadline) in [(1, Some(5)), (2, Some(10)), (3, None), (4, Some(10))] {
            router.file(
                b"k",
                Offset::new(offset),
                deadline.map(Deadline::at_unix_millis),
            );
        }
        // One is delivered in time, one is gone, and one gets more time.
        router.mark_in_flight(b"other", Offset::new(4));
        router.file(b"k", Offset::new(5), Some(Deadline::at_unix_millis(0)));
        router.forget_range(Offset::new(5), Offset::new(6));
        router.file(b"k", Offset::new(1), Some(Deadline::at_unix_millis(20)));
        let first = |router: &KeyRouter| router.first_deadline().map(Deadline::as_unix_millis);
        let mut expired = |now| (first(&router), router.take_expired(now).map(Offset::get));
        assert_eq!(expired(9), (Some(10), None));
        assert_eq!(expired(10), (Some(10), Some(2)));
        assert_eq!(expired(19), (Some(20), None));
        assert_eq!(expired(20), (Some(20), Some(1)));
        assert_eq!(expired(u64::MAX), (None, None));
        router.forget_range(Offset::new(0), Offset::new(1));
        assert_eq!(turns(&router, 1), [3]);
    }

    /// Whoever comes and goes, each message that waits is found by the owner of its key, and by nobody else.
    #[test]
    fn a_message_that_waits_goes_to_the_owner_of_its_key() {
        let mut router = KeyRouter::new();
        let keys: Vec<_> = (0..100u8).map(|key| [key]).collect();
        for (key, offset) in keys.iter().zip(0..) {
            router.file(key, Offset::new(offset), None);
        }
        let comings_and_goings = [1, 2, 3, -2, 4, -1, -3, -4, 2];
        for id in comings_and_goings {
            let changed = member(i64::unsigned_abs(id));
            assert!(if id > 0 {
                router.join(changed)
            } else {
                router.leave(changed)
            });
            for id in 1..=4 {
                let owned = keys.iter().zip(0..);
                let owned = owned.filter(|(key, _)| router.owner(&key[..]) == Some(member(id)));
                let owned: Vec<u64> = owned.map(|(_, offset)| offset).collect();
                assert_eq!(turns(&router, id), owned);
            }
            for (key, offset) in keys.iter().zip(0..) {
                assert_eq!(router.owner_at(Offset::new(offset)), router.owner(key));
            }
            assert_eq!(router.owner_at(Offset::new(100)), None);
        }
    }

    #[test]
    fn key_ordering_defaults_to_none() {
        assert_eq!(KeyOrdering::default(), KeyOrdering::None);
    }
}
