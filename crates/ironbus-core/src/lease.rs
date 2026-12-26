// SPDX-License-Identifier: MIT OR Apache-2.0
//! The lease lifecycle: SQS-style visibility-timeout delivery with generation fencing.
//!
//! A delivered message becomes in-flight for a visibility timeout. Only an explicit ack
//! removes it; if the timeout passes unacked, the next claim redelivers it (to a live
//! member). A `progress` call extends the deadline by one visibility window but never
//! past a hard cap measured from the start of the current delivery attempt, so a stuck
//! consumer cannot hold a message forever.
//!
//! Each grant stamps a strictly increasing generation token. ack and extend carry the
//! token they were issued under; an operation whose generation no longer matches the
//! current lease is fenced (a no-op). This is what makes cross-member reclaim race-free:
//! once a message is redelivered, the original holder's token is stale, so its late ack
//! cannot double-ack.
//!
//! The table also knows which consumer got which message, and how much each of them is working
//! on ([`LeaseTable::held_by`]), so that nobody has to go through all leases to find that out.
//!
//! The table is pure and IO-free: the caller supplies monotonic time (`now`, in
//! nanoseconds, from the clock seam) on each call. Across a restart the table is empty,
//! so every previously in-flight message is treated as expired and redelivered. Because
//! the table also resets its generation counter on a restart, fencing across a restart is
//! NOT self-sufficient here: the caller must invalidate pre-restart tokens through an
//! outer epoch (a server/connection generation), so a client cannot present a token
//! minted before the restart. The caller also bounds the table size through its
//! max-in-flight (no unbounded growth here), and drives expired leases through
//! claim/max-deliver so orphaned leases are eventually evicted.

use crate::keyshared::MemberId;
use crate::types::Offset;
use std::collections::btree_map::{BTreeMap, Entry};
use std::collections::BTreeSet;

/// Visibility-timeout and hard-cap tunables, in nanoseconds of monotonic time.
///
/// A degenerate config is accepted but behaves as the clamp dictates: `hard_cap_nanos`
/// below `visibility_nanos` clamps every deadline to the (smaller) cap, and a zero
/// `visibility_nanos` or `hard_cap_nanos` makes a lease expire the instant it is granted
/// (continuous redelivery). Use the defaults unless you mean it.
#[derive(Clone, Copy, Debug)]
pub struct LeaseConfig {
    /// How long a delivered message stays in-flight before it may be redelivered.
    pub visibility_nanos: u64,
    /// The most a single delivery attempt's lease may be extended, from the attempt's
    /// start. `progress` never pushes the deadline past this. Should be at least
    /// `visibility_nanos`.
    pub hard_cap_nanos: u64,
}

impl LeaseConfig {
    /// The default visibility timeout, 30 seconds.
    pub const DEFAULT_VISIBILITY_MS: u64 = 30_000;
    /// The default hard cap, 5 minutes.
    pub const DEFAULT_HARD_CAP_MS: u64 = 300_000;

    /// Builds a config from millisecond values (converted to nanoseconds, saturating).
    #[must_use]
    pub fn from_millis(visibility_ms: u64, hard_cap_ms: u64) -> LeaseConfig {
        LeaseConfig {
            visibility_nanos: visibility_ms.saturating_mul(1_000_000),
            hard_cap_nanos: hard_cap_ms.saturating_mul(1_000_000),
        }
    }
}

impl Default for LeaseConfig {
    fn default() -> LeaseConfig {
        LeaseConfig::from_millis(
            LeaseConfig::DEFAULT_VISIBILITY_MS,
            LeaseConfig::DEFAULT_HARD_CAP_MS,
        )
    }
}

/// A fencing token issued with a lease grant. It is carried by ack and extend so a stale
/// operation (from a holder whose lease was already redelivered) can be rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseToken {
    /// The leased message's log offset.
    pub offset: Offset,
    /// The generation this lease was granted under.
    pub generation: u64,
}

/// What a consumer is working on: the messages that it has got and not settled, as long as it has time for them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Held {
    /// How many there are.
    pub messages: u32,
    /// How many bytes they have together.
    pub bytes: u64,
}

/// Who holds a message that was leased but not delivered, or that was given back. No consumer has this id.
const NOBODY: MemberId = MemberId::new(u64::MAX);

#[derive(Clone, Copy, Debug)]
struct Lease {
    generation: u64,
    /// Monotonic time the current delivery attempt began (the hard cap is measured from
    /// here, and it resets on redelivery: each attempt gets its own extension budget).
    attempt_start: u64,
    deadline: u64,
    /// The consumer that got the message with this generation, or [`NOBODY`].
    holder: MemberId,
    deliveries: u32,
    /// The size of the message, and [`Lease::COUNTS`] as long as the message counts for its holder. A group can have very
    /// many leases, so they are kept small.
    size: u32,
}

impl Lease {
    /// A bit that no size needs: a message has at most 1 GiB.
    const COUNTS: u32 = 1 << 31;

    fn counts(&self) -> bool {
        self.size & Lease::COUNTS != 0
    }

    fn bytes(&self) -> u64 {
        u64::from(self.size & !Lease::COUNTS)
    }

    /// The message counts for its holder from now on, if it has one.
    fn count(&mut self, held: &mut BTreeMap<MemberId, Held>) {
        if self.counts() || self.holder == NOBODY {
            return;
        }
        self.size |= Lease::COUNTS;
        let held = held.entry(self.holder).or_default();
        held.messages = held.messages.saturating_add(1);
        held.bytes = held.bytes.saturating_add(self.bytes());
    }

    /// The message does not count for its holder any more.
    fn uncount(&mut self, held: &mut BTreeMap<MemberId, Held>) {
        if !self.counts() {
            return;
        }
        self.size &= !Lease::COUNTS;
        if let Entry::Occupied(mut entry) = held.entry(self.holder) {
            let held = entry.get_mut();
            held.messages = held.messages.saturating_sub(1);
            held.bytes = held.bytes.saturating_sub(self.bytes());
            if held.messages == 0 {
                entry.remove();
            }
        }
    }

    /// Moves the deadline of the lease, which is the one of the message at `offset`, also in `running`.
    fn run_until(&mut self, deadline: u64, offset: u64, running: &mut BTreeSet<(u64, u64)>) {
        running.remove(&(self.deadline, offset));
        running.insert((deadline, offset));
        self.deadline = deadline;
    }
}

/// The outcome of a [`LeaseTable::claim`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// The lease was granted (a first delivery or a redelivery). `deliveries` is the
    /// attempt number, starting at 1; the caller consults it for the max-deliver / DLQ
    /// decision.
    Granted {
        /// The fencing token for this grant.
        token: LeaseToken,
        /// How many times this message has now been delivered.
        deliveries: u32,
    },
    /// The message is currently leased to a holder and its visibility has not expired.
    InFlight,
    /// The generation space is exhausted (after `u64::MAX` grants, unreachable in any
    /// real deployment). The table refuses to grant rather than reuse a generation, which
    /// would silently break fencing; this mirrors the loud-failure contract of
    /// [`Offset::checked_next`](crate::types::Offset::checked_next).
    Exhausted,
}

/// The outcome of a [`LeaseTable::ack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckOutcome {
    /// The ack matched the current lease; the message is removed from the in-flight set.
    Acked,
    /// The token was stale (already acked, or redelivered under a newer generation); the
    /// ack is a no-op.
    Fenced,
}

/// The outcome of a [`LeaseTable::extend`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtendOutcome {
    /// The lease deadline was extended to the returned monotonic time.
    Extended(u64),
    /// The hard cap from the attempt start has been reached; the lease cannot be
    /// extended further and will expire.
    CapReached,
    /// The token was stale; the extend is a no-op.
    Fenced,
}

/// The outcome of a [`LeaseTable::nack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NackOutcome {
    /// The lease was requeued for redelivery at the returned monotonic deadline.
    Requeued {
        /// The monotonic time at which the message becomes reclaimable again.
        deadline: u64,
    },
    /// The token was stale; the nack is a no-op (the message already redelivered or was acked).
    Fenced,
    /// The generation space is exhausted; the nack is refused rather than reusing a token.
    Exhausted,
}

/// Tracks the in-flight leases for one work-group over a single log.
#[derive(Clone, Debug, Default)]
pub struct LeaseTable {
    config: LeaseConfig,
    leases: BTreeMap<u64, Lease>,
    /// The deadlines and offsets of the leases, in this order, so that nobody has to look through all leases for those that
    /// are over. [`LeaseTable::take_expired`] takes them out.
    running: BTreeSet<(u64, u64)>,
    /// What each consumer is working on. Those that work on nothing are not in here.
    held: BTreeMap<MemberId, Held>,
    next_generation: u64,
    /// The durable per-message attempt counts CARRIED across a restart (#358): `{offset ->
    /// attempt_count}` for offsets that were in flight (delivered but unacked) at the last
    /// checkpoint. The table is rebuilt empty on restart, so without this a redelivered message
    /// resets to attempt 1 and a poison record could redeliver past its `MaxDeliver` cap. When the
    /// FIRST post-restart [`LeaseTable::claim`] of such an offset grants, it resumes the lease's
    /// delivery count at `carried + 1` (this redelivery is the next attempt), then drops the entry,
    /// so the live lease owns the count from then on. Empty in steady state (every entry is consumed
    /// by the first redelivery), and bounded by the same `max_in_flight` window that bounds
    /// `leases`, so it never grows unbounded. Acked / committed-past offsets never redeliver (the
    /// cursor gates them), so a stale carried entry is simply never consumed; an acked or
    /// committed-past offset leaves both `leases` and `carried` (see [`LeaseTable::ack`] /
    /// [`LeaseTable::forget_range`]), so it ages out of the durable snapshot too.
    carried: BTreeMap<u64, u32>,
    /// REDELIVERY grants (a [`LeaseTable::claim`] granted at attempt >= 2, including a carried
    /// resume) since the last durable attempt-count flush (#547). This is the delivery-driven
    /// dirtiness signal behind the durable `MaxDeliver` contract: the interval checkpoint is gated
    /// on CURSOR advance, which a head-of-line poison never produces, so without this counter a
    /// poison's rising attempt count could stay un-persisted for arbitrarily many redeliveries and
    /// an unclean restart would replay them all. The server checks it on its per-pass checkpoint
    /// seam and flushes the attempt snapshot once the configured threshold is reached, then calls
    /// [`LeaseTable::note_attempts_flushed`] — so the durable lag is bounded in REDELIVERIES, not
    /// wall-clock or cursor distance, and first deliveries (attempt 1, the hot path) never pay a
    /// flush. Saturating; never decremented except by the flush note.
    redeliveries_since_flush: u32,
}

impl LeaseTable {
    /// A new, empty lease table.
    #[must_use]
    pub fn new(config: LeaseConfig) -> LeaseTable {
        LeaseTable {
            config,
            leases: BTreeMap::new(),
            running: BTreeSet::new(),
            held: BTreeMap::new(),
            next_generation: 0,
            carried: BTreeMap::new(),
            redeliveries_since_flush: 0,
        }
    }

    /// The number of REDELIVERY grants (claims granted at attempt >= 2, including a carried
    /// resume across a restart) since the last [`note_attempts_flushed`](Self::note_attempts_flushed)
    /// (#547). The server's checkpoint seam compares this against its configured threshold to
    /// decide whether the durable attempt snapshot is due, independent of cursor advance.
    #[must_use]
    pub fn redeliveries_since_flush(&self) -> u32 {
        self.redeliveries_since_flush
    }

    /// Marks the durable attempt snapshot as freshly written (#547), resetting the
    /// redelivery-dirtiness counter. Called by every attempt-snapshot writer (interval,
    /// disconnect, shutdown, eviction, and the redelivery-driven trigger), so the counter always
    /// measures redeliveries SINCE the counts were last durable.
    pub fn note_attempts_flushed(&mut self) {
        self.redeliveries_since_flush = 0;
    }

    /// Seeds the durable per-message attempt counts CARRIED from a prior run (#358), so the next
    /// [`LeaseTable::claim`] of each offset resumes its delivery count instead of resetting to 1.
    /// Each `(offset, attempt)` says the message at `offset` had been delivered `attempt` times
    /// before the restart; the next claim grants it as attempt `attempt + 1` (the redelivery), so
    /// `MaxDeliver` routes it to the dead-letter queue after at least `MaxDeliver` attempts TOTAL
    /// across restarts (the count is durable on the checkpoint cadence, so a crash replays only the
    /// un-checkpointed tail, bounding it at `MaxDeliver` plus that tail; it never regresses below the
    /// durable floor, so a poison can no longer redeliver unboundedly across reboots). A zero `attempt` carries no information and is ignored (a fresh delivery is
    /// attempt 1 anyway). Called once on the durable-resume path at open, on a freshly-built (empty)
    /// table; the carried set is bounded by `max_in_flight`, the same window that bounds the leases.
    pub fn resume_attempts(&mut self, attempts: impl IntoIterator<Item = (u64, u32)>) {
        for (offset, attempt) in attempts {
            if attempt > 0 {
                self.carried.insert(offset, attempt);
            }
        }
    }

    /// The per-message attempt counts of the currently-in-flight leases, as `(offset, deliveries)`
    /// pairs in ascending-offset order (#358). This is the durable snapshot the server persists
    /// alongside the cursor checkpoint so the counts survive an unclean restart; it is bounded by
    /// `max_in_flight` (one pair per in-flight offset). Acked offsets have no lease, so they are
    /// absent: a clean ack clears the durable count. Pairs with `deliveries == 0` cannot occur (a
    /// granted lease is at least attempt 1).
    #[must_use]
    pub fn attempt_counts(&self) -> Vec<(u64, u32)> {
        self.leases
            .iter()
            .map(|(&off, lease)| (off, lease.deliveries))
            .collect()
    }

    /// The FULL durable attempt state: the live leases' delivery counts unioned with the CARRIED
    /// (recovered-but-not-yet-re-claimed) attempt counts (#358/#565), as `(offset, attempt)` pairs in
    /// ascending-offset order. Unlike [`attempt_counts`](Self::attempt_counts) — which snapshots the
    /// live leases ONLY — this ALSO includes `carried`, so a snapshot written while a poison count is
    /// still carried (a stream RECOVERED from its `attempts.ckpt` but NOT yet re-polled, so the count
    /// sits in `carried` with `leases` empty) does not silently drop that count to zero.
    ///
    /// This is the snapshot the hot-set-LRU EVICTION path persists (#565): an evict must never LOWER a
    /// group's durable attempt count, or a poison could reset its delivery count and escape its
    /// `MaxDeliver` cap. A carried entry and a live lease for the SAME offset are disjoint in practice
    /// (the first re-claim moves an offset out of `carried` into `leases`); if both ever held a count
    /// the MAXIMUM is kept, so the persisted count can only rise, never regress. Bounded by
    /// `max_in_flight` like both inputs.
    #[must_use]
    pub fn all_attempt_counts(&self) -> Vec<(u64, u32)> {
        let mut merged: BTreeMap<u64, u32> = self.carried.clone();
        for (&off, lease) in &self.leases {
            let slot = merged.entry(off).or_insert(0);
            *slot = (*slot).max(lease.deliveries);
        }
        merged.into_iter().collect()
    }

    /// The number of messages currently tracked as in-flight (granted but not yet acked,
    /// whether or not their visibility has expired).
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.leases.len()
    }

    /// What `member` is working on. A message whose time is over counts until [`LeaseTable::take_expired`] has returned it.
    #[must_use]
    pub fn held_by(&self, member: MemberId) -> Held {
        self.held.get(&member).copied().unwrap_or_default()
    }

    /// Whether `member` holds the message that it got with `token`, so that it can settle it. It does until it has settled
    /// the message, or until the message is delivered again, even if its time is over before that.
    #[must_use]
    pub fn holds(&self, member: MemberId, token: &LeaseToken) -> bool {
        self.leases
            .get(&token.offset.get())
            .is_some_and(|lease| lease.generation == token.generation && lease.holder == member)
    }

    /// The consumer that holds the message `offset` ([`LeaseTable::holds`]).
    #[must_use]
    pub fn holder_of(&self, offset: Offset) -> Option<MemberId> {
        let holder = self.leases.get(&offset.get())?.holder;
        (holder != NOBODY).then_some(holder)
    }

    /// Forgets the leases and the delivery counts of the messages from `from` up to but not including `to`, because the
    /// group is done with them. A consumer that still holds one of them cannot confirm it any more. Returns whether there
    /// was anything to forget.
    pub fn forget_range(&mut self, from: Offset, to: Offset) -> bool {
        if from >= to {
            return false;
        }
        let range = from.get()..to.get();
        let before = self.leases.len() + self.carried.len();
        while let Some((&offset, lease)) = self.leases.range_mut(range.clone()).next() {
            lease.uncount(&mut self.held);
            self.running.remove(&(lease.deadline, offset));
            self.leases.remove(&offset);
        }
        while let Some((&offset, _)) = self.carried.range(range.clone()).next() {
            self.carried.remove(&offset);
        }
        self.leases.len() + self.carried.len() < before
    }

    /// The first message from `from` up to but not including `to` that a consumer holds at `now`, or that waits out the
    /// delay of a nack.
    #[must_use]
    pub fn next_held(&self, from: Offset, to: Offset, now: u64) -> Option<Offset> {
        if from >= to {
            return None;
        }
        let mut leases = self.leases.range(from.get()..to.get());
        let held = leases.find(|(_, lease)| now < lease.deadline);
        held.map(|(&offset, _)| Offset::new(offset))
    }

    /// Claims `offset` for delivery at monotonic time `now`. A free offset, or one whose
    /// lease has expired, is granted (a redelivery resets the attempt start and bumps the
    /// generation, fencing the previous holder, and increments the delivery count). An
    /// offset still actively leased returns [`Claim::InFlight`].
    pub fn claim(&mut self, offset: Offset, now: u64) -> Claim {
        let off = offset.get();
        if let Some(lease) = self.leases.get(&off) {
            if now < lease.deadline {
                return Claim::InFlight;
            }
        }
        let generation = self.next_generation;
        // Refuse rather than reuse a generation: a saturating counter would silently break
        // fencing, since a redelivery sharing the prior holder's generation double-acks.
        let Some(next_generation) = generation.checked_add(1) else {
            return Claim::Exhausted;
        };
        self.next_generation = next_generation;
        // The deadline never exceeds the hard cap from the attempt start, even when the
        // configured visibility window is larger than the cap, so the cap is a true bound.
        let deadline = now
            .saturating_add(self.config.visibility_nanos)
            .min(now.saturating_add(self.config.hard_cap_nanos));
        let deliveries = if let Some(lease) = self.leases.get_mut(&off) {
            // Redelivery: a new attempt under a fresh generation, fencing the prior holder.
            lease.uncount(&mut self.held);
            lease.holder = NOBODY;
            lease.generation = generation;
            lease.attempt_start = now;
            lease.run_until(deadline, off, &mut self.running);
            lease.deliveries = lease.deliveries.saturating_add(1);
            // A redelivery grant escalated a durable-relevant count (#547): mark the attempt
            // snapshot dirty so the server's delivery-driven flush trigger can bound the
            // un-persisted lag in redeliveries (a poison retry loop never advances the cursor,
            // so the interval checkpoint alone would never fire).
            self.redeliveries_since_flush = self.redeliveries_since_flush.saturating_add(1);
            lease.deliveries
        } else {
            // First claim of this offset in THIS table. If a durable attempt count was carried
            // across a restart (#358), this delivery resumes at `carried + 1` (the message had
            // been delivered `carried` times before the crash, and this redelivery is the next
            // attempt), so `MaxDeliver` counts across restarts. The entry is consumed here, so the
            // live lease owns the count from now on. Saturating-add keeps a pathological carried
            // value from wrapping; the count saturates at u32::MAX exactly as the in-memory path.
            let resumed = self
                .carried
                .remove(&off)
                .map_or(1, |prior| prior.saturating_add(1));
            if resumed >= 2 {
                // A carried resume IS a redelivery (the message had been delivered before the
                // restart), so it marks the snapshot dirty exactly like the in-table redelivery
                // branch above: the resumed count must become durable again promptly, or a second
                // crash could regress it to the pre-restart floor (#547).
                self.redeliveries_since_flush = self.redeliveries_since_flush.saturating_add(1);
            }
            self.leases.insert(
                off,
                Lease {
                    generation,
                    attempt_start: now,
                    deadline,
                    holder: NOBODY,
                    deliveries: resumed,
                    size: 0,
                },
            );
            self.running.insert((deadline, off));
            resumed
        };
        Claim::Granted {
            token: LeaseToken { offset, generation },
            deliveries,
        }
    }

    /// Notes that the message at `offset`, which was leased, goes to `member`. It counts for this consumer with `bytes`
    /// until the consumer has settled it, or has no time left for it ([`LeaseTable::held_by`]).
    pub fn mark_delivered(&mut self, member: MemberId, offset: Offset, bytes: usize) {
        if let Some(lease) = self.leases.get_mut(&offset.get()) {
            lease.uncount(&mut self.held);
            lease.holder = member;
            let size = u32::try_from(bytes).unwrap_or(u32::MAX);
            lease.size = size.min(Lease::COUNTS - 1);
            lease.count(&mut self.held);
        }
    }

    /// Notes that the message has not reached the consumer that it was leased to with `token`. So nobody holds it. It is
    /// delivered again when its time is over.
    pub fn mark_undelivered(&mut self, token: &LeaseToken) {
        if let Some(lease) = self.leases.get_mut(&token.offset.get()) {
            if lease.generation == token.generation {
                lease.uncount(&mut self.held);
                lease.holder = NOBODY;
            }
        }
    }

    /// Overwrites the fencing generation of the live lease at `offset` to `generation` — GATED on the
    /// lease still carrying the caller's own claim generation `from` — returning whether the reseal was
    /// applied (#546 batched Tier-W delivery, gated per #1168). Every record in one zero-copy
    /// `DeliverBatch` shares ONE generation so the reused batch frame (a single `generation` field,
    /// positional offsets) can carry them all: each record is first [`claim`]ed under its own distinct
    /// generation, then the whole contiguous run is resealed to the run's first generation.
    ///
    /// The SHARED generation is SOUND because fencing is PER-OFFSET — the lease map is keyed by offset
    /// and an ack's token is `(offset, generation)`, so a generation shared across DISTINCT offsets
    /// never collides (the offset disambiguates). Distinctness is only required ACROSS REDELIVERIES OF
    /// THE SAME OFFSET, and that still holds: `next_generation` already sits strictly ABOVE every value
    /// in the resealed run (each was drawn by [`claim`] below it), so any future redelivery of a
    /// resealed offset draws a strictly-greater generation and FENCES the stale shared-generation ack.
    /// At-least-once and no-double-ack are therefore preserved per record exactly as with distinct
    /// generations.
    ///
    /// The `from` GATE (#1168) makes the reseal safe against a mid-drain reclaim: between the caller
    /// STAGING a run (claiming each record) and FLUSHING it (resealing here), a COMPETING consumer may
    /// reclaim an already-expired staged offset, drawing a strictly-greater generation (reachable only
    /// under a pathological near-zero visibility window — a drain pass is sub-millisecond, visibility
    /// is normally seconds). An ungated overwrite would clobber that competitor's generation back down,
    /// FENCING its legitimate ack and forcing a spurious extra redelivery. Generations are never
    /// reused, so a current generation equal to `from` PROVES the caller's own claim is still the live
    /// lease; anything else (a competitor's newer claim, or no live lease at all — concurrently acked
    /// or freed) is a no-op returning `false`, leaving the current owner's fence intact.
    pub fn reseal_from_to(&mut self, offset: Offset, from: u64, generation: u64) -> bool {
        match self.leases.get_mut(&offset.get()) {
            Some(lease) if lease.generation == from => {
                lease.generation = generation;
                true
            }
            _ => false,
        }
    }

    /// Whether `offset` could be claimed at monotonic time `now`: it is free (no lease) or its
    /// current lease has expired (`now` is at or past the deadline), so the next [`claim`] would
    /// grant it rather than return [`Claim::InFlight`]. A non-mutating peek, unlike [`claim`]: the
    /// `key_shared` router (#64) consults the record's key to decide routing BEFORE committing a
    /// claim, so it needs to know an offset is claimable without consuming a generation on an
    /// offset it then declines to deliver.
    ///
    /// [`claim`]: LeaseTable::claim
    #[must_use]
    pub fn is_claimable(&self, offset: Offset, now: u64) -> bool {
        // Claimable unless a lease exists whose visibility window has NOT yet elapsed. Written as a
        // negated `matches!` (rather than `map_or(true, ..)` / the 1.82-only `is_none_or`) to stay
        // MSRV-1.78 clean without tripping a newer clippy's map-or-to-is-none-or suggestion.
        !matches!(self.leases.get(&offset.get()), Some(lease) if now < lease.deadline)
    }

    /// Acks the lease named by `token`, removing the message from the in-flight set. A
    /// token whose generation no longer matches (already acked, or redelivered) is
    /// fenced.
    pub fn ack(&mut self, token: &LeaseToken) -> AckOutcome {
        let off = token.offset.get();
        match self.leases.get_mut(&off) {
            Some(lease) if lease.generation == token.generation => {
                lease.uncount(&mut self.held);
                self.running.remove(&(lease.deadline, off));
                self.leases.remove(&off);
                AckOutcome::Acked
            }
            _ => AckOutcome::Fenced,
        }
    }

    /// Extends the lease named by `token` by one visibility window from `now`, clamped to
    /// the hard cap from the attempt start. A stale token is fenced; a lease already at
    /// its cap returns [`ExtendOutcome::CapReached`].
    pub fn extend(&mut self, token: &LeaseToken, now: u64) -> ExtendOutcome {
        let off = token.offset.get();
        let visibility = self.config.visibility_nanos;
        let cap_nanos = self.config.hard_cap_nanos;
        match self.leases.get_mut(&off) {
            Some(lease) if lease.generation == token.generation => {
                let cap = lease.attempt_start.saturating_add(cap_nanos);
                if now >= cap {
                    ExtendOutcome::CapReached
                } else {
                    let deadline = now.saturating_add(visibility).min(cap);
                    lease.run_until(deadline, off, &mut self.running);
                    lease.count(&mut self.held);
                    ExtendOutcome::Extended(deadline)
                }
            }
            _ => ExtendOutcome::Fenced,
        }
    }

    /// The delivery count (attempt number, 1 for the first delivery) of the lease named by
    /// `token`, if the token still owns it. The server indexes the nack backoff schedule by
    /// this attempt number.
    #[must_use]
    pub fn deliveries(&self, token: &LeaseToken) -> Option<u32> {
        self.leases
            .get(&token.offset.get())
            .filter(|lease| lease.generation == token.generation)
            .map(|lease| lease.deliveries)
    }

    /// Nacks the lease named by `token`: requeues the message for redelivery at `now` plus
    /// `delay_nanos`. The nacking holder is fenced with a fresh generation (so a later ack of
    /// the same token is rejected, which prevents a nack-then-ack from committing an
    /// unprocessed message), and the delivery count is kept so the next claim escalates it for
    /// the `MaxDeliver` decision. A stale token is a no-op.
    ///
    /// `delay_nanos` is a retry backoff, not an in-attempt visibility extension, so unlike
    /// `claim` and `extend` it is intentionally not clamped to the per-attempt hard cap: a
    /// nack ends the current attempt and schedules the next, which may legitimately fall
    /// further out than the visibility cap of a single attempt allows.
    pub fn nack(&mut self, token: &LeaseToken, now: u64, delay_nanos: u64) -> NackOutcome {
        let off = token.offset.get();
        // Confirm the token owns the current lease before consuming a generation.
        match self.leases.get(&off) {
            Some(lease) if lease.generation == token.generation => {}
            _ => return NackOutcome::Fenced,
        }
        let generation = self.next_generation;
        // Refuse rather than reuse a generation, exactly as `claim` does, so fencing holds.
        let Some(next_generation) = generation.checked_add(1) else {
            return NackOutcome::Exhausted;
        };
        self.next_generation = next_generation;
        let deadline = now.saturating_add(delay_nanos);
        if let Some(lease) = self.leases.get_mut(&off) {
            lease.uncount(&mut self.held);
            lease.holder = NOBODY;
            lease.generation = generation;
            lease.run_until(deadline, off, &mut self.running);
        }
        NackOutcome::Requeued { deadline }
    }

    /// The delivery count (attempt number) of the lease at `offset` IF the next [`claim`] at `now`
    /// would be a REDELIVERY, else `None` (#402). A redelivery is what a claim produces when an
    /// existing lease has EXPIRED (its deadline is at or before `now`): the message was already
    /// delivered `deliveries` times and the next claim would be attempt `deliveries + 1`. Returns
    /// `None` for an offset with no lease (a FIRST delivery, never a redelivery to throttle) or one
    /// whose lease is still active (it is in-flight, not reclaimable). Used by the broker to decide
    /// whether to consult the retry budget BEFORE claiming, so a throttled redelivery is DEFERRED via
    /// [`defer_redelivery`] without consuming a generation or bumping the attempt count.
    ///
    /// [`claim`]: LeaseTable::claim
    /// [`defer_redelivery`]: LeaseTable::defer_redelivery
    #[must_use]
    pub fn pending_redelivery_attempt(&self, offset: Offset, now: u64) -> Option<u32> {
        match self.leases.get(&offset.get()) {
            Some(lease) if now >= lease.deadline => Some(lease.deliveries),
            _ => None,
        }
    }

    /// DEFERS a redelivery by re-arming an EXPIRED lease's deadline to `now + delay_nanos`, WITHOUT
    /// bumping the delivery count or the generation (#402): the retry-throttle SPACES OUT a redelivery
    /// storm rather than dropping any message, so an at-least-once message still redelivers later. It
    /// is a no-op (returns `false`) unless a lease at `offset` exists AND is expired at `now` (only an
    /// expired, reclaimable lease is a redelivery candidate); an active lease is left untouched. Unlike
    /// [`nack`], it does NOT consume a generation (no holder is being fenced: the prior attempt already
    /// expired) and does NOT change the attempt count, so the message's `MaxDeliver` budget is
    /// unaffected and only genuine deliveries count toward it. Its last holder can still settle it, but it
    /// does not count for this consumer any more ([`LeaseTable::held_by`]). The deadline is NOT clamped to the
    /// per-attempt hard cap (like [`nack`], a deferral schedules the NEXT attempt, which may fall
    /// further out than one visibility window).
    ///
    /// [`nack`]: LeaseTable::nack
    pub fn defer_redelivery(&mut self, offset: Offset, now: u64, delay_nanos: u64) -> bool {
        let offset = offset.get();
        match self.leases.get_mut(&offset) {
            Some(lease) if now >= lease.deadline => {
                let deadline = now.saturating_add(delay_nanos);
                lease.uncount(&mut self.held);
                lease.run_until(deadline, offset, &mut self.running);
                true
            }
            _ => false,
        }
    }

    /// Shifts every live lease's clock forward by `delta` nanoseconds — BOTH the deadline and the
    /// attempt start — the consumer-pause resume seam (#771): a paused group's lease clock is
    /// STOPPED for the paused span, so on resume each in-flight lease keeps exactly the remaining
    /// visibility it had when the pause began (a lease with 10 s left before a 60 s pause has 10 s
    /// left after it, not an instant expiry). Shifting `attempt_start` alongside the deadline also
    /// stops the per-attempt HARD-CAP clock (`extend` clamps to `attempt_start + hard_cap`), so a
    /// post-resume `progress` extends against the same in-attempt budget it had unpaused, and the
    /// `deadline <= attempt_start + hard_cap` invariant is preserved unchanged. Saturating, so a
    /// pathological delta can never wrap a deadline backwards. Generations, delivery counts, and
    /// the carried attempt set are untouched (a pause is not a delivery event).
    pub fn shift_deadlines(&mut self, delta: u64) {
        for lease in self.leases.values_mut() {
            lease.deadline = lease.deadline.saturating_add(delta);
            lease.attempt_start = lease.attempt_start.saturating_add(delta);
        }
        let running = std::mem::take(&mut self.running).into_iter();
        let shifted = running.map(|(deadline, offset)| (deadline.saturating_add(delta), offset));
        self.running = shifted.collect();
    }

    /// A message whose lease is over at `now` (its deadline is at or before `now`), so that it can be claimed again. It does
    /// not count for its holder any more ([`LeaseTable::held_by`]). Each one is returned only once, unless its lease gets a
    /// new deadline. `None` if there is no other one.
    pub fn take_expired(&mut self, now: u64) -> Option<Offset> {
        let &(deadline, offset) = self.running.first()?;
        if now < deadline {
            return None;
        }
        self.running.pop_first();
        if let Some(lease) = self.leases.get_mut(&offset) {
            lease.uncount(&mut self.held);
        }
        Some(Offset::new(offset))
    }

    /// When the next message can be claimed again because its lease is over: the first deadline of the messages that
    /// [`LeaseTable::take_expired`] has not returned.
    #[must_use]
    pub fn first_deadline(&self) -> Option<u64> {
        self.running.first().map(|&(deadline, _)| deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn off(n: u64) -> Offset {
        Offset::new(n)
    }

    fn cfg() -> LeaseConfig {
        // 30 ns visibility, 100 ns hard cap, so tests can advance time in small integers.
        LeaseConfig {
            visibility_nanos: 30,
            hard_cap_nanos: 100,
        }
    }

    fn token(claim: Claim) -> LeaseToken {
        match claim {
            Claim::Granted { token, .. } => token,
            other => panic!("expected a grant, got {other:?}"),
        }
    }

    /// The offsets of all leases that are over at `now`, in order.
    fn expired(table: &LeaseTable, now: u64) -> Vec<Offset> {
        let mut table = table.clone();
        let mut offsets: Vec<_> = std::iter::from_fn(|| table.take_expired(now)).collect();
        offsets.sort();
        offsets
    }

    #[test]
    fn a_nack_requeues_and_fences_the_holder() {
        let mut t = LeaseTable::new(cfg());
        let tok0 = token(t.claim(off(0), 0));
        // Nack at now=10 with a 5 ns delay: requeued to deadline 15.
        match t.nack(&tok0, 10, 5) {
            NackOutcome::Requeued { deadline } => assert_eq!(deadline, 15),
            other => panic!("expected Requeued, got {other:?}"),
        }
        // The nacking holder is fenced: its token can no longer ack.
        assert_eq!(t.ack(&tok0), AckOutcome::Fenced);
        // Reclaimable at the deadline; redelivery bumps the generation and the delivery count.
        assert_eq!(expired(&t, 15), vec![off(0)]);
        match t.claim(off(0), 15) {
            Claim::Granted {
                token: tok1,
                deliveries,
            } => {
                assert_eq!(deliveries, 2, "redelivery escalates the delivery count");
                assert_ne!(tok1.generation, tok0.generation);
            }
            other => panic!("expected Granted, got {other:?}"),
        }
    }

    #[test]
    fn reseal_from_to_shares_one_generation_yet_keeps_per_offset_fencing() {
        // #546 batched Tier-W: a contiguous run is claimed under DISTINCT generations, then resealed to
        // ONE shared generation so the reused `DeliverBatch` frame (a single generation, positional
        // offsets) can carry them. This must stay SOUND: (a) an ack of ANY offset under the shared
        // generation succeeds, (b) fencing is still PER-OFFSET — a redelivery of one offset draws a fresh
        // generation that fences the stale shared-generation ack, and the OTHER offsets are untouched.
        let mut t = LeaseTable::new(cfg());
        let a = token(t.claim(off(0), 0));
        let b = token(t.claim(off(1), 0));
        let c = token(t.claim(off(2), 0));
        assert!(
            a.generation != b.generation && b.generation != c.generation,
            "distinct at claim"
        );
        // Reseal the whole run to the FIRST claim's generation, each gated on its own claim generation
        // (#1168): the caller still holds every staged lease, so every reseal applies.
        let shared = a.generation;
        assert!(t.reseal_from_to(off(0), a.generation, shared));
        assert!(t.reseal_from_to(off(1), b.generation, shared));
        assert!(t.reseal_from_to(off(2), c.generation, shared));
        // Every offset now acks under the shared generation (a batch is N independent leases).
        let shared_tok = |o| LeaseToken {
            offset: off(o),
            generation: shared,
        };
        assert_eq!(
            t.ack(&shared_tok(1)),
            AckOutcome::Acked,
            "offset 1 acks under the shared gen"
        );
        // Acking offset 1 did NOT touch 0 or 2: they are still leased under the shared generation.
        assert_eq!(t.deliveries(&shared_tok(0)), Some(1));
        assert_eq!(t.deliveries(&shared_tok(2)), Some(1));
        // Ack offset 0 too, leaving only offset 2 in flight.
        assert_eq!(
            t.ack(&shared_tok(0)),
            AckOutcome::Acked,
            "offset 0 acks under the shared gen"
        );
        // Offset 2's lease expires and is redelivered: the redelivery draws a generation ABOVE the
        // shared one, so the stale shared-generation ack of offset 2 is now FENCED — no double-commit.
        assert_eq!(expired(&t, 30), vec![off(2)]);
        let c2 = token(t.claim(off(2), 30));
        assert!(
            c2.generation > shared,
            "the redelivery generation is strictly above the shared one"
        );
        assert_eq!(
            t.ack(&shared_tok(2)),
            AckOutcome::Fenced,
            "the stale shared-gen ack is fenced"
        );
        assert_eq!(
            t.ack(&c2),
            AckOutcome::Acked,
            "only the fresh token commits the redelivery"
        );
        // Reseal is a no-op for an offset with no live lease (returns false).
        assert!(!t.reseal_from_to(off(99), shared, shared));
    }

    #[test]
    fn reseal_from_to_refuses_to_clobber_a_competitors_reclaim() {
        // THE #1168 GATE: a staged lease expires and a COMPETITOR reclaims the offset (drawing a
        // strictly-greater generation) BEFORE the staging session's flush reseals the run. The gated
        // reseal must be REFUSED — the competitor's generation survives, so ITS ack still lands and the
        // stale stager's shared-generation ack is the one fenced. An ungated overwrite would invert
        // that: it would fence the competitor's legitimate ack and force a spurious extra redelivery.
        let mut t = LeaseTable::new(cfg());
        let staged = token(t.claim(off(0), 0));
        // The pathological near-zero visibility window: the staged lease expires mid-drain and a
        // competitor reclaims it.
        assert_eq!(expired(&t, 30), vec![off(0)]);
        let competitor = token(t.claim(off(0), 30));
        assert!(
            competitor.generation > staged.generation,
            "a reclaim draws a strictly-greater generation"
        );
        // The stager's flush-time reseal (gated on ITS OWN staged generation) is refused.
        assert!(
            !t.reseal_from_to(off(0), staged.generation, staged.generation),
            "the gate refuses an offset whose lease the caller no longer holds"
        );
        // The competitor's fence is intact: its ack commits, the stale staged token is fenced.
        assert_eq!(
            t.ack(&staged),
            AckOutcome::Fenced,
            "the stale staged-generation ack is fenced"
        );
        assert_eq!(
            t.ack(&competitor),
            AckOutcome::Acked,
            "the competitor's legitimate ack is NOT fenced"
        );
    }

    #[test]
    fn a_stale_nack_is_fenced() {
        let mut t = LeaseTable::new(cfg());
        let tok0 = token(t.claim(off(0), 0));
        // Redeliver by re-claiming after expiry, so tok0 is now stale.
        let _ = t.claim(off(0), 1000);
        assert_eq!(t.nack(&tok0, 1000, 0), NackOutcome::Fenced);
    }

    #[test]
    fn redeliveries_since_flush_counts_regrants_and_carried_resumes_not_first_deliveries() {
        // First deliveries (attempt 1) are the hot path and must NEVER mark the attempt
        // snapshot dirty (#547): no per-delivery flush pressure.
        let mut t = LeaseTable::new(cfg());
        assert_eq!(t.redeliveries_since_flush(), 0);
        t.claim(off(0), 0);
        t.claim(off(1), 0);
        assert_eq!(
            t.redeliveries_since_flush(),
            0,
            "attempt-1 grants are not redeliveries"
        );
        // An expired lease's re-claim IS a redelivery (attempt 2): counts once per grant.
        t.claim(off(0), 40);
        assert_eq!(t.redeliveries_since_flush(), 1);
        t.claim(off(0), 80);
        assert_eq!(t.redeliveries_since_flush(), 2);
        // The flush note resets the dirtiness; subsequent redeliveries count from zero again.
        t.note_attempts_flushed();
        assert_eq!(t.redeliveries_since_flush(), 0);
        t.claim(off(1), 40);
        assert_eq!(t.redeliveries_since_flush(), 1);
    }

    #[test]
    fn a_carried_resume_is_a_redelivery_for_the_flush_trigger() {
        // A post-restart first claim that RESUMES a carried count is a redelivery (the message
        // was delivered before the crash), so it must mark the snapshot dirty: without this, a
        // resumed poison's count would only re-persist on a cursor advance it never causes, and
        // a second crash would regress it to the pre-restart floor (#547).
        let mut t = LeaseTable::new(cfg());
        t.resume_attempts(vec![(0, 3)]);
        match t.claim(off(0), 0) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 4, "resumed 3 + 1"),
            other => panic!("expected a grant, got {other:?}"),
        }
        assert_eq!(
            t.redeliveries_since_flush(),
            1,
            "the carried resume marks the snapshot dirty"
        );
        // A genuinely fresh first claim alongside it still does not count.
        t.claim(off(1), 0);
        assert_eq!(t.redeliveries_since_flush(), 1);
    }

    #[test]
    fn pending_redelivery_attempt_only_for_an_expired_lease() {
        // The retry-throttle seam (#402): a redelivery candidate is an offset with an EXPIRED lease.
        let mut t = LeaseTable::new(cfg());
        // No lease yet: not a redelivery (a first claim, never throttled).
        assert_eq!(t.pending_redelivery_attempt(off(0), 0), None);
        let _tok0 = token(t.claim(off(0), 0));
        // Active lease (now < deadline 30): in-flight, not reclaimable, so not a redelivery candidate.
        assert_eq!(t.pending_redelivery_attempt(off(0), 10), None);
        // Past the deadline: the next claim would be attempt 2 (a redelivery), reporting the prior
        // attempt count (1).
        assert_eq!(t.pending_redelivery_attempt(off(0), 30), Some(1));
        assert_eq!(t.pending_redelivery_attempt(off(0), 1000), Some(1));
    }

    #[test]
    fn defer_redelivery_spaces_out_without_bumping_the_attempt_or_generation() {
        // THE no-data-loss core (#402): a deferral re-arms the deadline of an expired lease WITHOUT
        // bumping the delivery count or the generation, so the message redelivers LATER (spaced out)
        // and still counts only genuine deliveries toward MaxDeliver.
        let mut t = LeaseTable::new(cfg());
        let tok0 = token(t.claim(off(0), 0));
        // Expired at now=30. Defer by 100 ns: the deadline moves to 130, no claim consumed.
        assert!(
            t.defer_redelivery(off(0), 30, 100),
            "an expired lease defers"
        );
        // Not reclaimable until the deferred deadline; the original token is NOT fenced (no generation
        // was consumed), so the still-working holder could even ack it.
        assert_eq!(expired(&t, 30), Vec::<Offset>::new(), "deferred past now");
        assert_eq!(expired(&t, 129), Vec::<Offset>::new());
        assert_eq!(
            expired(&t, 130),
            vec![off(0)],
            "reclaimable at the deferred deadline"
        );
        // The delivery count was NOT bumped by the deferral: the next claim is attempt 2, exactly as
        // if the deferral had never happened (a deferral is not a delivery).
        match t.claim(off(0), 130) {
            Claim::Granted {
                token: tok1,
                deliveries,
            } => {
                assert_eq!(deliveries, 2, "the deferral did not count as a delivery");
                assert_ne!(tok1.generation, tok0.generation, "the claim still fences");
            }
            other => panic!("expected Granted, got {other:?}"),
        }
    }

    #[test]
    fn defer_redelivery_is_a_no_op_on_an_active_or_absent_lease() {
        // A deferral only touches an EXPIRED lease: an active lease (mid-attempt) and an absent offset
        // are left untouched, so the throttle never disturbs an in-flight delivery or a first claim.
        let mut t = LeaseTable::new(cfg());
        assert!(!t.defer_redelivery(off(0), 0, 100), "no lease: no-op");
        token(t.claim(off(0), 0));
        assert!(!t.defer_redelivery(off(0), 10, 100), "active lease: no-op");
        // The active lease still expires on its ORIGINAL schedule (deadline 30), untouched.
        assert_eq!(expired(&t, 29), Vec::<Offset>::new());
        assert_eq!(expired(&t, 30), vec![off(0)]);
    }

    #[test]
    fn deliveries_reports_the_attempt_for_a_live_token() {
        let mut t = LeaseTable::new(cfg());
        let tok0 = token(t.claim(off(0), 0));
        assert_eq!(t.deliveries(&tok0), Some(1));
        // Redeliver after expiry: attempt 2 under a fresh token; the old token is stale.
        let tok1 = token(t.claim(off(0), 1000));
        assert_eq!(t.deliveries(&tok1), Some(2));
        assert_eq!(t.deliveries(&tok0), None, "stale token has no live attempt");
        t.ack(&tok1);
        assert_eq!(t.deliveries(&tok1), None, "no lease after ack");
    }

    #[test]
    fn an_immediate_nack_is_reclaimable_at_once() {
        let mut t = LeaseTable::new(cfg());
        let tok0 = token(t.claim(off(0), 5));
        // delay 0: deadline becomes now, so it is expired immediately.
        assert_eq!(t.nack(&tok0, 5, 0), NackOutcome::Requeued { deadline: 5 });
        assert_eq!(expired(&t, 5), vec![off(0)]);
    }

    #[test]
    fn first_claim_grants_and_a_re_claim_while_active_is_in_flight() {
        let mut t = LeaseTable::new(cfg());
        let c = t.claim(off(7), 0);
        assert_eq!(
            c,
            Claim::Granted {
                token: LeaseToken {
                    offset: off(7),
                    generation: 0
                },
                deliveries: 1
            }
        );
        assert_eq!(t.in_flight(), 1);
        // Still within the visibility window: not deliverable to anyone else.
        assert_eq!(t.claim(off(7), 10), Claim::InFlight);
    }

    #[test]
    fn an_expired_lease_is_redelivered_with_a_new_generation_and_delivery_count() {
        let mut t = LeaseTable::new(cfg());
        let first = token(t.claim(off(7), 0));
        // Past the 30 ns visibility window.
        let second = t.claim(off(7), 40);
        assert_eq!(
            second,
            Claim::Granted {
                token: LeaseToken {
                    offset: off(7),
                    generation: 1
                },
                deliveries: 2
            }
        );
        assert_ne!(token(second).generation, first.generation);
    }

    /// Leases the message at `offset` to `member`.
    fn deliver(table: &mut LeaseTable, member: MemberId, offset: u64, now: u64) -> LeaseToken {
        let token = token(table.claim(off(offset), now));
        // So the size says which message it is.
        table.mark_delivered(member, off(offset), 1 << offset);
        token
    }

    /// Checks which messages count for `member`.
    fn assert_holds(table: &LeaseTable, member: MemberId, offsets: &[u64]) {
        let expected = Held {
            messages: u32::try_from(offsets.len()).unwrap(),
            bytes: offsets.iter().map(|offset| 1 << offset).sum(),
        };
        assert_eq!(table.held_by(member), expected);
        let is_known = table.held.contains_key(&member);
        assert_eq!(
            is_known,
            !offsets.is_empty(),
            "it is only known if it holds something"
        );
    }

    #[test]
    fn a_consumer_holds_what_it_got_until_somebody_else_gets_it() {
        let [a, b] = [1, 2].map(MemberId::new);
        let mut t = LeaseTable::new(cfg());
        let first = token(t.claim(off(7), 0));
        assert!(!t.holds(a, &first), "nobody has got it yet");
        t.mark_delivered(a, off(7), 10);
        assert_eq!([a, b].map(|member| t.holds(member, &first)), [true, false]);
        assert_eq!(t.take_expired(30), Some(off(7)));
        assert!(t.holds(a, &first), "nobody else wants it yet");

        let second = token(t.claim(off(7), 40));
        assert!(!t.holds(a, &second), "this delivery is not for it");
        t.mark_delivered(b, off(7), 10);
        assert_eq!([a, b].map(|member| t.holds(member, &first)), [false; 2]);
        assert_eq!([a, b].map(|member| t.holds(member, &second)), [false, true]);
        assert!(matches!(
            t.nack(&second, 50, 0),
            NackOutcome::Requeued { .. }
        ));
        assert!(!t.holds(b, &second), "it has given the message back");
        let generation = second.generation + 1;
        let guessed = LeaseToken {
            generation,
            ..second
        };
        assert!(t.deliveries(&guessed).is_some() && !t.holds(b, &guessed));
        let third = deliver(&mut t, b, 7, 50);
        assert_eq!(t.ack(&third), AckOutcome::Acked);
        assert!(!t.holds(b, &third));
    }

    #[test]
    fn a_message_counts_for_its_consumer_as_long_as_it_has_time_for_it() {
        let [a, b] = [1, 2].map(MemberId::new);
        let mut t = LeaseTable::new(cfg());
        let tokens = [0, 1, 2, 3, 4, 5].map(|offset| deliver(&mut t, a, offset, offset));
        deliver(&mut t, b, 6, 6);
        assert_holds(&t, a, &[0, 1, 2, 3, 4, 5]);

        assert_eq!(t.ack(&tokens[5]), AckOutcome::Acked);
        assert_eq!(t.ack(&tokens[5]), AckOutcome::Fenced);
        assert_holds(&t, a, &[0, 1, 2, 3, 4]);
        t.nack(&tokens[4], 10, 0);
        t.nack(&tokens[4], 10, 0);
        assert_holds(&t, a, &[0, 1, 2, 3]);
        assert!(t.forget_range(off(3), off(5)));
        assert_holds(&t, a, &[0, 1, 2]);

        // The time is over for two of them, but it notices only one.
        assert_eq!(t.take_expired(31), Some(off(0)));
        assert_holds(&t, a, &[1, 2]);
        deliver(&mut t, b, 0, 31);
        assert_holds(&t, a, &[1, 2]);
        deliver(&mut t, b, 1, 31);
        assert_holds(&t, a, &[2]);
        assert_holds(&t, b, &[0, 1, 6]);
        assert!(t.defer_redelivery(off(2), 32, 50));
        assert_holds(&t, a, &[]);
        assert!(t.holds(a, &tokens[2]));
        assert!(!t.is_claimable(off(2), 32), "it is not free either");

        // It can still ask for more time.
        assert_eq!(t.extend(&tokens[2], 40), ExtendOutcome::Extended(70));
        assert_eq!(t.extend(&tokens[2], 41), ExtendOutcome::Extended(71));
        assert_holds(&t, a, &[2]);
        assert!(t.reseal_from_to(off(2), tokens[2].generation, tokens[0].generation));
        t.shift_deadlines(1000);
        assert_holds(&t, a, &[2]);
        assert_eq!(std::iter::from_fn(|| t.take_expired(2000)).count(), 4);
        assert_holds(&t, a, &[]);
        assert_holds(&t, b, &[]);
    }

    #[test]
    fn a_message_without_a_consumer_counts_for_nobody() {
        let mut t = LeaseTable::new(cfg());
        let first = token(t.claim(off(0), 0));
        assert!(matches!(t.extend(&first, 1), ExtendOutcome::Extended(_)));
        t.mark_delivered(MemberId::default(), off(1), 1);
        assert_eq!(t.held, BTreeMap::new());
    }

    #[test]
    fn a_message_counts_for_the_last_consumer_that_it_went_to() {
        let [a, b] = [1, 2].map(MemberId::new);
        let mut t = LeaseTable::new(cfg());
        let token = deliver(&mut t, a, 0, 0);
        t.mark_delivered(b, off(0), 1);
        assert_eq!([a, b].map(|member| t.holds(member, &token)), [false, true]);
        assert_holds(&t, a, &[]);
        assert_holds(&t, b, &[0]);
    }

    #[test]
    fn a_message_that_does_not_reach_its_consumer_counts_for_nobody() {
        let [a, b] = [1, 2].map(MemberId::new);
        let mut t = LeaseTable::new(cfg());
        let [first, second] = [0, 1].map(|offset| deliver(&mut t, a, offset, 0));
        t.mark_undelivered(&first);
        assert!(!t.holds(a, &first));
        assert_holds(&t, a, &[1]);
        assert!(!t.is_claimable(off(0), 29), "it still has to wait");
        // This one has reached somebody else since.
        let third = deliver(&mut t, b, 1, 30);
        t.mark_undelivered(&second);
        assert!(t.holds(b, &third));
        assert_holds(&t, b, &[1]);
    }

    #[test]
    fn no_size_is_too_large_to_count() {
        let mut t = LeaseTable::new(cfg());
        let largest = u64::from(Lease::COUNTS - 1);
        for (offset, bytes) in [(0, 0), (1, usize::MAX), (2, 1 << 31), (3, (1 << 31) - 1)] {
            token(t.claim(off(offset), 0));
            t.mark_delivered(MemberId::default(), off(offset), bytes);
        }
        let held = t.held_by(MemberId::default());
        assert_eq!((held.messages, held.bytes), (4, 3 * largest));
    }

    #[test]
    fn is_claimable_is_a_non_mutating_peek_of_claim() {
        // The key_shared router (#64) peeks claimability before reading a record's key, so
        // is_claimable must agree with what claim WOULD do, and must not consume a generation.
        let mut t = LeaseTable::new(cfg()); // visibility 30 -> deadline 30
        assert!(t.is_claimable(off(7), 0), "a free offset is claimable");
        let _ = t.claim(off(7), 0);
        assert!(
            !t.is_claimable(off(7), 10),
            "an active lease is not claimable"
        );
        assert!(!t.is_claimable(off(7), 29), "still within the window");
        assert!(
            t.is_claimable(off(7), 30),
            "claimable exactly at the deadline (claim would redeliver)"
        );
        // The peek did not mutate: the generation a real claim now gets is still 1, not bumped.
        match t.claim(off(7), 30) {
            Claim::Granted { token, deliveries } => {
                assert_eq!(token.generation, 1, "peeking never consumed a generation");
                assert_eq!(deliveries, 2);
            }
            other => panic!("expected a redelivery, got {other:?}"),
        }
    }

    #[test]
    fn ack_removes_the_lease_and_a_second_ack_is_fenced() {
        let mut t = LeaseTable::new(cfg());
        let tok = token(t.claim(off(7), 0));
        assert_eq!(t.ack(&tok), AckOutcome::Acked);
        assert_eq!(t.in_flight(), 0);
        assert_eq!(t.ack(&tok), AckOutcome::Fenced);
    }

    #[test]
    fn a_late_ack_after_redelivery_is_fenced_no_double_ack() {
        let mut t = LeaseTable::new(cfg());
        let original = token(t.claim(off(7), 0)); // member A, generation 0
        let redelivered = t.claim(off(7), 40); // member B, generation 1
                                               // A comes back and acks with its stale token: rejected.
        assert_eq!(t.ack(&original), AckOutcome::Fenced);
        // B's current token acks for real.
        assert_eq!(t.ack(&token(redelivered)), AckOutcome::Acked);
    }

    #[test]
    fn a_range_of_messages_is_forgotten() {
        let mut t = LeaseTable::new(cfg());
        // Delivered before a restart, and some of them again since.
        t.resume_attempts([(1, 4), (2, 4), (5, 4), (6, 4)]);
        let first = token(t.claim(off(1), 0));
        let third = token(t.claim(off(3), 0));
        let last = token(t.claim(off(6), 0));
        assert!(!t.forget_range(off(3), off(3)));
        assert!(!t.forget_range(off(3), off(1)));
        assert!(!t.forget_range(off(4), off(5)), "there is nothing about 4");
        assert_eq!(
            t.all_attempt_counts(),
            [(1, 5), (2, 4), (3, 1), (5, 4), (6, 5)]
        );

        assert!(t.forget_range(off(2), off(6)));
        assert_eq!(t.all_attempt_counts(), [(1, 5), (6, 5)]);
        assert_eq!(expired(&t, 30), [off(1), off(6)]);
        assert_eq!(t.ack(&third), AckOutcome::Fenced);
        assert_eq!(t.ack(&first), AckOutcome::Acked);
        assert_eq!(t.ack(&last), AckOutcome::Acked);

        // Also if there is only a count.
        t.resume_attempts([(2, 4)]);
        assert!(t.forget_range(off(2), off(3)));
        assert_eq!(t.all_attempt_counts(), []);
    }

    #[test]
    fn the_first_message_that_is_still_held() {
        let mut t = LeaseTable::new(cfg());
        for (offset, now) in [(1, 0), (3, 10), (5, 20)] {
            token(t.claim(off(offset), now));
        }
        let held = |from, to, now| t.next_held(off(from), off(to), now).map(Offset::get);
        assert_eq!(held(0, 9, 29), Some(1));
        assert_eq!(held(0, 9, 30), Some(3), "the lease of 1 is over");
        assert_eq!(held(2, 5, 40), None, "the end does not count");
        assert_eq!(held(2, 6, 40), Some(5));
        assert_eq!(held(0, 9, 50), None);
        assert_eq!((held(3, 3, 0), held(3, 1, 0)), (None, None));
    }

    #[test]
    fn extend_defers_redelivery_but_never_past_the_hard_cap() {
        let mut t = LeaseTable::new(cfg());
        let tok = token(t.claim(off(7), 0)); // attempt_start 0, cap at 100
                                             // Extend at 20: new deadline 20 + 30 = 50.
        assert_eq!(t.extend(&tok, 20), ExtendOutcome::Extended(50));
        // Extend at 90: 90 + 30 = 120 would pass the cap, so it clamps to 100.
        assert_eq!(t.extend(&tok, 90), ExtendOutcome::Extended(100));
        // At or past the cap, no further extension.
        assert_eq!(t.extend(&tok, 100), ExtendOutcome::CapReached);
    }

    #[test]
    fn extend_with_a_stale_token_is_fenced() {
        let mut t = LeaseTable::new(cfg());
        let original = token(t.claim(off(7), 0));
        t.claim(off(7), 40); // redeliver, fencing `original`
        assert_eq!(t.extend(&original, 45), ExtendOutcome::Fenced);
    }

    #[test]
    fn expired_lists_only_past_deadline_leases_in_order() {
        let mut t = LeaseTable::new(cfg());
        t.claim(off(1), 0); // deadline 30
        t.claim(off(2), 100); // deadline 130
        t.claim(off(3), 0); // deadline 30
                            // At now=50: offsets 1 and 3 are expired, 2 is not.
        assert_eq!(expired(&t, 50), vec![off(1), off(3)]);
        assert_eq!(expired(&t, 0), Vec::<Offset>::new());
    }

    #[test]
    fn the_first_lease_to_end_is_known() {
        let mut t = LeaseTable::new(cfg());
        assert_eq!(t.first_deadline(), None);
        let [first, second] =
            [(1, 10), (2, 0)].map(|(offset, now)| token(t.claim(off(offset), now)));
        assert_eq!(t.first_deadline(), Some(30));
        t.extend(&second, 20);
        assert_eq!(t.first_deadline(), Some(40));
        t.nack(&second, 20, 5);
        assert_eq!(t.first_deadline(), Some(25));
        t.shift_deadlines(100);
        assert_eq!(t.first_deadline(), Some(125));
        assert_eq!(t.take_expired(125), Some(off(2)));
        assert_eq!(t.first_deadline(), Some(140));
        t.ack(&first);
        assert_eq!(t.first_deadline(), None, "the second one is over already");
    }

    #[test]
    fn a_message_has_a_holder_until_it_is_settled_or_goes_to_somebody_else() {
        let mut t = LeaseTable::new(cfg());
        let [a, b] = [1, 2].map(MemberId::new);
        assert_eq!(t.holder_of(off(0)), None);
        t.claim(off(0), 0);
        assert_eq!(t.holder_of(off(0)), None, "nobody has got it yet");
        t.mark_delivered(a, off(0), 1);
        assert_eq!(t.holder_of(off(0)), Some(a));
        assert_eq!(expired(&t, 30), [off(0)]);
        t.take_expired(30);
        assert_eq!(t.holder_of(off(0)), Some(a), "it can still settle it");
        let second = deliver(&mut t, b, 0, 30);
        assert_eq!(t.holder_of(off(0)), Some(b));
        t.nack(&second, 31, 0);
        assert_eq!(t.holder_of(off(0)), None);
        let third = deliver(&mut t, a, 0, 31);
        assert_eq!(t.holder_of(off(0)), Some(a));
        t.ack(&third);
        assert_eq!(t.holder_of(off(0)), None);
    }

    #[test]
    fn deliveries_increments_across_repeated_redeliveries() {
        let mut t = LeaseTable::new(cfg());
        let mut now = 0;
        for expected in 1..=4u32 {
            let c = t.claim(off(7), now);
            match c {
                Claim::Granted { deliveries, .. } => assert_eq!(deliveries, expected),
                other => panic!("should redeliver, got {other:?}"),
            }
            now += 40; // advance past each visibility window
        }
    }

    #[test]
    fn generation_exhaustion_refuses_to_grant_rather_than_reuse() {
        // At the generation ceiling, claim refuses instead of reusing a generation (which
        // would let a redelivery share the prior holder's token and double-ack).
        let mut t = LeaseTable::new(cfg());
        t.next_generation = u64::MAX;
        assert_eq!(t.claim(off(5), 0), Claim::Exhausted);
        assert_eq!(t.in_flight(), 0);
    }

    #[test]
    fn initial_grant_respects_the_hard_cap_even_when_visibility_is_larger() {
        let mut t = LeaseTable::new(LeaseConfig {
            visibility_nanos: 100,
            hard_cap_nanos: 30,
        });
        let tok = token(t.claim(off(7), 0));
        // The deadline is clamped to attempt_start + hard_cap = 30, not now + 100.
        assert!(expired(&t, 29).is_empty());
        assert_eq!(expired(&t, 30), vec![off(7)]);
        assert_eq!(t.extend(&tok, 10), ExtendOutcome::Extended(30));
        assert_eq!(t.extend(&tok, 30), ExtendOutcome::CapReached);
    }

    #[test]
    fn the_hard_cap_resets_per_delivery_attempt() {
        let mut t = LeaseTable::new(cfg()); // visibility 30, hard cap 100
        let tok1 = token(t.claim(off(7), 0)); // attempt 1: cap at 100
        assert_eq!(t.extend(&tok1, 90), ExtendOutcome::Extended(100));
        // Expire and redeliver at 200: attempt 2 gets a FRESH cap at 300.
        let tok2 = token(t.claim(off(7), 200));
        assert_eq!(t.extend(&tok2, 290), ExtendOutcome::Extended(300));
        assert_eq!(t.extend(&tok2, 300), ExtendOutcome::CapReached);
    }

    proptest! {
        /// Each lease is reported once when it is over, and again after it got a new deadline.
        #[test]
        fn every_lease_that_is_over_is_reported_once(
            steps in prop::collection::vec((0..8u8, 0u64..6, 0u64..50), 0..60),
        ) {
            let mut t = LeaseTable::new(cfg());
            let mut tokens = BTreeMap::new();
            let mut reported = BTreeSet::new();
            let mut now = 0;
            for (step, offset, time) in steps {
                now += time;
                let unknown = LeaseToken { offset: off(offset), generation: 0 };
                let token = tokens.get(&offset).copied().unwrap_or(unknown);
                let has_new_deadline = match step {
                    0 | 1 => match t.claim(off(offset), now) {
                        Claim::Granted { token, .. } => tokens.insert(offset, token) != Some(token),
                        _ => false,
                    },
                    2 => matches!(t.extend(&token, now), ExtendOutcome::Extended(_)),
                    3 => matches!(t.nack(&token, now, time), NackOutcome::Requeued { .. }),
                    4 => t.defer_redelivery(off(offset), now, time),
                    5 => t.ack(&token) == AckOutcome::Acked,
                    6 => t.forget_range(off(offset), off(offset + 2)),
                    _ => {
                        t.shift_deadlines(time);
                        now += time;
                        false
                    }
                };
                if has_new_deadline {
                    reported.remove(&offset);
                }
                reported.retain(|offset| t.leases.contains_key(offset));
                let running = |(&offset, lease): (&u64, &Lease)| (lease.deadline, offset);
                let is_reported = |(offset, _): &(&u64, &Lease)| reported.contains(offset);
                let expected = t.leases.iter().filter(|lease| !is_reported(lease)).map(running);
                prop_assert_eq!(&t.running, &expected.collect::<BTreeSet<_>>());
                if time % 2 == 0 {
                    while let Some(offset) = t.take_expired(now) {
                        prop_assert!(t.is_claimable(offset, now), "{} is not over", offset);
                        prop_assert!(reported.insert(offset.get()), "{} is reported again", offset);
                    }
                    let mut rest = t.running.iter();
                    prop_assert!(rest.all(|&(deadline, _)| now < deadline), "one is missing");
                }
            }
        }
    }

    #[test]
    fn leases_for_different_offsets_are_independent() {
        let mut t = LeaseTable::new(cfg());
        let a = token(t.claim(off(1), 0));
        let b = token(t.claim(off(2), 0));
        assert_ne!(a.generation, b.generation);
        assert_eq!(t.ack(&a), AckOutcome::Acked);
        assert_eq!(t.in_flight(), 1); // b untouched
        assert_eq!(t.claim(off(2), 5), Claim::InFlight);
        assert_eq!(t.ack(&b), AckOutcome::Acked);
        assert_eq!(t.in_flight(), 0);
    }

    #[test]
    fn a_lease_is_reclaimable_exactly_at_its_deadline() {
        let mut t = LeaseTable::new(cfg()); // visibility 30 -> deadline 30
        t.claim(off(7), 0);
        assert_eq!(t.claim(off(7), 29), Claim::InFlight);
        match t.claim(off(7), 30) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 2),
            other => panic!("at-deadline should redeliver, got {other:?}"),
        }
    }

    #[test]
    fn shift_deadlines_preserves_remaining_visibility_and_the_hard_cap_budget() {
        // #771: the pause-resume seam. A lease claimed at 0 (deadline 30) is paused at 10 for a
        // 1000 ns span; after the shift its remaining visibility is exactly the 20 ns it had left.
        let mut t = LeaseTable::new(cfg()); // visibility 30, hard cap 100
        let tok = token(t.claim(off(0), 0));
        t.shift_deadlines(1000);
        // Still held at the instant the pause would have expired it un-shifted...
        assert!(
            !t.is_claimable(off(0), 1005),
            "the paused span did not expire it"
        );
        assert!(
            !t.is_claimable(off(0), 1029),
            "remaining visibility preserved"
        );
        // ...and expires exactly when the ORIGINAL remaining 20 ns (from the pause point 10,
        // shifted to 1010) elapse: deadline 30 + 1000 = 1030.
        assert!(
            t.is_claimable(off(0), 1030),
            "expires after the shifted deadline"
        );
        // The hard-cap clock shifted too: the cap is now attempt_start (1000) + 100 = 1100, so an
        // extend at 1090 clamps to 1100 (the same in-attempt budget it had unpaused) and the cap
        // is reached at 1100, NOT at the pre-shift 100.
        assert_eq!(t.extend(&tok, 1029), ExtendOutcome::Extended(1059));
        assert_eq!(t.extend(&tok, 1090), ExtendOutcome::Extended(1100));
        assert_eq!(t.extend(&tok, 1100), ExtendOutcome::CapReached);
        // The token still owns the lease (no generation was consumed) and acks cleanly.
        assert_eq!(t.ack(&tok), AckOutcome::Acked);
    }

    #[test]
    fn shift_deadlines_touches_neither_counts_nor_carried_state() {
        // A shift is not a delivery: the attempt count, the redelivery-dirtiness counter, and the
        // carried set are all untouched, so pause/resume can never perturb MaxDeliver accounting.
        let mut t = LeaseTable::new(cfg());
        t.resume_attempts([(off(5).get(), 3)]);
        let tok = token(t.claim(off(0), 0));
        let dirty_before = t.redeliveries_since_flush();
        t.shift_deadlines(500);
        assert_eq!(t.deliveries(&tok), Some(1), "attempt count unchanged");
        assert_eq!(t.redeliveries_since_flush(), dirty_before);
        // The carried count is consumed by the NEXT claim exactly as before the shift.
        match t.claim(off(5), 0) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 4, "carried resume intact"),
            other => panic!("expected Granted, got {other:?}"),
        }
    }

    #[test]
    fn a_carried_attempt_count_resumes_the_delivery_count_across_a_restart() {
        // #358: a message delivered N-1 times before a restart resumes at attempt N, not 1, so a
        // fresh (restarted) table seeded with the carried count grants the next claim as N.
        let mut t = LeaseTable::new(cfg());
        // The message had been delivered 3 times before the crash.
        t.resume_attempts([(off(7).get(), 3)]);
        // The first claim after the restart is attempt 4 (the resumed count + 1), NOT 1.
        match t.claim(off(7), 0) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 4, "resumes at attempt 4"),
            other => panic!("expected Granted, got {other:?}"),
        }
        // A different, un-carried offset still starts at attempt 1.
        match t.claim(off(8), 0) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 1),
            other => panic!("expected Granted, got {other:?}"),
        }
        // The carried entry was consumed: a re-claim of 7 after expiry escalates from the live
        // lease (5), not from the carried value again.
        match t.claim(off(7), 1000) {
            Claim::Granted { deliveries, .. } => {
                assert_eq!(deliveries, 5, "escalates from the live lease");
            }
            other => panic!("expected Granted, got {other:?}"),
        }
    }

    #[test]
    fn attempt_counts_snapshots_the_live_leases_and_a_clean_ack_clears_it() {
        let mut t = LeaseTable::new(cfg());
        // Claim two offsets and redeliver one so its attempt count is 2.
        let _ = t.claim(off(1), 0);
        let tok2 = token(t.claim(off(2), 0));
        let _ = t.claim(off(2), 1000); // redeliver 2: now attempt 2 (tok2 is stale)
        let mut counts = t.attempt_counts();
        counts.sort_unstable();
        assert_eq!(counts, vec![(1, 1), (2, 2)]);
        // A clean ack of offset 1 removes its lease, so it drops out of the snapshot (the durable
        // count is cleared). tok2 is stale (offset 2 was redelivered), so re-fetch the live token.
        let live1 = LeaseToken {
            offset: off(1),
            generation: 0,
        };
        assert_eq!(t.ack(&live1), AckOutcome::Acked);
        let _ = tok2; // tok2 stays stale; we only assert offset 1 cleared.
        let counts = t.attempt_counts();
        assert_eq!(
            counts,
            vec![(2, 2)],
            "an acked offset clears its durable count"
        );
    }

    #[test]
    fn all_attempt_counts_unions_live_leases_with_carried_and_never_drops_a_carried_count() {
        // #565: the eviction-safe snapshot must include CARRIED (recovered-but-not-yet-re-claimed)
        // counts, not just live leases — else evicting a recovered-not-repolled poison would persist an
        // EMPTY snapshot and reset its delivery count, letting it escape MaxDeliver.
        let mut t = LeaseTable::new(cfg());
        // Two poison counts recovered from disk into `carried`, with NO live lease yet.
        t.resume_attempts([(off(0).get(), 4), (off(5).get(), 2)]);
        // The live-leases-only snapshot is EMPTY here — persisting IT would clobber the durable counts.
        assert!(
            t.attempt_counts().is_empty(),
            "no live lease yet — the clobber-risk state the eviction path must not persist blindly"
        );
        // The union snapshot preserves BOTH carried counts.
        let mut all = t.all_attempt_counts();
        all.sort_unstable();
        assert_eq!(all, vec![(0, 4), (5, 2)]);
        // Claim offset 0: it moves from `carried` to a live lease at deliveries = 4 + 1 = 5 (and its
        // carried entry is consumed). Offset 5 stays carried.
        match t.claim(off(0), 0) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 5),
            other => panic!("expected Granted, got {other:?}"),
        }
        // The union now reflects the live lease (offset 0 -> 5) AND the still-carried offset 5 -> 2.
        let mut all = t.all_attempt_counts();
        all.sort_unstable();
        assert_eq!(
            all,
            vec![(0, 5), (5, 2)],
            "leases ∪ carried: a claimed offset's live count and an un-claimed offset's carried count"
        );
    }

    #[test]
    fn resume_attempts_ignores_a_zero_carried_count() {
        // A zero carried attempt carries no information (a fresh delivery is attempt 1 anyway), so
        // it must not be seeded; the next claim is attempt 1, the unchanged pre-#358 behavior.
        let mut t = LeaseTable::new(cfg());
        t.resume_attempts([(off(7).get(), 0)]);
        match t.claim(off(7), 0) {
            Claim::Granted { deliveries, .. } => assert_eq!(deliveries, 1),
            other => panic!("expected Granted, got {other:?}"),
        }
    }

    proptest! {
        /// However many times a message is redelivered, only the most recently issued
        /// token can ack: every earlier token is fenced. This is the no-double-ack
        /// guarantee under arbitrary redelivery depth.
        #[test]
        fn only_the_latest_token_ever_acks(n in 1usize..8) {
            let mut t = LeaseTable::new(cfg());
            let mut tokens = Vec::new();
            let mut now = 0u64;
            for _ in 0..n {
                if let Claim::Granted { token, .. } = t.claim(off(7), now) {
                    tokens.push(token);
                }
                now += 1000; // far past visibility, so each claim is a redelivery
            }
            prop_assert_eq!(tokens.len(), n);
            // Every stale token is fenced and leaves the lease in place.
            let (last, stale) = tokens.split_last().unwrap();
            for tok in stale {
                prop_assert_eq!(t.ack(tok), AckOutcome::Fenced);
            }
            prop_assert_eq!(t.in_flight(), 1);
            // The latest token acks exactly once.
            prop_assert_eq!(t.ack(last), AckOutcome::Acked);
            prop_assert_eq!(t.ack(last), AckOutcome::Fenced);
            prop_assert_eq!(t.in_flight(), 0);
        }
    }
}
