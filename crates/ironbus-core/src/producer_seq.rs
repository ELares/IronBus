// SPDX-License-Identifier: MIT OR Apache-2.0
//! The Kafka-style idempotent producer: a `(producer_id, epoch, monotonic sequence)` that
//! deduplicates a RETRIED publish to exactly-once-append and survives a producer restart, a
//! broker restart, AND a long offline gap (V2-M8, #638/#639; KIP-98).
//!
//! ## Why this is distinct from the [`crate::dedup`] window
//!
//! The existing [`crate::dedup`] window is keyed on a producer-chosen `msg_id` and bounded by a
//! count AND a monotonic TIME window: an id republished after the window aged out reads FRESH and
//! is appended again (the documented, at-least-once fallback for an aged id). That is exactly the
//! NATS `Nats-Msg-Id` model — a time-bounded ring that silently lapses on a long gap. It is the
//! right primitive for content-keyed dedup, but it is NOT effectively-once across a long gap.
//!
//! This module is the EFFECTIVELY-ONCE primitive: a producer establishes a `(producer_id, epoch)`
//! identity and stamps each publish with a per-producer MONOTONIC `sequence`. The broker tracks
//! ONLY the LAST-ACCEPTED `(epoch, sequence, offset)` per producer — O(1) state per producer, NOT
//! O(messages) and NOT time-bounded — so dedup never lapses with the clock:
//!
//! - `seq == last_accepted + 1` is the next expected publish: FRESH, append it, advance the
//!   high-water.
//! - `seq <= last_accepted` is a RETRY of an already-accepted publish: a DUPLICATE; return the
//!   ORIGINAL offset (the last-accepted offset when `seq == last_accepted`, else a benign
//!   "already past" duplicate) and append NOTHING. A retry is deduped to exactly-once-append.
//! - `seq > last_accepted + 1` is an OUT-OF-ORDER / GAP sequence — a silent reorder that, if
//!   accepted, would corrupt the idempotence guarantee (a later retry of the skipped seq would
//!   read FRESH). It is REJECTED with [`SeqDecision::OutOfOrder`] (the Kafka `OutOfOrderSequence`
//!   semantics), never silently accepted.
//!
//! A producer can leave numbers out, but it has to say so: then a message says which number the one before it has
//! ([`ProducerSeqRegistry::check_after`]). This is for somebody who copies messages from another log, and takes their
//! offsets there as numbers. The numbers of messages that have been deleted there belong to nobody. If a message is refused
//! in the middle, the next one is out of order all the same.
//!
//! ## Messages that are lost
//!
//! A start can find out that the log has lost a message, but not a later one of the same producer. This happens if the power fails
//! while the disk writes several messages that nobody has a confirmation for yet, or if the disk damages a message later. In the
//! first case, the producer sends all of them again. So the numbers between the two are not taken for duplicates
//! ([`ProducerSeqRegistry::restore_message`]). If one of them comes, it is stored, and so is each one after it that comes again,
//! although the log has some of these already: the order of the messages is right then, and none is missing.
//!
//! If a producer asks what comes next (see above), the first one of these is the answer. It can also go on with a new number, because
//! in the second case, it has a confirmation and does not send the lost one again. Then the broker still accepts the earlier ones for
//! some time, because somebody who waits for several answers at once can send these messages again in any order.
//!
//! ## Epoch fencing (zombie producers)
//!
//! Each producer carries a monotonic `epoch` established at registration. A HIGHER epoch FENCES an
//! older one: a restarted producer comes back with `epoch + 1`, which RESETS the sequence
//! high-water (the new session's sequence space starts fresh from the broker's view) and
//! SUPERSEDES the old session. A produce that presents a STALE epoch (below the broker's known
//! high-water) is a ZOMBIE — an old session that lost its lease but kept writing — and is FENCED
//! ([`SeqDecision::Fenced`]), so a zombie can never double-write behind a restarted producer.
//!
//! ## Durability (the beat over NATS)
//!
//! A numbered message takes its producer id, epoch and sequence along into the log
//! ([`crate::producer_mark`]). So a broker that starts finds out there what each producer has sent, however the one before
//! it has ended. So that it does not have to read all of the log for that, the table is saved from time to time
//! ([`crate::producer_state`]); it is SMALL and BOUNDED (one triple per active producer). A retry is deduped after a restart
//! as it was before, and because the bound is sequence state, not wall-clock, a LONG offline gap never drops it. That is
//! precisely where NATS's time-bounded `Nats-Msg-Id` window forgets and re-appends.
//!
//! ## Memory
//!
//! The table is O(active producers): one fixed-size triple per `producer_id`, with the
//! `producer_id` itself bounded by [`crate::dedup::MAX_PRODUCER_ID_LEN`]. The `producer_id` is
//! wire-supplied and attacker-chosen, so the NUMBER of tracked producers is HARD-capped at
//! [`SeqConfig::max_producers`] with approximate-LRU eviction (the same O(log P) last-touch
//! min-heap with lazy invalidation the dedup registry uses, #478): a flood of distinct ids evicts
//! the least-recently-active producer rather than growing without bound. Evicting a producer only
//! drops its high-water, which then falls back to at-least-once for that producer (a later publish
//! reads FRESH) — the same safe fallback an evicted dedup window has. A long-dead producer is
//! thereby RECLAIMED under cap pressure; nothing pins a slot forever.
//!
//! ## IO and time
//!
//! This module is PURE and IO-free, like [`crate::dedup`] and [`crate::lease::LeaseTable`]: the
//! caller supplies a monotonic `now` (for the LRU recency only — the dedup decision itself is
//! wall-clock-INDEPENDENT, the whole point) and persists the snapshot in the storage/server layer.

use crate::producer_state::SavedProducer;
use crate::producer_table::ProducerTable;
use crate::types::Offset;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::ops::Range;

/// The default cap on the NUMBER of distinct idempotent producers tracked at once. The
/// `producer_id` is attacker-chosen, so the count of tracked high-waters must be bounded or a peer
/// sending endless distinct ids grows broker RAM without bound. A fresh `producer_id` over this cap
/// evicts the least-recently-active producer (an approximate LRU). Sized to mirror
/// [`crate::dedup::DEFAULT_MAX_PRODUCERS`]: a realistic fan-in of idempotent producers all keep
/// their high-water, while a flood is hard-bounded.
pub const DEFAULT_MAX_SEQ_PRODUCERS: usize = 4096;

/// No producer has so many messages on their way at once. So if one has sent so many new ones, it does not send the earlier ones again.
const MOST_ON_THEIR_WAY: u64 = 1 << 16;

/// Tunables for a [`ProducerSeqRegistry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeqConfig {
    /// The cap on the NUMBER of distinct producer high-waters tracked at once (the total-memory
    /// bound): the `producer_id` is attacker-chosen, so the count must be capped or a flood of
    /// distinct ids grows RAM without bound. A fresh `producer_id` over this cap evicts the
    /// least-recently-active producer (an approximate LRU). Floored to 1 by [`ProducerSeqRegistry::new`].
    pub max_producers: usize,
}

impl Default for SeqConfig {
    fn default() -> SeqConfig {
        SeqConfig {
            max_producers: DEFAULT_MAX_SEQ_PRODUCERS,
        }
    }
}

/// One durable producer high-water entry: `(producer_id, epoch, last_seq, last_offset)`. The unit of
/// the [`encode_seq_snapshot`] / [`decode_seq_snapshot`] codec.
pub type SeqHighWater = (Vec<u8>, u64, u64, Offset);

/// The outcome of a [`ProducerSeqRegistry::check`]: what a sequenced produce should do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeqDecision {
    /// The next expected sequence (`seq == last_accepted + 1`, or the first sequence for a new
    /// producer/epoch), or one whose message may be lost: a FRESH produce. The caller appends the record, then calls
    /// [`ProducerSeqRegistry::record`] with the assigned offset once it is durable.
    Fresh,
    /// A RETRY of an already-accepted publish (`seq <= last_accepted`): a DUPLICATE. The caller
    /// returns `offset` (the original durable offset when `seq == last_accepted`, the high-water's
    /// offset otherwise) with `duplicate = true` and a SUCCESS status, NEVER an error — so an
    /// idempotent retry over a lossy edge link does not loop — and appends NOTHING.
    Duplicate {
        /// The durable offset to return for this benign retry (the producer's last-accepted offset).
        offset: Offset,
    },
    /// An OUT-OF-ORDER / GAP sequence (`seq > last_accepted + 1`): the producer skipped one or more
    /// sequences. Accepting it would corrupt idempotence (a later retry of a skipped seq would read
    /// FRESH and double-append), so it is REJECTED — the Kafka `OutOfOrderSequence` semantics. The
    /// caller rejects the produce and appends nothing.
    OutOfOrder {
        /// The sequence the broker expected next (`last_accepted + 1`, or the first one that may be lost), so the producer can
        /// resync.
        expected: u64,
    },
    /// The produce presented a STALE epoch (below the producer's known high-water): a ZOMBIE session
    /// reusing an old `producer_id`. The caller REJECTS the produce (it is fenced), appending nothing.
    Fenced {
        /// The producer's current (newer) known epoch that fenced this produce.
        current_epoch: u64,
    },
}

/// One producer's idempotence high-water: the last-accepted `(epoch, sequence, offset)`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ProducerSeq {
    /// The producer's known epoch high-water. A produce below this is fenced; a produce above it
    /// resets the sequence space and advances this.
    epoch: u64,
    /// The highest sequence ACCEPTED (appended) for this `(producer, epoch)`. `None` means the
    /// producer/epoch is known but no publish has yet been accepted, so the FIRST sequence is fresh.
    last_seq: Option<u64>,
    /// The durable offset that sequence was appended at, for the first time if it has come again. Returned for a benign retry
    /// of that sequence. Meaningless while `last_seq` is `None`.
    last_offset: Offset,
    /// The numbers that are accepted once more, although there is a higher one: their messages may be lost, or are in front of one
    /// that was lost and has come again. None of them is higher than `last_seq`.
    wanted: Range<u64>,
    /// The monotonic instant this producer was last touched, the LRU recency key for the
    /// [`SeqConfig::max_producers`] cap (the same approximate-LRU the dedup registry uses).
    last_touch: u64,
}

impl ProducerSeq {
    /// The log has a message with this number at `offset` now. It is a new one, or one of those that are wanted.
    fn accept(&mut self, seq: u64, offset: Offset) {
        match self.last_seq {
            Some(last) if seq <= last => {
                // The log has those after it only in front of it. So they can come again, too.
                self.wanted.end = last.saturating_add(1);
                if seq == self.wanted.start {
                    self.wanted.start += 1;
                }
            }
            _ => (self.last_seq, self.last_offset) = (Some(seq), offset),
        }
    }
}

/// The per-producer idempotence registry: the broker-side owner of every active producer's
/// `(epoch, last_seq, last_offset)` high-water (V2-M8). Held by the engine and consulted on the
/// produce path; pure and IO-free. The number of distinct producers is HARD-bounded by
/// [`SeqConfig::max_producers`] with LRU eviction, and each producer holds ONE fixed-size triple,
/// so the total memory is O(producers), NOT O(messages) and NOT time-bounded.
#[derive(Debug)]
pub struct ProducerSeqRegistry {
    config: SeqConfig,
    producers: HashMap<Vec<u8>, ProducerSeq>,
    /// The LRU recency index for the [`SeqConfig::max_producers`] cap: a MIN-heap over
    /// `(last_touch, producer_id)`, so the least-recently-active producer is at the top. Lazily
    /// invalidated exactly as [`crate::dedup::DedupRegistry`]'s heap (a stale entry — a removed
    /// producer, or one whose `last_touch` has since advanced — is discarded on pop), and reaped
    /// back to the live-producer count when it grows past twice that count, so stale entries cannot
    /// accumulate without bound and the victim search stays O(log P) amortized (#478).
    lru: BinaryHeap<Reverse<(u64, Vec<u8>)>>,
}

impl ProducerSeqRegistry {
    /// Creates an empty registry with `config`. The producer-count bound is floored to 1.
    #[must_use]
    pub fn new(config: SeqConfig) -> ProducerSeqRegistry {
        ProducerSeqRegistry {
            config: SeqConfig {
                max_producers: config.max_producers.max(1),
            },
            producers: HashMap::new(),
            lru: BinaryHeap::new(),
        }
    }

    /// The active config (with the count floor applied).
    #[must_use]
    pub fn config(&self) -> SeqConfig {
        self.config
    }

    /// The number of tracked producers (for tests and introspection).
    #[must_use]
    pub fn producer_count(&self) -> usize {
        self.producers.len()
    }

    /// The last-accepted `(epoch, last_seq, last_offset)` for `producer_id`, or `None` if untracked.
    /// `last_seq` is `None` when the producer/epoch is known but no publish has been accepted yet.
    /// Used by the durable-snapshot builder to enumerate the high-waters.
    #[must_use]
    pub fn high_water(&self, producer_id: &[u8]) -> Option<(u64, Option<u64>, Offset)> {
        self.producers
            .get(producer_id)
            .map(|p| (p.epoch, p.last_seq, p.last_offset))
    }

    /// Ensures there is room for ONE MORE producer before inserting `producer_id`, enforcing the
    /// [`SeqConfig::max_producers`] cap. A no-op if `producer_id` is already tracked. Otherwise, if
    /// at the cap, evicts the least-recently-active producer via the O(log P) min-heap (skipping
    /// stale entries) so the new producer fits. Evicting a producer only drops its high-water, which
    /// then falls back to at-least-once (a later publish reads fresh) — the same safe fallback the
    /// dedup registry's eviction has. Pure: no IO, no panic.
    fn make_room_for(&mut self, producer_id: &[u8]) {
        if self.producers.contains_key(producer_id) {
            return;
        }
        self.forget_oldest(self.config.max_producers - 1);
    }

    /// Forgets those producers that have been silent for the longest time, until only `count` are left.
    fn forget_oldest(&mut self, count: usize) {
        while self.producers.len() > count {
            let Some(Reverse((touch, pid))) = self.lru.pop() else {
                // Unreachable while `producers` is non-empty (every live producer pushed an entry
                // for its current `last_touch`); purely defensive (no panic, no scan fallback).
                break;
            };
            if self
                .producers
                .get(&pid)
                .is_some_and(|p| p.last_touch == touch)
            {
                self.producers.remove(&pid);
            }
        }
    }

    /// Records on the LRU heap that `producer_id` was touched at monotonic instant `now`, pushing a
    /// fresh `(now, producer_id)` entry so the victim search sees the new recency. Periodically
    /// rebuilds the heap (when it grows past twice the live-producer count) so lazily-invalidated
    /// stale entries cannot accumulate without bound — amortized O(1) per touch.
    fn touch_lru(&mut self, producer_id: &[u8], now: u64) {
        self.lru.push(Reverse((now, producer_id.to_vec())));
        if self.lru.len() > self.producers.len().saturating_mul(2) {
            self.lru = self
                .producers
                .iter()
                .map(|(pid, p)| Reverse((p.last_touch, pid.clone())))
                .collect();
        }
    }

    /// Decides what a sequenced produce carrying `producer_id` / `epoch` / `seq` should do, at
    /// monotonic instant `now` (used for LRU recency ONLY — the decision is wall-clock-independent),
    /// WITHOUT advancing the high-water for a fresh produce (the caller calls
    /// [`ProducerSeqRegistry::record`] only once the append is durable). It DOES advance the
    /// producer's epoch on a newer epoch (resetting the sequence space). Returns:
    ///
    /// - [`SeqDecision::Fenced`] if `epoch` is below the producer's known high-water (a zombie).
    /// - [`SeqDecision::Fresh`] for the next expected sequence (`last + 1`, or the first sequence of
    ///   a new producer/epoch).
    /// - [`SeqDecision::Duplicate`] for a retry (`seq <= last_accepted`): the last-accepted offset.
    /// - [`SeqDecision::OutOfOrder`] for a gap (`seq > last_accepted + 1`).
    ///
    /// A NEWER `epoch` RESETS the sequence high-water before the decision, so a restarted producer's
    /// first sequence under the new epoch reads fresh (its `last_seq` is cleared).
    pub fn check(&mut self, producer_id: &[u8], epoch: u64, seq: u64, now: u64) -> SeqDecision {
        self.check_after(producer_id, epoch, seq, None, now)
    }

    /// Does what [`ProducerSeqRegistry::check`] does for a message that may say which one was before it: `after` is the number of
    /// that one, and nobody has the numbers between the two.
    ///
    /// Such a message is out of order if the one before it is missing. That is also so if nothing is known of the producer, or of
    /// this epoch. Then the expected number is 0.
    pub fn check_after(
        &mut self,
        producer_id: &[u8],
        epoch: u64,
        seq: u64,
        after: Option<u64>,
        now: u64,
    ) -> SeqDecision {
        if after.is_some() && !self.producers.contains_key(producer_id) {
            // Nothing of this producer gets stored, so no other one has to be forgotten for it.
            return SeqDecision::OutOfOrder { expected: 0 };
        }
        self.make_room_for(producer_id);
        let entry = self
            .producers
            .entry(producer_id.to_vec())
            .or_insert(ProducerSeq {
                epoch,
                last_seq: None,
                last_offset: Offset::new(0),
                wanted: 0..0,
                last_touch: now,
            });
        entry.last_touch = now;

        // Epoch fencing: a stale epoch is a zombie; a newer epoch supersedes (resets the sequence).
        if epoch < entry.epoch {
            let current_epoch = entry.epoch;
            self.touch_lru(producer_id, now);
            return SeqDecision::Fenced { current_epoch };
        }
        if epoch > entry.epoch {
            entry.epoch = epoch;
            entry.last_seq = None;
            entry.wanted = 0..0;
        }
        if after.is_some_and(|after| after < entry.wanted.start) {
            // Nobody has the numbers between the two, so they cannot come.
            entry.wanted.start = seq.clamp(entry.wanted.start, entry.wanted.end);
        }

        let decision = match entry.last_seq {
            // No publish accepted yet at this epoch: any sequence is the FIRST one, so it is fresh.
            // (Kafka starts at sequence 0; the first sequence a producer/epoch presents establishes
            // its base, so we do not require it to be exactly 0: a resumed producer may continue
            // its own counter. The high-water is then this seq once it is recorded.)
            None if after.is_none() => SeqDecision::Fresh,
            None => SeqDecision::OutOfOrder { expected: 0 },
            // The log may not have this one. Somebody who sends it again has no confirmation for it.
            Some(_) if entry.wanted.contains(&seq) => SeqDecision::Fresh,
            // A retry of an already-accepted sequence: a benign duplicate at the
            // last-accepted offset. (We hold ONLY the last offset, not every prior offset,
            // so a retry of an OLDER sequence returns the high-water offset; the contract is
            // "this publish is already durable, do not re-append", which holds.)
            Some(last) if seq <= last => SeqDecision::Duplicate {
                offset: entry.last_offset,
            },
            // The message before this one is there. (`last` is below `seq`, so `seq` is at least 1.)
            Some(last) if last >= after.unwrap_or(seq - 1) => SeqDecision::Fresh,
            // It is not: a gap. Rejected, never silently accepted.
            Some(last) => SeqDecision::OutOfOrder {
                expected: if entry.wanted.is_empty() {
                    last + 1
                } else {
                    entry.wanted.start
                },
            },
        };
        self.touch_lru(producer_id, now);
        decision
    }

    /// Records that `producer_id`'s sequence `seq` (at `epoch`) was appended at `offset`, at
    /// monotonic instant `now`, after a [`SeqDecision::Fresh`] check and the covering durable
    /// commit. The high-water advances to `(epoch, seq, offset)` ONLY if this is a forward move (a
    /// stale or duplicate record never regresses it), so a re-`record` of an already-accepted
    /// sequence is idempotent. A message that may have been lost, or that has to come after such a one, does not change it either.
    pub fn record(&mut self, producer_id: &[u8], epoch: u64, seq: u64, offset: Offset, now: u64) {
        self.make_room_for(producer_id);
        let entry = self
            .producers
            .entry(producer_id.to_vec())
            .or_insert(ProducerSeq {
                epoch,
                last_seq: None,
                last_offset: offset,
                wanted: 0..0,
                last_touch: now,
            });
        entry.last_touch = now;
        // A newer epoch supersedes; a stale epoch never regresses the high-water.
        if epoch > entry.epoch {
            entry.epoch = epoch;
            entry.last_seq = None;
            entry.wanted = 0..0;
        } else if epoch < entry.epoch {
            self.touch_lru(producer_id, now);
            return;
        }
        // Advance only on a forward sequence (the recorded fresh seq is `last + 1`, or the first).
        // `is_none_or` is stable only from 1.82; the workspace MSRV is 1.78, so spell it out.
        let advance = match entry.last_seq {
            None => true,
            Some(last) => seq > last,
        };
        if advance || entry.wanted.contains(&seq) {
            entry.accept(seq, offset);
        }
        if seq.saturating_sub(entry.wanted.end) >= MOST_ON_THEIR_WAY {
            entry.wanted = 0..0;
        }
        self.touch_lru(producer_id, now);
    }

    /// Takes back what was saved of a producer (used at broker open). If something is known of it already, the message with the
    /// highest offset counts, whatever its number is, because it was accepted last. So a producer that comes back and continues its
    /// sequence is deduped EXACTLY as before the restart.
    pub fn restore(&mut self, saved: &SavedProducer, now: u64) {
        if self.knows_later(&saved.producer_id, saved.last.map(|(_, offset)| offset)) {
            return;
        }
        let restored = ProducerSeq {
            epoch: saved.epoch,
            last_seq: saved.last.map(|(seq, _)| seq),
            last_offset: saved.last.map_or(Offset::ZERO, |(_, offset)| offset),
            wanted: saved.wanted.clone(),
            last_touch: now,
        };
        self.put(&saved.producer_id, restored);
    }

    /// Takes over what a message in the log says of its producer (used at broker open): it is at `offset`, and has this epoch and this
    /// number. The messages have to come in the order of the log, after what was saved.
    ///
    /// `lost` is the offset of the last message before this one that is lost. If it comes after the one with the highest number of this
    /// producer that is known, it can have been from the same producer, and so can others. The number of this message says whether that
    /// is possible.
    pub fn restore_message(
        &mut self,
        producer_id: &[u8],
        (epoch, seq): (u64, u64),
        offset: Offset,
        lost: Option<Offset>,
        now: u64,
    ) {
        if self.knows_later(producer_id, Some(offset)) {
            return;
        }
        let known = self.producers.get(producer_id);
        let known = known.filter(|known| known.last_seq.is_some());
        let may_be_lost = lost > known.map(|known| known.last_offset);
        // A lower number comes again after an earlier start if it was wanted then, or comes after such a one. Otherwise the broker had
        // forgotten the producer in between, and it has begun with any number.
        let is_same_session = |known: &&ProducerSeq| {
            let comes_again = !known.wanted.is_empty() && seq >= known.wanted.start;
            known.epoch == epoch && (Some(seq) > known.last_seq || comes_again)
        };
        let known = known.filter(is_same_session).cloned();
        let mut producer = known.unwrap_or(ProducerSeq {
            epoch,
            last_seq: None,
            last_offset: offset,
            wanted: 0..0,
            last_touch: now,
        });
        // A new session can begin with any number. So all of them before this one may be lost.
        let next = producer.last_seq.map_or(0, |last| last.saturating_add(1));
        if may_be_lost && seq > next {
            let wanted = &producer.wanted;
            let first = if wanted.is_empty() {
                next
            } else {
                wanted.start
            };
            producer.wanted = first..seq;
        }
        producer.accept(seq, offset);
        producer.last_touch = now;
        self.put(producer_id, producer);
    }

    /// Whether a message of this producer is known that is not before this offset.
    fn knows_later(&self, producer_id: &[u8], offset: Option<Offset>) -> bool {
        let known = self.producers.get(producer_id);
        known.is_some_and(|known| known.last_seq.is_some() && offset <= Some(known.last_offset))
    }

    /// Takes this for what is known of a producer.
    fn put(&mut self, producer_id: &[u8], producer: ProducerSeq) {
        let now = producer.last_touch;
        self.make_room_for(producer_id);
        self.producers.insert(producer_id.to_vec(), producer);
        self.touch_lru(producer_id, now);
    }

    /// Forgets a producer that will not send anything any more, so that it does not take the place of another one.
    pub fn forget(&mut self, producer_id: &[u8]) {
        self.producers.remove(producer_id);
    }

    /// What has to be saved of all producers. The one that has been silent for the longest time comes first, so that it is
    /// still the first one to make room after they were restored in this order.
    #[must_use]
    pub fn saved(&self) -> Vec<SavedProducer> {
        let mut producers: Vec<_> = self.producers.iter().collect();
        producers.sort_unstable_by_key(|(id, producer)| (producer.last_touch, *id));
        producers
            .into_iter()
            .map(|(id, producer)| SavedProducer {
                producer_id: id.clone(),
                epoch: producer.epoch,
                last: producer.last_seq.map(|seq| (seq, producer.last_offset)),
                wanted: producer.wanted.clone(),
            })
            .collect()
    }
}

impl ProducerTable for ProducerSeqRegistry {
    fn producer_count(&self) -> usize {
        self.producers.len()
    }

    fn keep_newest(&mut self, count: usize) {
        self.forget_oldest(count);
        self.producers.shrink_to(self.producers.len() * 2);
        self.lru.shrink_to(self.lru.len() * 2);
    }
}

/// The on-disk snapshot format version for a producer-sequence high-water map. Version 2 is
/// [`crate::producer_state`]. The broker still reads this one, but does not write it any more.
const SNAPSHOT_VERSION: u8 = 1;

/// The minimum length of an [`encode_seq_snapshot`] output: a 1-byte version, a 4-byte entry count,
/// and a trailing 4-byte crc32c, with no entries. A payload shorter than this cannot be a snapshot.
pub const SEQ_SNAPSHOT_MIN_LEN: usize = 1 + 4 + 4;

/// Encodes a durable snapshot of the producer-sequence high-waters: a 1-byte version, the entry
/// count, then each `(producer_id, epoch, last_seq, last_offset)` as `u16-len producer_id`, `u64
/// epoch`, `u64 last_seq`, `u64 last_offset`, then a trailing crc32c over everything before it. The
/// entries MUST be sorted by `producer_id` and distinct. Appended to `out`, so the storage layer may frame it after other
/// bytes. Only tests need this now.
///
/// The triple is the WHOLE durable state: one fixed-size high-water per producer, so the snapshot is
/// O(producers) — never O(messages). Each `producer_id` is bounded by
/// [`crate::dedup::MAX_PRODUCER_ID_LEN`], so a single entry is bounded too.
pub fn encode_seq_snapshot(entries: &[SeqHighWater], out: &mut Vec<u8>) {
    let start = out.len();
    out.push(SNAPSHOT_VERSION);
    let count = u32::try_from(entries.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&count.to_le_bytes());
    for (pid, epoch, last_seq, last_offset) in entries {
        // The producer_id is bounded by MAX_PRODUCER_ID_LEN at the wire boundary, so its length
        // always fits a u16; saturate rather than panic if a future caller ever exceeds it.
        let plen = u16::try_from(pid.len()).unwrap_or(u16::MAX);
        out.extend_from_slice(&plen.to_le_bytes());
        out.extend_from_slice(&pid[..plen as usize]);
        out.extend_from_slice(&epoch.to_le_bytes());
        out.extend_from_slice(&last_seq.to_le_bytes());
        out.extend_from_slice(&last_offset.get().to_le_bytes());
    }
    let crc = crc32c::crc32c(&out[start..]);
    out.extend_from_slice(&crc.to_le_bytes());
}

/// Decodes a snapshot produced by [`encode_seq_snapshot`], validating the version, the declared
/// count against the bytes, the checksum, and that the `producer_id`s are strictly sorted and
/// distinct (so a corrupt or torn snapshot is rejected rather than silently misread). Returns the
/// `(producer_id, epoch, last_seq, last_offset)` entries in ascending-`producer_id` order.
///
/// # Errors
/// Returns [`SeqSnapshotError`] for a short, mis-sized, wrong-version, count-mismatched,
/// bad-checksum, or out-of-order snapshot. A rejected snapshot never yields a half-built map, so the
/// caller falls back to no carried high-waters (every producer resumes at-least-once, the safe
/// degrade) rather than trust bad state.
pub fn decode_seq_snapshot(input: &[u8]) -> Result<Vec<SeqHighWater>, SeqSnapshotError> {
    if input.len() < SEQ_SNAPSHOT_MIN_LEN {
        return Err(SeqSnapshotError::Truncated);
    }
    let version = input[0];
    if version != SNAPSHOT_VERSION {
        return Err(SeqSnapshotError::UnsupportedVersion(version));
    }
    let crc_at = input.len() - 4;
    let mut crc_bytes = [0u8; 4];
    crc_bytes.copy_from_slice(&input[crc_at..]);
    let stored = u32::from_le_bytes(crc_bytes);
    if crc32c::crc32c(&input[..crc_at]) != stored {
        return Err(SeqSnapshotError::BadCrc);
    }
    let mut declared_bytes = [0u8; 4];
    declared_bytes.copy_from_slice(&input[1..5]);
    let declared = u32::from_le_bytes(declared_bytes);

    let mut entries = Vec::new();
    let mut pos = SEQ_SNAPSHOT_MIN_LEN - 4; // first entry starts right after the header
    let mut prev: Option<Vec<u8>> = None;
    while pos < crc_at {
        // Each entry: u16 plen, plen bytes, 3 * u64.
        if pos + 2 > crc_at {
            return Err(SeqSnapshotError::BadLength { len: input.len() });
        }
        let mut plen_bytes = [0u8; 2];
        plen_bytes.copy_from_slice(&input[pos..pos + 2]);
        let plen = u16::from_le_bytes(plen_bytes) as usize;
        pos += 2;
        let entry_tail = pos + plen + 24; // producer_id + 3 u64
        if entry_tail > crc_at {
            return Err(SeqSnapshotError::BadLength { len: input.len() });
        }
        let pid = input[pos..pos + plen].to_vec();
        pos += plen;
        let epoch = read_u64(input, pos);
        let last_seq = read_u64(input, pos + 8);
        let last_offset = read_u64(input, pos + 16);
        pos += 24;
        if let Some(p) = &prev {
            if pid <= *p {
                return Err(SeqSnapshotError::NotSorted);
            }
        }
        prev = Some(pid.clone());
        entries.push((pid, epoch, last_seq, Offset::new(last_offset)));
    }
    if u64::from(declared) != entries.len() as u64 {
        return Err(SeqSnapshotError::CountMismatch {
            declared,
            actual: entries.len() as u64,
        });
    }
    Ok(entries)
}

/// Reads a little-endian `u64` at `pos`; the caller has bounds-checked the slice length.
fn read_u64(buf: &[u8], pos: usize) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&buf[pos..pos + 8]);
    u64::from_le_bytes(b)
}

/// A failure decoding a producer-sequence snapshot (see [`decode_seq_snapshot`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeqSnapshotError {
    /// The snapshot is shorter than the fixed header plus checksum.
    Truncated,
    /// An entry ran past the snapshot body (a torn or tampered length).
    BadLength {
        /// The rejected total length.
        len: usize,
    },
    /// The snapshot's version byte is one this build does not understand.
    UnsupportedVersion(u8),
    /// The declared entry count did not match the entries actually present.
    CountMismatch {
        /// The count the snapshot's header declared.
        declared: u32,
        /// The number of whole entries the body actually held.
        actual: u64,
    },
    /// The trailing crc32c did not match the body (a torn or corrupt snapshot).
    BadCrc,
    /// The decoded `producer_id`s were not strictly sorted and distinct.
    NotSorted,
}

impl core::fmt::Display for SeqSnapshotError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SeqSnapshotError::Truncated => write!(f, "producer-seq snapshot is too short"),
            SeqSnapshotError::BadLength { len } => {
                write!(f, "producer-seq snapshot length {len} is malformed")
            }
            SeqSnapshotError::UnsupportedVersion(v) => {
                write!(f, "producer-seq snapshot version {v} is not supported")
            }
            SeqSnapshotError::CountMismatch { declared, actual } => write!(
                f,
                "producer-seq snapshot declared {declared} entries but holds {actual}"
            ),
            SeqSnapshotError::BadCrc => write!(f, "producer-seq snapshot checksum did not match"),
            SeqSnapshotError::NotSorted => {
                write!(
                    f,
                    "producer-seq snapshot producer_ids are not strictly sorted"
                )
            }
        }
    }
}

impl std::error::Error for SeqSnapshotError {}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn reg() -> ProducerSeqRegistry {
        ProducerSeqRegistry::new(SeqConfig::default())
    }

    fn duplicate_at(offset: u64) -> SeqDecision {
        SeqDecision::Duplicate {
            offset: Offset::new(offset),
        }
    }

    fn expects(expected: u64) -> SeqDecision {
        SeqDecision::OutOfOrder { expected }
    }

    #[test]
    fn the_first_sequence_is_fresh_then_a_retry_is_a_duplicate() {
        let mut r = reg();
        // seq 0 for a fresh producer is the first publish: fresh.
        assert_eq!(r.check(b"p", 0, 0, 0), SeqDecision::Fresh);
        r.record(b"p", 0, 0, Offset::new(10), 0);
        // The exact same publish retried: a benign duplicate at the original offset.
        assert_eq!(
            r.check(b"p", 0, 0, 1),
            SeqDecision::Duplicate {
                offset: Offset::new(10)
            }
        );
        // seq 1 is the next expected: fresh.
        assert_eq!(r.check(b"p", 0, 1, 2), SeqDecision::Fresh);
    }

    #[test]
    fn a_retried_publish_deduplicates_to_one_append() {
        // The headline guarantee: a retry returns the original offset and appends nothing.
        let mut r = reg();
        assert_eq!(r.check(b"p", 0, 5, 0), SeqDecision::Fresh);
        r.record(b"p", 0, 5, Offset::new(42), 0);
        // Retry the same seq twice more: both are duplicates at the SAME offset (one append only).
        assert_eq!(
            r.check(b"p", 0, 5, 1),
            SeqDecision::Duplicate {
                offset: Offset::new(42)
            }
        );
        assert_eq!(
            r.check(b"p", 0, 5, 2),
            SeqDecision::Duplicate {
                offset: Offset::new(42)
            }
        );
    }

    #[test]
    fn an_out_of_order_gap_is_rejected() {
        let mut r = reg();
        assert_eq!(r.check(b"p", 0, 0, 0), SeqDecision::Fresh);
        r.record(b"p", 0, 0, Offset::new(1), 0);
        // Skipping to seq 2 (gap: expected 1) is rejected, not silently accepted.
        assert_eq!(
            r.check(b"p", 0, 2, 1),
            SeqDecision::OutOfOrder { expected: 1 }
        );
        // The high-water is unchanged, so the in-order seq 1 still reads fresh (no corruption).
        assert_eq!(r.check(b"p", 0, 1, 2), SeqDecision::Fresh);
    }

    #[test]
    fn a_message_can_say_which_one_was_before_it() {
        use SeqDecision::{Duplicate, Fenced, Fresh, OutOfOrder};
        let mut r = reg();
        // Nothing is known of the producer, so the one before is missing. The producer takes no place in the table.
        let unknown = OutOfOrder { expected: 0 };
        assert_eq!(r.check_after(b"p", 1, 9, Some(4), 0), unknown);
        assert_eq!(r.producer_count(), 0);

        assert_eq!(r.check_after(b"p", 1, 4, None, 0), Fresh);
        // It has not been stored yet. That does not make a difference.
        assert_eq!(r.check_after(b"p", 1, 9, Some(4), 0), unknown);
        r.record(b"p", 1, 4, Offset::new(70), 0);
        assert_eq!(r.check_after(b"p", 1, 9, Some(4), 0), Fresh);
        // Without this, a number is missing, and here another message.
        let gap = OutOfOrder { expected: 5 };
        assert_eq!(r.check_after(b"p", 1, 9, None, 0), gap);
        assert_eq!(r.check_after(b"p", 1, 9, Some(5), 0), gap);
        assert_eq!(r.check_after(b"p", 1, 9, Some(8), 0), gap);

        r.record(b"p", 1, 9, Offset::new(71), 0);
        let offset = Offset::new(71);
        for (seq, after) in [(9, Some(4)), (9, Some(8)), (4, None), (4, Some(1))] {
            let decision = r.check_after(b"p", 1, seq, after, 0);
            assert_eq!(decision, Duplicate { offset }, "{seq}, {after:?}");
        }
        // The producer has got further than the message before this one, for example because it copies from another place.
        assert_eq!(r.check_after(b"p", 1, 12, Some(6), 0), Fresh);

        assert_eq!(
            r.check_after(b"p", 0, 12, Some(9), 0),
            Fenced { current_epoch: 1 }
        );
        // The numbers of a new epoch begin anew.
        assert_eq!(r.check_after(b"p", 2, 12, Some(9), 0), unknown);
        assert_eq!(r.check_after(b"p", 2, 12, None, 0), Fresh);
    }

    #[test]
    fn a_stale_epoch_is_fenced_while_the_new_epoch_writes() {
        let mut r = reg();
        // Epoch 5 establishes and writes.
        assert_eq!(r.check(b"p", 5, 0, 0), SeqDecision::Fresh);
        r.record(b"p", 5, 0, Offset::new(1), 0);
        // A zombie at the OLD epoch 4 is fenced.
        assert_eq!(
            r.check(b"p", 4, 1, 1),
            SeqDecision::Fenced { current_epoch: 5 }
        );
        // The new epoch 6 supersedes and resets the sequence space: its seq 0 is fresh.
        assert_eq!(r.check(b"p", 6, 0, 2), SeqDecision::Fresh);
        r.record(b"p", 6, 0, Offset::new(2), 2);
        // The old epoch is still fenced after the bump.
        assert_eq!(
            r.check(b"p", 5, 1, 3),
            SeqDecision::Fenced { current_epoch: 6 }
        );
    }

    #[test]
    fn a_restarted_producer_higher_epoch_resets_the_sequence_and_dedups_fresh() {
        let mut r = reg();
        for s in 0..3u64 {
            assert_eq!(r.check(b"p", 1, s, s), SeqDecision::Fresh);
            r.record(b"p", 1, s, Offset::new(s), s);
        }
        // The producer restarts with epoch 2; seq 0 under the new epoch is fresh (not deduped
        // against epoch 1's seq 0), so a restarted producer never falsely dedups.
        assert_eq!(r.check(b"p", 2, 0, 10), SeqDecision::Fresh);
    }

    #[test]
    fn distinct_producers_are_independent() {
        let mut r = reg();
        r.check(b"a", 0, 0, 0);
        r.record(b"a", 0, 0, Offset::new(1), 0);
        // The same seq from a different producer is fresh (per-producer keying).
        assert_eq!(r.check(b"b", 0, 0, 0), SeqDecision::Fresh);
        assert_eq!(r.producer_count(), 2);
    }

    #[test]
    fn the_state_is_bounded_o_producers_under_a_flood() {
        // The headline memory bound: a flood of distinct producer_ids never grows past the cap.
        let max = 16;
        let mut r = ProducerSeqRegistry::new(SeqConfig { max_producers: max });
        for i in 0..(max as u64 * 10) {
            let pid = format!("p-{i}");
            assert_eq!(r.check(pid.as_bytes(), 0, 0, i), SeqDecision::Fresh);
            r.record(pid.as_bytes(), 0, 0, Offset::new(i), i);
            assert!(r.producer_count() <= max, "exceeded cap");
        }
        assert_eq!(r.producer_count(), max);
    }

    /// Those stay that have done something last, whenever they came.
    #[test]
    fn the_newest_producers_can_be_kept() {
        let mut r = reg();
        for i in 0..100 {
            r.record(&[i], 0, 0, Offset::new(i.into()), i.into());
        }
        r.check(&[3], 0, 1, 100);
        r.record(&[7], 0, 1, Offset::new(100), 101);
        r.keep_newest(4);
        let left: Vec<_> = r.saved().into_iter().map(|p| p.producer_id).collect();
        assert_eq!(left, [[98], [99], [3], [7]]);
        assert!(r.producers.capacity() < 20 && r.lru.capacity() < 20);

        r.keep_newest(5);
        assert_eq!(r.producer_count(), 4);
        // There is room for others again.
        r.record(&[200], 0, 0, Offset::new(101), 102);
        assert_eq!(r.producer_count(), 5);
        assert_eq!(r.check(&[3], 0, 0, 103), duplicate_at(3));
        r.keep_newest(0);
        assert_eq!(r.producer_count(), 0);
    }

    #[test]
    fn an_evicted_dead_producer_falls_back_to_fresh_not_a_false_dedup() {
        let max = 4;
        let mut r = ProducerSeqRegistry::new(SeqConfig { max_producers: max });
        // The victim writes at t=0, the least-recently-active.
        r.check(b"victim", 0, 0, 0);
        r.record(b"victim", 0, 0, Offset::new(7), 0);
        // Flood newer producers, each more recent, forcing the victim out by LRU.
        for i in 0..max as u64 {
            let pid = format!("new-{i}");
            r.check(pid.as_bytes(), 0, 0, 10 + i);
            r.record(pid.as_bytes(), 0, 0, Offset::new(100 + i), 10 + i);
        }
        assert_eq!(r.producer_count(), max);
        // The reclaimed victim's seq now reads FRESH (at-least-once), never a stale false dedup.
        assert_eq!(r.check(b"victim", 0, 0, 100), SeqDecision::Fresh);
    }

    #[test]
    fn an_active_producer_is_not_evicted_while_idle_ones_exist() {
        let max = 4;
        let mut r = ProducerSeqRegistry::new(SeqConfig { max_producers: max });
        r.check(b"hot", 0, 0, 0);
        r.record(b"hot", 0, 0, Offset::new(42), 0);
        for i in 0..(max as u64 - 1) {
            let pid = format!("idle-{i}");
            r.check(pid.as_bytes(), 0, 0, 1 + i);
            r.record(pid.as_bytes(), 0, 0, Offset::new(200 + i), 1 + i);
        }
        r.check(b"hot", 0, 1, 1_000);
        r.record(b"hot", 0, 1, Offset::new(43), 1_000);
        for i in 0..(max as u64 * 4) {
            let pid = format!("flood-{i}");
            let t = 1_001 + i;
            r.check(pid.as_bytes(), 0, 0, t);
            r.record(pid.as_bytes(), 0, 0, Offset::new(300 + i), t);
            r.check(b"hot", 0, 2 + i, t + 1);
            r.record(b"hot", 0, 2 + i, Offset::new(50 + i), t + 1);
        }
        // hot survived: a retry of its last seq is still a duplicate at its last offset.
        let last = 2 + (max as u64 * 4 - 1);
        assert!(matches!(
            r.check(b"hot", 0, last, 1_000_000),
            SeqDecision::Duplicate { .. }
        ));
    }

    #[test]
    fn record_is_idempotent_and_never_regresses() {
        let mut r = reg();
        r.check(b"p", 0, 0, 0);
        r.record(b"p", 0, 0, Offset::new(5), 0);
        r.check(b"p", 0, 1, 1);
        r.record(b"p", 0, 1, Offset::new(6), 1);
        // Re-recording an OLDER seq never regresses the high-water.
        r.record(b"p", 0, 0, Offset::new(99), 2);
        assert_eq!(
            r.check(b"p", 0, 1, 3),
            SeqDecision::Duplicate {
                offset: Offset::new(6)
            }
        );
        assert_eq!(r.check(b"p", 0, 2, 4), SeqDecision::Fresh);
    }

    #[test]
    fn restore_reestablishes_the_high_water_for_cross_restart_dedup() {
        // The durability beat in the pure layer: restore the high-water, then a replayed retry is
        // STILL deduped (no time bound to lapse).
        let mut r = reg();
        r.restore(&saved(b"p", 3, Some((7, 70))), 0);
        // A retry of seq 7 at the recovered epoch is a duplicate at the recovered offset.
        assert_eq!(
            r.check(b"p", 3, 7, 1_000),
            SeqDecision::Duplicate {
                offset: Offset::new(70)
            }
        );
        // The next sequence is fresh; an older one is a duplicate; a gap is rejected.
        assert_eq!(r.check(b"p", 3, 8, 1_001), SeqDecision::Fresh);
        assert_eq!(
            r.check(b"p", 3, 9, 1_002),
            SeqDecision::OutOfOrder { expected: 8 }
        );
    }

    fn saved(producer_id: &[u8], epoch: u64, last: Option<(u64, u64)>) -> SavedProducer {
        SavedProducer {
            producer_id: producer_id.to_vec(),
            epoch,
            last: last.map(|(seq, offset)| (seq, Offset::new(offset))),
            wanted: 0..0,
        }
    }

    /// The same producers are known after a restart, also one of whose new session there is no message yet, and the one that
    /// was silent for the longest time is still the first one to be forgotten.
    #[test]
    fn what_is_saved_restores_the_registry() {
        let mut r = reg();
        for (now, (pid, seq)) in [(b"c", 2), (b"b", 5), (b"a", 1)].into_iter().enumerate() {
            let now = now as u64;
            assert_eq!(r.check(pid, 1, seq, now), SeqDecision::Fresh);
            r.record(pid, 1, seq, Offset::new(seq * 10), now);
        }
        assert_eq!(r.check(b"c", 2, 0, 3), SeqDecision::Fresh);
        let producers = [
            saved(b"b", 1, Some((5, 50))),
            saved(b"a", 1, Some((1, 10))),
            saved(b"c", 2, None),
        ];
        assert_eq!(r.saved(), producers);

        let mut restored = ProducerSeqRegistry::new(SeqConfig { max_producers: 3 });
        for (now, producer) in (0..).zip(&producers) {
            restored.restore(producer, now);
        }
        assert_eq!(restored.saved(), producers);
        let fenced = SeqDecision::Fenced { current_epoch: 2 };
        assert_eq!(restored.check(b"c", 1, 3, 3), fenced);
        assert_eq!(restored.check(b"new", 1, 0, 4), SeqDecision::Fresh);
        assert_eq!(restored.high_water(b"b"), None);
        assert_eq!(
            restored.high_water(b"a"),
            Some((1, Some(1), Offset::new(10)))
        );
    }

    /// The log can have messages of more producers than the broker knows at a time.
    #[test]
    fn restored_producers_make_room_for_later_ones() {
        let mut r = ProducerSeqRegistry::new(SeqConfig { max_producers: 2 });
        let producers = [b"c", b"b", b"a"].map(|id| saved(id, 1, Some((0, 0))));
        for (now, producer) in (0..).zip(&producers) {
            r.restore(producer, now);
        }
        assert_eq!(r.saved(), producers[1..]);
    }

    /// The log says it in the order of the offsets. What was saved can be older or newer than that.
    #[test]
    fn the_last_message_of_a_producer_counts() {
        let first = saved(b"p", 1, Some((8, 70)));
        // The producer was forgotten in between, so it could begin with any number again.
        let last = saved(b"p", 1, Some((3, 90)));
        let without_a_message = saved(b"p", 1, None);
        let all = [&without_a_message, &first, &last];
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut r = reg();
            for index in order {
                r.restore(all[index], 0);
            }
            assert_eq!(r.saved(), std::slice::from_ref(&last), "{order:?}");
        }
    }

    /// A broker that has found these messages in its log: 4, 5 and 8 of a producer, and that something is lost in front of the last one.
    fn with_a_gap() -> ProducerSeqRegistry {
        let mut r = reg();
        for (seq, offset, lost) in [(4, 40, None), (5, 50, None), (8, 80, Some(70))] {
            let lost = lost.map(Offset::new);
            r.restore_message(b"p", (1, seq), Offset::new(offset), lost, 0);
        }
        r
    }

    #[test]
    fn a_message_that_may_be_lost_is_stored_again() {
        let mut r = with_a_gap();
        for seq in [0, 4, 5, 8] {
            assert_eq!(r.check(b"p", 1, seq, 0), duplicate_at(80), "{seq}");
        }
        // Somebody who asks what comes next begins with the first one that may be lost.
        assert_eq!(r.check(b"p", 1, 20, 0), expects(6));
        // The one that was behind the lost ones comes once more, so that it is the last one again.
        for (seq, last) in (6..12).zip([80, 80, 80, 109, 110, 111]) {
            assert_eq!(r.check(b"p", 1, seq, 0), SeqDecision::Fresh, "{seq}");
            r.record(b"p", 1, seq, Offset::new(100 + seq), 0);
            assert_eq!(r.check(b"p", 1, seq, 0), duplicate_at(last), "{seq}");
            assert_eq!(r.check(b"p", 1, 20, 0), expects(seq + 1));
        }
        assert!(r.saved()[0].wanted.is_empty());
    }

    /// If the producer does not send the lost ones again, it goes on as if nothing had happened. They can still come for some time.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_producer_can_go_on_after_lost_messages() {
        let mut r = with_a_gap();
        let last = 8 + MOST_ON_THEIR_WAY;
        for seq in 9..=last {
            assert_eq!(r.saved()[0].wanted, 6..8, "{seq}");
            assert_eq!(r.check(b"p", 1, seq, 0), SeqDecision::Fresh);
            r.record(b"p", 1, seq, Offset::new(100 + seq), 0);
            for seq in [5, 8, seq] {
                let answer = r.check(b"p", 1, seq, 0);
                assert!(matches!(answer, SeqDecision::Duplicate { .. }), "{seq}");
            }
        }
        assert!(r.saved()[0].wanted.is_empty());
        assert_eq!(r.check(b"p", 1, 6, 0), duplicate_at(100 + last));
        assert_eq!(r.check(b"p", 1, last + 2, 0), expects(last + 1));

        // They belong to this session.
        let mut r = with_a_gap();
        assert_eq!(r.check(b"p", 2, 7, 0), SeqDecision::Fresh);
        assert!(r.saved()[0].wanted.is_empty());
        r.record(b"p", 2, 7, Offset::new(200), 0);
        assert_eq!(r.check(b"p", 2, 6, 0), duplicate_at(200));
        let mut r = with_a_gap();
        r.record(b"p", 2, 7, Offset::new(200), 0);
        assert!(r.saved()[0].wanted.is_empty());
    }

    /// Somebody who waits for several answers at the same time can send these messages again in any order, each of them until it gets
    /// its answer. Then none is missing, and the producer can go on.
    #[test]
    fn lost_messages_can_come_in_any_order() {
        // The log has the messages up to 5, and 8. Nobody has a confirmation for those from 6 to 9.
        for order in 0..4_usize.pow(4) {
            let order = [1, 4, 16, 64].map(|by| 6 + (order / by % 4) as u64);
            if (6..10).any(|seq| !order.contains(&seq)) {
                continue;
            }
            let mut r = with_a_gap();
            let (mut log, mut left) = (vec![4, 5, 8], order.to_vec());
            for _ in 0..4 {
                left.retain(|seq| {
                    let answer = r.check(b"p", 1, *seq, 0);
                    if answer == SeqDecision::Fresh {
                        r.record(b"p", 1, *seq, Offset::new(100), 0);
                        log.push(*seq);
                    }
                    let is_refused = matches!(answer, SeqDecision::OutOfOrder { .. });
                    assert!(is_refused || log.contains(seq), "{order:?}: {seq}, {log:?}");
                    is_refused
                });
            }
            assert!(left.is_empty(), "{order:?}: {left:?}");
            assert!((4..10).all(|seq| log.contains(&seq)), "{order:?}: {log:?}");
            assert_eq!(r.check(b"p", 1, 10, 0), SeqDecision::Fresh, "{order:?}");
        }
    }

    /// The producer leaves numbers out. Those cannot be lost, so the broker does not ask for them again and again.
    #[test]
    fn numbers_that_nobody_has_are_not_missing() {
        // What the producer sends, and what it says of the one before it. Then the answer, and which one the broker wants next.
        for (seq, after, answer, next) in [
            (8, 5, duplicate_at(80), 9),
            (9, 5, SeqDecision::Fresh, 10),
            (20, 5, SeqDecision::Fresh, 21),
            (20, 2, SeqDecision::Fresh, 21),
            (7, 5, SeqDecision::Fresh, 8),
            (6, 5, SeqDecision::Fresh, 7),
            // It could have sent the first one.
            (9, 6, SeqDecision::Fresh, 6),
            (20, 6, SeqDecision::Fresh, 6),
            (20, 9, expects(6), 6),
        ] {
            let mut r = with_a_gap();
            let context = format!("{seq} after {after}");
            assert_eq!(
                r.check_after(b"p", 1, seq, Some(after), 0),
                answer,
                "{context}"
            );
            if answer == SeqDecision::Fresh {
                r.record(b"p", 1, seq, Offset::new(100), 0);
            }
            let question = r.check_after(b"p", 1, 100, Some(99), 0);
            assert_eq!(question, expects(next), "{context}");
        }
    }

    /// Only the messages between two others can have been lost there, and only if the numbers say that there were some.
    #[test]
    fn what_is_lost_has_a_place() {
        let all_there = saved(b"p", 2, Some((6, 60)));
        let before = SavedProducer {
            wanted: 2..4,
            ..all_there.clone()
        };
        let nothing_before = saved(b"p", 2, None);
        for (before, message, lost, last, wanted) in [
            (Some(&before), (2, 7), None, 7, 2..4),
            (Some(&before), (2, 7), Some(65), 7, 2..4),
            (Some(&before), (2, 9), Some(65), 9, 2..9),
            (Some(&all_there), (2, 7), Some(65), 7, 0..0),
            (Some(&all_there), (2, 9), Some(65), 9, 7..9),
            // This was in front of the last one that is known, and the producer has left two numbers out.
            (Some(&before), (2, 9), Some(55), 9, 2..4),
            (Some(&before), (2, 9), None, 9, 2..4),
            // It has sent some of them again. So all after these may come.
            (Some(&before), (2, 3), None, 6, 2..7),
            (Some(&before), (2, 3), Some(65), 6, 2..7),
            (Some(&before), (2, 2), None, 6, 3..7),
            (Some(&before), (2, 2), Some(65), 6, 3..7),
            // And these were some of those. The ones before them are lost again.
            (Some(&before), (2, 5), Some(65), 6, 2..7),
            (Some(&before), (2, 5), None, 6, 2..7),
            (Some(&before), (2, 6), Some(65), 6, 2..7),
            // The broker had forgotten the producer, and it has begun with another number.
            (Some(&before), (2, 1), None, 1, 0..0),
            (Some(&before), (2, 1), Some(65), 1, 0..1),
            (Some(&all_there), (2, 5), None, 5, 0..0),
            (Some(&all_there), (2, 5), Some(65), 5, 0..5),
            // Nobody knows with which number a session has begun.
            (Some(&before), (3, 5), Some(65), 5, 0..5),
            (Some(&before), (3, 0), Some(65), 0, 0..0),
            (Some(&before), (3, 5), Some(55), 5, 0..0),
            (Some(&nothing_before), (2, 5), Some(65), 5, 0..5),
            (Some(&nothing_before), (2, 5), None, 5, 0..0),
            (None, (2, 5), Some(65), 5, 0..5),
            (None, (2, 0), Some(65), 0, 0..0),
            (None, (2, 5), None, 5, 0..0),
        ] {
            let mut r = reg();
            if let Some(before) = before {
                r.restore(before, 0);
            }
            let lost = lost.map(Offset::new);
            r.restore_message(b"p", message, Offset::new(70), lost, 1);
            let found = r.saved().remove(0);
            let context = format!("{before:?}, {message:?}, {lost:?}: {found:?}");
            assert_eq!(found.epoch, message.0, "{context}");
            let offset = if last == 6 { 60 } else { 70 };
            assert_eq!(found.last, Some((last, Offset::new(offset))), "{context}");
            let is_same = found.wanted == wanted;
            assert!(
                is_same || found.wanted.is_empty() && wanted.is_empty(),
                "{context}"
            );
        }
        // The save already knows of these.
        for (seq, offset) in [(3, 59), (6, 60)] {
            let mut r = reg();
            r.restore(&before, 0);
            r.restore_message(b"p", (2, seq), Offset::new(offset), None, 1);
            assert_eq!(r.saved(), std::slice::from_ref(&before), "{seq}");
        }
    }

    /// A log with the messages of one producer, and what the broker knows of them.
    struct Model {
        r: ProducerSeqRegistry,
        /// The numbers of the messages. Those that are lost have none.
        log: Vec<Option<u64>>,
        /// So many of them are on the disk for sure.
        synced: usize,
        /// What the broker has saved, and how many messages it knew then.
        save: (Vec<SavedProducer>, usize),
    }

    impl Model {
        fn new() -> Model {
            Model {
                r: reg(),
                log: Vec::new(),
                synced: 0,
                save: (Vec::new(), 0),
            }
        }

        /// The producer sends a message. Returns whether the broker takes it. If so, it has it.
        fn send(&mut self, seq: u64) -> Result<bool, TestCaseError> {
            let answer = self.r.check(b"p", 1, seq, 0);
            if answer == SeqDecision::Fresh {
                let offset = Offset::new(self.log.len() as u64);
                self.r.record(b"p", 1, seq, offset, 0);
                self.log.push(Some(seq));
            }
            let is_taken = !matches!(answer, SeqDecision::OutOfOrder { .. });
            let has_it = self.log.contains(&Some(seq));
            prop_assert!(has_it || !is_taken, "{}, {:?}: {:?}", seq, answer, self.log);
            Ok(is_taken)
        }

        fn sync(&mut self, saves: bool) {
            self.synced = self.log.len();
            if saves {
                self.save = (self.r.saved(), self.synced);
            }
        }

        /// The power fails, and the broker starts again. The bits of `written` say which of the messages are there that the disk did not
        /// have to write yet.
        fn power_loss(&mut self, written: u64) {
            for (at, seq) in self.log[self.synced..].iter_mut().enumerate() {
                if at >= 64 || written >> at & 1 == 0 {
                    *seq = None;
                }
            }
            while self.log.len() > self.synced && self.log.last() == Some(&None) {
                self.log.pop();
            }
            self.synced = self.log.len();
            self.r = reg();
            for saved in &self.save.0 {
                self.r.restore(saved, 0);
            }
            let mut lost = None;
            for (offset, seq) in (0..).zip(&self.log).skip(self.save.1) {
                let offset = Offset::new(offset);
                match seq {
                    Some(seq) => self.r.restore_message(b"p", (1, *seq), offset, lost, 0),
                    None => lost = Some(offset),
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// The producer sends so many messages more, without waiting for an answer.
        Send(u8),
        /// All of them are on the disk, and the producer hears of it.
        Confirm,
        /// The broker saves what it knows, after all messages are on the disk.
        Save,
        /// The power fails, see [`Model::power_loss`]. Then the producer sends again everything for which it has no confirmation, or
        /// asks what comes next.
        PowerLoss(u64, bool),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (1..6_u8).prop_map(Step::Send),
            1 => Just(Step::Confirm),
            1 => Just(Step::Save),
            1 => any::<(u64, bool)>().prop_map(|(written, asks)| Step::PowerLoss(written, asks)),
        ]
    }

    proptest! {
        /// A message only counts as a duplicate if the log has it. In the end, it has all of them, and the last copies of them are in
        /// the right order. None is there twice if the disk writes one after the other.
        #[test]
        fn a_power_failure_costs_no_message(
            steps in proptest::collection::vec(step(), 0..60),
            is_in_order in any::<bool>(),
            asks in any::<bool>(),
        ) {
            let mut m = Model::new();
            let (mut confirmed, mut next) = (0, 0);
            let last_steps = [Step::PowerLoss(0, asks), Step::Send(40), Step::Confirm];
            for step in steps.into_iter().chain(last_steps) {
                match step {
                    Step::Send(count) => {
                        for _ in 0..count {
                            prop_assert!(m.send(next)?, "{}: {:?}", next, m.log);
                            next += 1;
                        }
                    }
                    Step::Confirm => {
                        m.sync(false);
                        confirmed = next;
                    }
                    Step::Save => m.sync(true),
                    Step::PowerLoss(written, asks) => {
                        m.power_loss(if is_in_order { (1 << (written % 64)) - 1 } else { written });
                        next = confirmed;
                        if asks {
                            let question = m.r.check_after(b"p", 1, u64::MAX, Some(u64::MAX - 1), 0);
                            let SeqDecision::OutOfOrder { expected } = question else {
                                return Err(TestCaseError::fail("the question was stored"));
                            };
                            prop_assert!(expected >= confirmed, "{}: {:?}", expected, m.log);
                            next = expected;
                        }
                    }
                }
            }
            let log = m.log;
            let last_of = |seq| log.iter().rposition(|found| *found == Some(seq));
            let places: Vec<_> = (0..next).map(last_of).collect();
            prop_assert!(places.iter().all(Option::is_some), "{:?}", log);
            prop_assert!(places.windows(2).all(|pair| pair[0] < pair[1]), "{:?}", log);
            let is_once = |at: usize| !log[..at].contains(&log[at]);
            prop_assert!(!is_in_order || (0..log.len()).all(is_once), "{:?}", log);
        }

        /// Each message is sent by itself until it is confirmed. So they come in any order, and a new one before an old one. None gets
        /// a confirmation that the log does not have, and none is refused for ever.
        #[test]
        fn a_power_failure_costs_no_message_if_they_come_in_any_order(
            steps in proptest::collection::vec(any::<(u8, u64)>(), 0..150),
        ) {
            let mut m = Model::new();
            // A session can begin with any number, so the first one has to be there before the others come.
            prop_assert!(m.send(0)?);
            m.sync(false);
            let mut next = 1;
            // The messages that have no answer yet, and those that have one, but are not on the disk yet.
            let (mut waiting, mut answered) = (Vec::new(), Vec::new());
            for (what, number) in steps {
                match what % 16 {
                    0..=3 => {
                        waiting.push(next);
                        next += 1;
                    }
                    4..=12 if !waiting.is_empty() => {
                        let at = usize::try_from(number % waiting.len() as u64).unwrap();
                        if m.send(waiting[at])? {
                            answered.push(waiting.swap_remove(at));
                        }
                    }
                    13 | 14 => {
                        m.sync(what % 2 == 0);
                        answered.clear();
                    }
                    15 => {
                        m.power_loss(number);
                        waiting.append(&mut answered);
                    }
                    _ => {}
                }
            }
            for _ in 0..=next {
                waiting.sort_unstable();
                let mut left = Vec::new();
                for seq in waiting {
                    if !m.send(seq)? {
                        left.push(seq);
                    }
                }
                waiting = left;
            }
            prop_assert!(waiting.is_empty(), "{:?}: {:?}", waiting, m.log);
            prop_assert!((0..next).all(|seq| m.log.contains(&Some(seq))), "{:?}", m.log);
        }
    }

    #[test]
    fn a_forgotten_producer_takes_up_no_place() {
        let mut r = reg();
        for seq in 0..100 {
            r.check(b"p", 1, seq, seq);
            r.record(b"p", 1, seq, Offset::new(seq), seq);
            r.forget(b"p");
            assert_eq!(r.producer_count(), 0);
            assert!(r.lru.len() <= 4, "{}", r.lru.len());
        }
        r.forget(b"unknown");
    }

    #[test]
    fn empty_snapshot_round_trips() {
        let mut buf = Vec::new();
        encode_seq_snapshot(&[], &mut buf);
        assert_eq!(buf.len(), SEQ_SNAPSHOT_MIN_LEN);
        assert_eq!(decode_seq_snapshot(&buf).unwrap(), Vec::new());
    }

    #[test]
    fn decode_rejects_a_truncated_snapshot() {
        for len in 0..SEQ_SNAPSHOT_MIN_LEN {
            assert_eq!(
                decode_seq_snapshot(&vec![0u8; len]),
                Err(SeqSnapshotError::Truncated)
            );
        }
    }

    #[test]
    fn decode_rejects_an_unsupported_version() {
        let mut buf = Vec::new();
        encode_seq_snapshot(&[(b"p".to_vec(), 1, 2, Offset::new(3))], &mut buf);
        buf[0] = SNAPSHOT_VERSION + 1;
        let crc_at = buf.len() - 4;
        let crc = crc32c::crc32c(&buf[..crc_at]);
        buf[crc_at..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_seq_snapshot(&buf),
            Err(SeqSnapshotError::UnsupportedVersion(SNAPSHOT_VERSION + 1))
        );
    }

    #[test]
    fn decode_rejects_a_corrupt_checksum() {
        let mut buf = Vec::new();
        encode_seq_snapshot(&[(b"p".to_vec(), 1, 2, Offset::new(3))], &mut buf);
        buf[6] ^= 0x01;
        assert_eq!(decode_seq_snapshot(&buf), Err(SeqSnapshotError::BadCrc));
    }

    #[test]
    fn decode_rejects_out_of_order_producer_ids() {
        // Two entries with descending producer_ids, crc-correct: rejected.
        let mut buf = vec![SNAPSHOT_VERSION];
        buf.extend_from_slice(&2u32.to_le_bytes());
        for pid in [b"b", b"a"] {
            buf.extend_from_slice(&1u16.to_le_bytes());
            buf.extend_from_slice(pid);
            buf.extend_from_slice(&1u64.to_le_bytes());
            buf.extend_from_slice(&1u64.to_le_bytes());
            buf.extend_from_slice(&1u64.to_le_bytes());
        }
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(decode_seq_snapshot(&buf), Err(SeqSnapshotError::NotSorted));
    }

    #[test]
    fn decode_rejects_a_count_mismatch() {
        let mut buf = Vec::new();
        encode_seq_snapshot(
            &[
                (b"a".to_vec(), 1, 1, Offset::new(1)),
                (b"b".to_vec(), 1, 1, Offset::new(2)),
            ],
            &mut buf,
        );
        buf[1..5].copy_from_slice(&9u32.to_le_bytes());
        let crc_at = buf.len() - 4;
        let crc = crc32c::crc32c(&buf[..crc_at]);
        buf[crc_at..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_seq_snapshot(&buf),
            Err(SeqSnapshotError::CountMismatch {
                declared: 9,
                actual: 2
            })
        );
    }

    /// Recompute and stamp the trailing crc32c over `buf[..len-4]` so a hand-built body is
    /// crc-VALID: it forces the decoder PAST the [`SeqSnapshotError::BadCrc`] gate to the
    /// length/slicing arithmetic under test, isolating the `BadLength` paths.
    fn seal_crc(buf: &mut [u8]) {
        let crc_at = buf.len() - 4;
        let crc = crc32c::crc32c(&buf[..crc_at]);
        buf[crc_at..].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn decode_rejects_an_entry_length_that_overruns_the_body() {
        // A crc-valid body whose FIRST entry declares a u16 plen far larger than the remaining
        // bytes: `entry_tail = pos + plen + 24` overruns `crc_at` (producer_seq.rs:468). The
        // decoder must return BadLength, never slice out of bounds and panic.
        let mut buf = vec![SNAPSHOT_VERSION];
        buf.extend_from_slice(&1u32.to_le_bytes()); // declared count = 1
        buf.extend_from_slice(&u16::MAX.to_le_bytes()); // plen = 65535, wildly past the body
        buf.extend_from_slice(&[0u8; 8]); // a few real bytes, nowhere near 65535 + 24
        buf.extend_from_slice(&[0u8; 4]); // crc placeholder
        seal_crc(&mut buf);
        assert_eq!(
            decode_seq_snapshot(&buf),
            Err(SeqSnapshotError::BadLength { len: buf.len() })
        );
    }

    #[test]
    fn decode_rejects_a_trailing_stub_too_short_for_a_length_prefix() {
        // A crc-valid body with exactly ONE byte left between the header and the trailing crc: the
        // `while pos < crc_at` loop enters but `pos + 2 > crc_at` (producer_seq.rs:460), so there is
        // not even room for the next entry's u16 length prefix. Must be BadLength, never a panic.
        let mut buf = vec![SNAPSHOT_VERSION];
        buf.extend_from_slice(&0u32.to_le_bytes()); // declared count (checked only after the loop)
        buf.push(0u8); // a single stray body byte: fewer than 2 remain before crc_at
        buf.extend_from_slice(&[0u8; 4]); // crc placeholder
        seal_crc(&mut buf);
        // crc_at = header(5) + stub(1) = 6, pos starts at 5, so pos + 2 = 7 > 6 -> BadLength.
        assert_eq!(
            decode_seq_snapshot(&buf),
            Err(SeqSnapshotError::BadLength { len: buf.len() })
        );
    }

    #[test]
    fn decode_rejects_a_length_prefix_split_across_the_crc_boundary() {
        // The `pos + 2 > crc_at` guard also covers a SECOND entry whose 2-byte length prefix would
        // straddle the crc: a valid first entry, then a lone trailing byte. Exercises line 460 after
        // the loop has already consumed one whole entry (a different `pos` than the stub case above).
        let mut buf = vec![SNAPSHOT_VERSION];
        buf.extend_from_slice(&2u32.to_le_bytes()); // declared 2, but only 1 whole entry + a stub
        buf.extend_from_slice(&1u16.to_le_bytes()); // entry 0: plen = 1
        buf.push(b'a');
        buf.extend_from_slice(&7u64.to_le_bytes()); // epoch
        buf.extend_from_slice(&9u64.to_le_bytes()); // last_seq
        buf.extend_from_slice(&11u64.to_le_bytes()); // last_offset
        buf.push(0u8); // a lone trailing byte: a split length prefix
        buf.extend_from_slice(&[0u8; 4]); // crc placeholder
        seal_crc(&mut buf);
        assert_eq!(
            decode_seq_snapshot(&buf),
            Err(SeqSnapshotError::BadLength { len: buf.len() })
        );
    }

    proptest! {
        /// The headline round-trip property (#834): `encode_seq_snapshot` then
        /// `decode_seq_snapshot` is the identity for ANY sorted-distinct producer set — every
        /// `(producer_id, epoch, last_seq, last_offset)` high-water survives a durable checkpoint
        /// byte-for-byte, so a broker restart resurrects the exactly-once table exactly as saved.
        #[test]
        fn snapshot_codec_round_trips(
            raw in prop::collection::vec(
                (
                    prop::collection::vec(any::<u8>(), 0..24),
                    any::<u64>(),
                    any::<u64>(),
                    any::<u64>(),
                ),
                0..48,
            ),
        ) {
            // Dedup by producer_id and sort ascending, the codec's strict-sorted-distinct contract
            // (the registry guaranteed it when the broker still wrote this version).
            let mut map = std::collections::BTreeMap::new();
            for (pid, epoch, last_seq, last_offset) in raw {
                map.insert(pid, (epoch, last_seq, last_offset));
            }
            let pairs: Vec<SeqHighWater> = map
                .into_iter()
                .map(|(pid, (e, s, o))| (pid, e, s, Offset::new(o)))
                .collect();
            let mut buf = Vec::new();
            encode_seq_snapshot(&pairs, &mut buf);
            let decoded = decode_seq_snapshot(&buf).expect("a freshly encoded snapshot decodes");
            prop_assert_eq!(decoded, pairs);
        }

        /// Any single-bit flip in a snapshot this small is caught by the trailing crc32c, so a
        /// silently corrupted high-water table is NEVER restored (it degrades to at-least-once
        /// instead of resurrecting a wrong dedup offset).
        #[test]
        fn snapshot_codec_detects_single_bit_flips(
            raw in prop::collection::vec(
                (prop::collection::vec(any::<u8>(), 0..8), any::<u64>(), any::<u64>(), any::<u64>()),
                1..24,
            ),
            idx in 0usize..8192,
            bit in 0u8..8,
        ) {
            let mut map = std::collections::BTreeMap::new();
            for (pid, epoch, last_seq, last_offset) in raw {
                map.insert(pid, (epoch, last_seq, last_offset));
            }
            let pairs: Vec<SeqHighWater> = map
                .into_iter()
                .map(|(pid, (e, s, o))| (pid, e, s, Offset::new(o)))
                .collect();
            let mut buf = Vec::new();
            encode_seq_snapshot(&pairs, &mut buf);
            let i = idx % buf.len();
            buf[i] ^= 1u8 << bit;
            // The flip either breaks the crc, the version, the count, or the sort — every corruption
            // is a typed error, and NONE panics. Re-flipping the crc bytes could in principle land
            // back on a valid crc only if the flip is self-cancelling, which a single flip is not.
            prop_assert!(
                decode_seq_snapshot(&buf).is_err(),
                "a flip of byte {} bit {} slipped through", i, bit
            );
        }

        /// The fuzz round-trip property under `cargo test` (the seeded regression for
        /// `fuzz/fuzz_targets/seq_snapshot.rs`): the decoder is TOTAL over arbitrary/torn bytes —
        /// it returns a typed error or a valid set, and proptest turns any panic into a failure.
        #[test]
        fn decode_never_panics_on_arbitrary_bytes(
            data in prop::collection::vec(any::<u8>(), 0..256),
        ) {
            let _ = decode_seq_snapshot(&data);
        }

        /// The same total-decoder property biased toward WELL-FORMED headers (correct version and a
        /// small declared count), so the fuzzer spends its bytes inside the per-entry length/slicing
        /// arithmetic — the exact `pos + 2` / `pos + plen + 24` math the `BadLength` paths guard —
        /// rather than bouncing off the version/crc gates.
        #[test]
        fn decode_never_panics_on_structured_torn_bytes(
            declared in 0u32..8,
            body in prop::collection::vec(any::<u8>(), 0..96),
        ) {
            let mut buf = vec![SNAPSHOT_VERSION];
            buf.extend_from_slice(&declared.to_le_bytes());
            buf.extend_from_slice(&body);
            buf.extend_from_slice(&[0u8; 4]);
            seal_crc(&mut buf); // force past BadCrc into the length arithmetic
            let _ = decode_seq_snapshot(&buf);
        }
    }
}
