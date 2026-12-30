// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the broker knows about the last messages of the producers only as long as it runs. So a message that comes twice is
//! stored once, unless the broker was started again in between. This is for
//!
//! - the ids that producers give their messages (`msg_id`, #33), in every stream,
//! - the numbers of their messages (#638), in streams whose logs do not keep them ([`super::numbered`]): those with
//!   partitions or priority levels, and named ones if they all share one log.
//!
//! Every tenant has tables of its own, and the operator has some for each stream. They share a limit. If there are too many
//! producers, the tenant with the most of them loses some. So nobody can make the broker forget the producers of others.

use super::DedupRequest;
use crate::tenant::owner_of;
use ironbus_core::dedup::{DedupConfig, DedupDecision, DedupRegistry};
use ironbus_core::producer_seq::{ProducerSeqRegistry, SeqConfig, SeqDecision};
use ironbus_core::producer_table::{limit_producers, ProducerTable};
use ironbus_core::types::Offset;
use std::collections::HashMap;

/// The last messages of the producers.
#[derive(Debug)]
pub(super) struct RecentMessages {
    config: DedupConfig,
    ids: Tables<DedupRegistry>,
    numbers: Tables<ProducerSeqRegistry>,
}

/// What is known about a message that has come.
pub(super) enum Recent {
    /// The producer gives its messages ids.
    Id(DedupDecision),
    /// It numbers them.
    Number(SeqDecision),
}

impl RecentMessages {
    pub(super) fn new(config: DedupConfig) -> RecentMessages {
        let limit = config.max_producers.max(1);
        RecentMessages {
            config,
            ids: Tables::new(limit),
            numbers: Tables::new(limit),
        }
    }

    /// Looks whether the stream has the message already.
    pub(super) fn check(&mut self, stream: &str, message: &DedupRequest<'_>, now: u64) -> Recent {
        let key = key(stream, message.producer_id);
        let (config, epoch) = (self.config, message.epoch);
        if let Some(seq) = message.seq {
            let new = || new_numbers(config);
            let after = message.after;
            let check =
                |table: &mut ProducerSeqRegistry| table.check_after(&key, epoch, seq, after, now);
            Recent::Number(self.numbers.with(stream, now, new, check))
        } else {
            let new = || DedupRegistry::new(config);
            let check = |table: &mut DedupRegistry| table.check(&key, epoch, message.msg_id, now);
            Recent::Id(self.ids.with(stream, now, new, check))
        }
    }

    /// Says that the stream has the message now, at `offset`.
    pub(super) fn record(
        &mut self,
        stream: &str,
        message: &DedupRequest<'_>,
        offset: Offset,
        now: u64,
    ) {
        let key = key(stream, message.producer_id);
        let (config, epoch) = (self.config, message.epoch);
        if let Some(seq) = message.seq {
            let new = || new_numbers(config);
            let record = |table: &mut ProducerSeqRegistry| {
                table.record(&key, epoch, seq, offset, now);
            };
            self.numbers.with(stream, now, new, record);
        } else {
            let new = || DedupRegistry::new(config);
            let record =
                |table: &mut DedupRegistry| table.record(&key, message.msg_id, offset, now);
            self.ids.with(stream, now, new, record);
        }
    }

    /// Forgets a producer that numbers its messages, and from which none will come any more.
    pub(super) fn forget(&mut self, stream: &str, producer_id: &[u8]) {
        if let Some(owner) = self.numbers.owners.get_mut(owner_of(stream)) {
            owner.table.forget(&key(stream, producer_id));
        }
    }

    /// How many producers there are with ids, and how many with numbers.
    #[cfg(test)]
    pub(super) fn counts(&self) -> [usize; 2] {
        let ids = self.ids.owners.values();
        let numbers = self.numbers.owners.values();
        [
            ids.map(|owner| owner.table.producer_count()).sum(),
            numbers.map(|owner| owner.table.producer_count()).sum(),
        ]
    }
}

fn new_numbers(config: DedupConfig) -> ProducerSeqRegistry {
    ProducerSeqRegistry::new(SeqConfig {
        max_producers: config.max_producers,
    })
}

/// A producer has other messages in each stream. The name of a stream has no zero byte.
fn key(stream: &str, producer_id: &[u8]) -> Vec<u8> {
    [stream.as_bytes(), b"\0", producer_id].concat()
}

/// A table for each owner of streams.
#[derive(Debug)]
struct Tables<T> {
    owners: HashMap<String, Owner<T>>,
    /// How many producers all tables together can have.
    limit: usize,
    /// How many they have at most. It is only counted again when this is above the limit.
    known: usize,
}

#[derive(Debug)]
struct Owner<T> {
    table: T,
    last_use: u64,
}

impl<T: ProducerTable> Tables<T> {
    fn new(limit: usize) -> Tables<T> {
        Tables {
            owners: HashMap::new(),
            limit,
            known: 0,
        }
    }

    /// Does something with the table for `stream`. If there is none yet, `new` makes one.
    fn with<R>(
        &mut self,
        stream: &str,
        now: u64,
        new: impl FnOnce() -> T,
        run: impl FnOnce(&mut T) -> R,
    ) -> R {
        let name = owner_of(stream);
        if !self.owners.contains_key(name) {
            // Each table keeps one producer. So there must not be more tables than there may be producers.
            if self.owners.len() >= self.limit {
                self.remove_oldest();
            }
        }
        let owner = self
            .owners
            .entry(name.to_string())
            .or_insert_with(|| Owner {
                table: new(),
                last_use: now,
            });
        owner.last_use = now;
        let before = owner.table.producer_count();
        let result = run(&mut owner.table);
        self.known += owner.table.producer_count().saturating_sub(before);
        if self.known > self.limit {
            let mut tables: Vec<_> = self.owners.values_mut().collect();
            for owner in &mut tables {
                owner.table.forget_expired(now);
            }
            let tables = tables.into_iter().map(|owner| &mut owner.table);
            self.known = limit_producers(tables, self.limit);
        }
        result
    }

    /// Removes the table that nobody has used for the longest time.
    fn remove_oldest(&mut self) {
        let oldest = self.owners.iter().min_by_key(|(_, owner)| owner.last_use);
        if let Some(name) = oldest.map(|(name, _)| name.clone()) {
            self.owners.remove(&name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_limit(max_producers: usize) -> RecentMessages {
        RecentMessages::new(DedupConfig {
            max_producers,
            ..DedupConfig::default()
        })
    }

    /// Publishes a message with an id, and one with a number. Says whether they were known, and remembers them if not.
    fn publish(
        recent: &mut RecentMessages,
        stream: &str,
        producer_id: &str,
        now: u64,
    ) -> [bool; 2] {
        [None, Some(7)].map(|seq| {
            let message = DedupRequest {
                producer_id: producer_id.as_bytes(),
                epoch: 0,
                msg_id: b"id",
                seq,
                after: None,
            };
            let is_known = match recent.check(stream, &message, now) {
                Recent::Id(decision) => matches!(decision, DedupDecision::Duplicate { .. }),
                Recent::Number(decision) => matches!(decision, SeqDecision::Duplicate { .. }),
            };
            if !is_known {
                recent.record(stream, &message, Offset::ZERO, now);
            }
            is_known
        })
    }

    /// However many producers and streams a tenant has, it only loses those of its own.
    #[test]
    fn a_tenant_does_not_make_the_others_lose_their_producers() {
        let mut recent = with_limit(16);
        let quiet = [
            ("acme", "p"),
            ("acme/a", "p"),
            ("acme/a", "q"),
            ("acme/b", "p"),
            ("globex/a", "p"),
        ];
        for (stream, producer_id) in quiet {
            assert_eq!(publish(&mut recent, stream, producer_id, 0), [false; 2]);
        }
        for number in 1..200 {
            // Now it has many producers in one stream, now many streams with one each.
            let (stream, producer_id) = if number < 100 {
                (0, number)
            } else {
                (number, 0)
            };
            let (stream, producer_id) = (format!("flood/{stream}"), producer_id.to_string());
            let is_known = publish(&mut recent, &stream, &producer_id, number);
            assert_eq!(is_known, [false; 2]);
            assert_eq!(
                publish(&mut recent, &stream, &producer_id, number),
                [true; 2]
            );
            assert!(recent.counts().into_iter().all(|count| count <= 16));
        }
        for (stream, producer_id) in quiet {
            let is_known = publish(&mut recent, stream, producer_id, 200);
            assert_eq!(is_known, [true; 2], "{stream}, {producer_id}");
        }
    }

    /// A producer whose ids are too old to count takes the place of nobody.
    #[test]
    fn producers_without_ids_go_first() {
        const WINDOW: u64 = ironbus_core::dedup::DEFAULT_WINDOW_NANOS;
        let mut recent = with_limit(4);
        for producer_id in ["p", "q"] {
            publish(&mut recent, "quiet", producer_id, 0);
        }
        let mut publish = |producer_id| publish(&mut recent, "busy", producer_id, WINDOW)[0];
        for is_known in [false, true] {
            for producer_id in ["p", "q", "r", "s"] {
                assert_eq!(publish(producer_id), is_known, "{producer_id}");
            }
        }
    }

    /// Without tenants, each stream counts for itself. If there are too many, those are forgotten that nobody has published
    /// to for the longest time.
    #[test]
    fn the_streams_that_were_used_last_are_known() {
        let mut recent = with_limit(4);
        for number in 0..20 {
            assert_eq!(
                publish(&mut recent, &number.to_string(), "p", number),
                [false; 2]
            );
            // This one is always in use.
            let is_known = publish(&mut recent, "", "p", number);
            assert_eq!(is_known, [number > 0; 2]);
            assert!(recent.counts().into_iter().all(|count| count <= 4));
        }
        for number in (0..20).rev() {
            let is_known = publish(&mut recent, &number.to_string(), "p", 20);
            assert_eq!(is_known, [number >= 17; 2], "{number}");
        }
    }
}
