// SPDX-License-Identifier: MIT OR Apache-2.0
//! The transactions that the broker knows (#640): the open ones, with what is due for them, and what became of the others.
//!
//! A producer can store a message that no consumer gets yet: it *prepares* a transaction. Then it does something of its own.
//! If that has worked, it *commits* the transaction, and the message goes to its stream. Otherwise, it *rolls it back*, and the
//! message is discarded.
//!
//! ```text
//!            its message is in its stream       this is written down
//! prepare --> Open ------------------> Stored ----------------------> Committed
//!               |         this is written down
//!               +---------------------------------------------------> RolledBack
//! ```
//!
//! - A result never changes. A producer that got no answer can send the same request again, and hears the same result.
//! - A producer can end before its transaction does. So if a transaction has been open for a while, the broker asks what
//!   became of it. Any producer of the group that has prepared it can answer. If nobody does, the transaction is rolled back in
//!   the end ([`TxnConfig::timeout_ms`]): the broker must not deliver a message that its producer may have given up.
//! - The broker remembers the results of the last transactions, and refuses their ids for new ones. It does not know older ones.
//!
//! This module holds no messages, does no IO and reads no clock. The times are nanoseconds of a clock that never goes back.

use crate::types::Offset;
use std::collections::{BTreeSet, HashMap};

/// How many transactions can be open at the same time, unless the operator says something else.
pub const DEFAULT_MAX_PREPARED: usize = 65_536;

/// Of how many transactions the broker remembers the result, at most.
pub const DEFAULT_MAX_RESULTS: usize = 65_536;

/// Of how many it remembers the result at least, even if only few can be open.
const MIN_RESULTS: usize = 1024;

/// How long a transaction can be open, unless the operator says something else: 15 minutes.
pub const DEFAULT_TXN_TIMEOUT_MS: u64 = 15 * 60 * 1000;

/// How long a transaction is open before the broker asks for the first time what became of it: 30 seconds. The work of a
/// producer normally takes less time.
const ASK_AFTER_NANOS: u64 = 30 * 1_000_000_000;

const NANOS_PER_MILLI: u64 = 1_000_000;

/// The limits for transactions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxnConfig {
    /// How many transactions can be open at the same time. It is at least 1.
    pub max_prepared: usize,
    /// How many bytes the messages of all open transactions can have together, or 0 for no such limit.
    pub max_prepared_bytes: u64,
    /// Of how many transactions the result is remembered. It is at least 1.
    pub max_results: usize,
    /// How long a transaction can be open before it is rolled back, or 0 for no such limit.
    pub timeout_ms: u64,
}

impl Default for TxnConfig {
    fn default() -> TxnConfig {
        TxnConfig {
            max_prepared: DEFAULT_MAX_PREPARED,
            max_prepared_bytes: 0,
            max_results: DEFAULT_MAX_RESULTS,
            timeout_ms: DEFAULT_TXN_TIMEOUT_MS,
        }
    }
}

impl TxnConfig {
    /// Of how many transactions a broker has to remember the result if so many can be open at the same time
    /// ([`TxnConfig::max_results`]). A producer that has got no answer tries again soon, so as many are enough. There are limits
    /// for this, because each result takes memory for a long time.
    #[must_use]
    pub fn results_for(max_prepared: usize) -> usize {
        max_prepared.clamp(MIN_RESULTS, DEFAULT_MAX_RESULTS)
    }

    fn timeout_nanos(&self) -> u64 {
        match self.timeout_ms {
            0 => u64::MAX,
            millis => millis.saturating_mul(NANOS_PER_MILLI),
        }
    }

    /// If the timeout is short, the producers are asked before it all the same.
    fn ask_after_nanos(&self) -> u64 {
        ASK_AFTER_NANOS.min(self.timeout_nanos() / 2)
    }

    /// After this time, the broker tries again what has not led to anything.
    fn again_after_nanos(&self) -> u64 {
        self.ask_after_nanos() / 2
    }
}

/// What became of a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnOutcome {
    /// Its message is in its stream, at this offset.
    Committed(Offset),
    /// Its message was discarded.
    RolledBack,
}

impl core::fmt::Display for TxnOutcome {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            TxnOutcome::Committed(_) => "committed",
            TxnOutcome::RolledBack => "rolled back",
        })
    }
}

/// How far a transaction is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnState {
    /// Nobody has said yet what becomes of it.
    Open,
    /// Its message is in its stream, at this offset. So it is committed, only that this is not written down yet.
    Stored(Offset),
    /// It has ended, and this is written down.
    Ended(TxnOutcome),
}

/// What a producer wants that prepares a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrepareDecision {
    /// A new transaction. Its message has to be stored.
    New,
    /// The transaction is open already. Either the producer has got no answer and tries again, or the id is in use for another
    /// message.
    Repeated,
}

/// Why something cannot be done with a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnError {
    /// The broker does not know the transaction. It was never prepared, or it has ended a long time ago.
    UnknownTxn,
    /// The transaction has ended with the other result, and that never changes.
    AlreadyResolved {
        /// What became of it.
        outcome: TxnOutcome,
    },
    /// The id belongs to a transaction that has ended. A new one needs another id.
    TxnIdSpent {
        /// What became of that transaction.
        outcome: TxnOutcome,
    },
    /// The id belongs to an open transaction with another message.
    TxnIdInUse,
    /// There are too many open transactions.
    TooManyPrepared {
        /// How many there can be.
        cap: usize,
    },
    /// The messages of the open transactions take too much memory.
    TooManyPreparedBytes {
        /// How many bytes they can have together.
        budget: u64,
    },
}

impl core::fmt::Display for TxnError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            TxnError::UnknownTxn => {
                f.write_str("the transaction is unknown: it was never prepared, or it ended long ago")
            }
            TxnError::AlreadyResolved { outcome } => {
                write!(f, "the transaction is {outcome} already, and this cannot change")
            }
            TxnError::TxnIdSpent { outcome } => write!(
                f,
                "the id belongs to a transaction that is {outcome} already; a new one needs another id"
            ),
            TxnError::TxnIdInUse => {
                f.write_str("the id belongs to an open transaction with another message")
            }
            TxnError::TooManyPrepared { cap } => write!(
                f,
                "there are {cap} open transactions, and there cannot be more; try again when some have ended"
            ),
            TxnError::TooManyPreparedBytes { budget } => write!(
                f,
                "the messages of the open transactions would have more than {budget} bytes; try again when some have ended"
            ),
        }
    }
}

impl std::error::Error for TxnError {}

/// A transaction that has not ended.
#[derive(Clone, Debug)]
struct OpenTxn {
    /// The producers that can say what became of it. If this is empty, nobody can be asked.
    group: Vec<u8>,
    /// Where its message is, if it is in its stream already. Then nobody needs to be asked.
    stored_at: Option<Offset>,
    /// When its producers are asked next.
    asks_at: u64,
    /// When the broker ends it itself.
    ends_at: u64,
}

impl OpenTxn {
    fn can_ask(&self) -> bool {
        self.stored_at.is_none() && !self.group.is_empty()
    }
}

/// When something is due, and for which transaction.
type Due = BTreeSet<(u64, Vec<u8>)>;

/// All transactions that the broker knows.
#[derive(Debug, Default)]
pub struct TxnTable {
    config: TxnConfig,
    open: HashMap<Vec<u8>, OpenTxn>,
    /// For each group, when its producers are asked about which transaction.
    questions: HashMap<Vec<u8>, Due>,
    /// When the broker ends which open transaction itself.
    ends: Due,
    /// The transactions that have ended, and when that was.
    ended: HashMap<Vec<u8>, (TxnOutcome, u64)>,
    /// The same, the oldest first.
    by_age: Due,
    /// How long the ids of these are together.
    ended_id_bytes: usize,
}

impl TxnTable {
    /// A table without transactions.
    #[must_use]
    pub fn new(config: TxnConfig) -> TxnTable {
        let mut table = TxnTable::default();
        table.set_config(config, 0);
        table
    }

    /// The limits.
    #[must_use]
    pub fn config(&self) -> TxnConfig {
        self.config
    }

    /// Changes the limits. The times of the open transactions begin anew. If there are too many of these now, they stay, and
    /// there are no new ones until some have ended.
    pub fn set_config(&mut self, config: TxnConfig, now: u64) {
        self.config = TxnConfig {
            max_prepared: config.max_prepared.max(1),
            max_results: config.max_results.max(1),
            ..config
        };
        let open: Vec<Vec<u8>> = self.open.keys().cloned().collect();
        for txn_id in open {
            self.restart_time(&txn_id, now);
        }
    }

    /// When something that has not led to anything is tried again.
    fn next_try(&self, now: u64) -> u64 {
        now.saturating_add(self.config.again_after_nanos())
    }

    /// When the producers of a transaction are asked for the first time, and when it ends, if it is prepared now.
    fn first_times(&self, now: u64) -> (u64, u64) {
        let after = |nanos: u64| now.saturating_add(nanos);
        (
            after(self.config.ask_after_nanos()),
            after(self.config.timeout_nanos()),
        )
    }

    /// How many transactions have not ended.
    #[must_use]
    pub fn open_count(&self) -> usize {
        self.open.len()
    }

    /// Whether this transaction has not ended.
    #[must_use]
    pub fn is_open(&self, txn_id: &[u8]) -> bool {
        self.open.contains_key(txn_id)
    }

    /// The ids of the transactions that have not ended.
    pub fn open_ids(&self) -> impl Iterator<Item = &[u8]> {
        self.open.keys().map(Vec::as_slice)
    }

    /// The transactions that have ended and are still remembered, the oldest first: their ids, what became of them, and when.
    pub fn results(&self) -> impl Iterator<Item = (&[u8], TxnOutcome, u64)> {
        self.by_age.iter().filter_map(|(at, txn_id)| {
            let (outcome, _) = self.ended.get(txn_id)?;
            Some((txn_id.as_slice(), *outcome, *at))
        })
    }

    /// What became of a transaction that has ended, and when, or `None` if it is open or unknown.
    #[must_use]
    pub fn result(&self, txn_id: &[u8]) -> Option<(TxnOutcome, u64)> {
        self.ended.get(txn_id).copied()
    }

    /// How many transactions have ended and are still remembered.
    #[must_use]
    pub fn result_count(&self) -> usize {
        self.ended.len()
    }

    /// How many bytes the ids of these transactions have together.
    #[must_use]
    pub fn result_id_bytes(&self) -> usize {
        self.ended_id_bytes
    }

    /// How far a transaction is, or `None` if it is unknown.
    #[must_use]
    pub fn state(&self, txn_id: &[u8]) -> Option<TxnState> {
        if let Some(txn) = self.open.get(txn_id) {
            return Some(txn.stored_at.map_or(TxnState::Open, TxnState::Stored));
        }
        let (outcome, _) = self.ended.get(txn_id)?;
        Some(TxnState::Ended(*outcome))
    }

    /// The producers that can say what became of an open transaction, or `None` if nobody can.
    #[must_use]
    pub fn group_of(&self, txn_id: &[u8]) -> Option<&[u8]> {
        let txn = self.open.get(txn_id)?;
        Some(txn.group.as_slice()).filter(|group| !group.is_empty())
    }

    /// Whether a transaction with this id can be prepared, and whether it is a new one.
    ///
    /// # Errors
    /// [`TxnError::TxnIdSpent`] or [`TxnError::TooManyPrepared`].
    pub fn check_prepare(&self, txn_id: &[u8]) -> Result<PrepareDecision, TxnError> {
        match self.state(txn_id) {
            Some(TxnState::Ended(outcome)) => Err(TxnError::TxnIdSpent { outcome }),
            Some(_) => Ok(PrepareDecision::Repeated),
            None if self.open.len() >= self.config.max_prepared => Err(TxnError::TooManyPrepared {
                cap: self.config.max_prepared,
            }),
            None => Ok(PrepareDecision::New),
        }
    }

    /// Says that a transaction is open from now on. Its message is on the disk. The producers of `group` can say what becomes of
    /// it. If the group is empty, only the one can that knows the id.
    pub fn prepare(&mut self, txn_id: &[u8], group: &[u8], now: u64) {
        self.forget_result(txn_id);
        let (asks_at, ends_at) = self.first_times(now);
        let txn = OpenTxn {
            group: group.to_vec(),
            stored_at: None,
            asks_at,
            ends_at,
        };
        self.take(txn_id);
        self.put(txn_id, txn);
    }

    /// Gives an open transaction as much time as a new one, because there was a sign of life from its producer. If its message is
    /// in its stream already, nothing changes: nobody has to end it any more.
    pub fn restart_time(&mut self, txn_id: &[u8], now: u64) {
        let (asks_at, ends_at) = self.first_times(now);
        self.change(txn_id, |txn| {
            if txn.stored_at.is_none() {
                (txn.asks_at, txn.ends_at) = (asks_at, ends_at);
            }
        });
    }

    /// Says that other producers can say now what becomes of an open transaction.
    pub fn set_group(&mut self, txn_id: &[u8], group: &[u8]) {
        self.change(txn_id, |txn| txn.group = group.to_vec());
    }

    /// Says that the message of an open transaction is in its stream now. If this cannot be written down at once, the broker
    /// tries it again after a while.
    pub fn set_stored(&mut self, txn_id: &[u8], offset: Offset, now: u64) {
        let ends_at = self.next_try(now);
        self.change(txn_id, |txn| {
            txn.stored_at = Some(offset);
            txn.ends_at = ends_at;
        });
    }

    /// The time that the next result gets if it is `now_ms`, in milliseconds since 1970. Each result is newer than all others,
    /// also if somebody has set back the clock: otherwise, it could be forgotten at once.
    #[must_use]
    pub fn next_result_time(&self, now_ms: u64) -> u64 {
        let newest = self.by_age.last();
        newest.map_or(now_ms, |(at, _)| now_ms.max(at.saturating_add(1)))
    }

    /// Says that a transaction has ended, and that this is on the disk with the time `at` ([`TxnTable::next_result_time`]). The
    /// oldest results are forgotten first.
    pub fn end(&mut self, txn_id: &[u8], outcome: TxnOutcome, at: u64) {
        self.take(txn_id);
        self.forget_result(txn_id);
        self.ended.insert(txn_id.to_vec(), (outcome, at));
        self.by_age.insert((at, txn_id.to_vec()));
        self.ended_id_bytes += txn_id.len();
        while self.ended.len() > self.config.max_results {
            let Some((_, oldest)) = self.by_age.first().cloned() else {
                break;
            };
            self.forget_result(&oldest);
        }
    }

    /// The transactions whose producers have to be asked now, if they belong to `group`: at most `max`, and those first that have
    /// waited the longest. The producers are asked about them again after a while.
    pub fn questions(&mut self, group: &[u8], now: u64, max: usize) -> Vec<Vec<u8>> {
        let due = self
            .questions
            .get(group)
            .map(|due| first_due(due, now, max));
        let due = due.unwrap_or_default();
        let next = self.next_try(now);
        for txn_id in &due {
            self.change(txn_id, |txn| txn.asks_at = next);
        }
        due
    }

    /// The transactions that the broker has to end now, because nobody has ended them in time: at most `max`, and those first
    /// that are due for the longest time. If this fails, they are due again after a while.
    pub fn overdue(&mut self, now: u64, max: usize) -> Vec<Vec<u8>> {
        let due = first_due(&self.ends, now, max);
        let next = self.next_try(now);
        for txn_id in &due {
            self.change(txn_id, |txn| txn.ends_at = next);
        }
        due
    }

    /// When [`TxnTable::overdue`] finds something again, or `None` if no transaction is open.
    #[must_use]
    pub fn next_overdue(&self) -> Option<u64> {
        self.ends.first().map(|(at, _)| *at)
    }

    /// Changes an open transaction, and what is due for it.
    fn change(&mut self, txn_id: &[u8], change: impl FnOnce(&mut OpenTxn)) {
        if let Some(mut txn) = self.take(txn_id) {
            change(&mut txn);
            self.put(txn_id, txn);
        }
    }

    fn put(&mut self, txn_id: &[u8], txn: OpenTxn) {
        self.ends.insert((txn.ends_at, txn_id.to_vec()));
        if txn.can_ask() {
            let questions = self.questions.entry(txn.group.clone()).or_default();
            questions.insert((txn.asks_at, txn_id.to_vec()));
        }
        self.open.insert(txn_id.to_vec(), txn);
    }

    fn take(&mut self, txn_id: &[u8]) -> Option<OpenTxn> {
        let txn = self.open.remove(txn_id)?;
        self.ends.remove(&(txn.ends_at, txn_id.to_vec()));
        if let Some(questions) = self.questions.get_mut(&txn.group) {
            questions.remove(&(txn.asks_at, txn_id.to_vec()));
            if questions.is_empty() {
                self.questions.remove(&txn.group);
            }
        }
        Some(txn)
    }

    fn forget_result(&mut self, txn_id: &[u8]) {
        if let Some((_, at)) = self.ended.remove(txn_id) {
            self.by_age.remove(&(at, txn_id.to_vec()));
            self.ended_id_bytes -= txn_id.len();
        }
    }
}

/// The first `max` transactions for which something is due at `now`.
fn first_due(due: &Due, now: u64, max: usize) -> Vec<Vec<u8>> {
    let is_due = |(at, _): &&(u64, Vec<u8>)| *at <= now;
    let due = due.iter().take_while(is_due).take(max);
    due.map(|(_, txn_id)| txn_id.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const SECOND: u64 = 1_000_000_000;
    const COMMITTED: TxnOutcome = TxnOutcome::Committed(Offset::new(7));

    fn table() -> TxnTable {
        TxnTable::new(TxnConfig::default())
    }

    fn table_with_timeout(timeout_ms: u64) -> TxnTable {
        TxnTable::new(TxnConfig {
            timeout_ms,
            ..TxnConfig::default()
        })
    }

    #[test]
    fn a_result_never_changes() {
        for outcome in [COMMITTED, TxnOutcome::RolledBack] {
            let mut table = table();
            assert_eq!(table.state(b"id"), None);
            assert_eq!(table.check_prepare(b"id"), Ok(PrepareDecision::New));
            table.prepare(b"id", b"", 0);
            assert_eq!(table.state(b"id"), Some(TxnState::Open));
            assert_eq!(table.check_prepare(b"id"), Ok(PrepareDecision::Repeated));
            if outcome == COMMITTED {
                table.set_stored(b"id", Offset::new(7), 0);
                assert_eq!(table.state(b"id"), Some(TxnState::Stored(Offset::new(7))));
                assert_eq!(table.check_prepare(b"id"), Ok(PrepareDecision::Repeated));
            }
            table.end(b"id", outcome, 0);
            // There is nothing to change in one that has ended.
            table.set_stored(b"id", Offset::new(8), 0);
            table.set_group(b"id", b"group");
            assert_eq!(table.state(b"id"), Some(TxnState::Ended(outcome)));
            assert_eq!(table.group_of(b"id"), None);
            assert_eq!(table.open_count(), 0);
            let spent = TxnError::TxnIdSpent { outcome };
            assert_eq!(table.check_prepare(b"id"), Err(spent));
        }
    }

    #[test]
    fn only_so_many_transactions_can_be_open() {
        for (max_prepared, most) in [(0, 1), (1, 1), (3, 3_u8)] {
            let config = TxnConfig {
                max_prepared,
                ..TxnConfig::default()
            };
            let cap = usize::from(most);
            let mut table = TxnTable::new(config);
            for id in 0..5 {
                let expected = if id < most {
                    Ok(PrepareDecision::New)
                } else {
                    Err(TxnError::TooManyPrepared { cap })
                };
                assert_eq!(table.check_prepare(&[id]), expected);
                // A start takes over what there is.
                table.prepare(&[id], b"", 0);
            }
            assert_eq!(table.open_count(), 5);
            // The producers of those that are open can still repeat what they have said.
            assert_eq!(table.check_prepare(&[4]), Ok(PrepareDecision::Repeated));
            for id in 0..5 - most {
                table.end(&[id], TxnOutcome::RolledBack, 0);
                let refused = Err(TxnError::TooManyPrepared { cap });
                assert_eq!(table.check_prepare(b"new"), refused);
            }
            table.end(&[4], COMMITTED, 0);
            assert_eq!(table.check_prepare(b"new"), Ok(PrepareDecision::New));
        }
    }

    #[test]
    fn producers_are_asked_until_the_transaction_ends() {
        let mut table = table();
        let start = 100 * SECOND;
        table.prepare(b"id", b"group", start);
        let end = start + 900 * SECOND;
        let mut asked_after = Vec::new();
        let mut now = start;
        while table.overdue(now, 10).is_empty() {
            assert!(now < end);
            assert!(table.questions(b"other", now, 10).is_empty());
            if table.questions(b"group", now, 10) == [b"id"] {
                asked_after.push((now - start) / SECOND);
                // Not again at once.
                assert!(table.questions(b"group", now, 10).is_empty());
            }
            now += SECOND;
        }
        assert_eq!(now, end);
        assert_eq!(asked_after, (30..900).step_by(15).collect::<Vec<_>>());
        // If it could not be rolled back, this is tried again.
        assert!(table.overdue(end, 10).is_empty());
        assert!(table.overdue(end + 15 * SECOND - 1, 10).is_empty());
        assert_eq!(table.overdue(end + 15 * SECOND, 10), [b"id"]);
        table.end(b"id", TxnOutcome::RolledBack, 0);
        assert!(table.overdue(u64::MAX, 10).is_empty());
        assert!(table.questions(b"group", u64::MAX, 10).is_empty());
    }

    #[test]
    fn producers_are_asked_before_a_short_timeout() {
        const MILLI: u64 = 1_000_000;
        let mut table = table_with_timeout(1);
        table.prepare(b"id", b"group", 0);
        assert!(table.questions(b"group", MILLI / 2 - 1, 10).is_empty());
        assert_eq!(table.questions(b"group", MILLI / 2, 10), [b"id"]);
        assert_eq!(table.questions(b"group", MILLI * 3 / 4, 10), [b"id"]);
        assert!(table.overdue(MILLI - 1, 10).is_empty());
        assert_eq!(table.overdue(MILLI, 10), [b"id"]);
    }

    #[test]
    fn without_a_timeout_a_transaction_stays_open() {
        let mut table = table_with_timeout(0);
        table.prepare(b"id", b"group", SECOND);
        assert!(table.questions(b"group", 31 * SECOND - 1, 10).is_empty());
        assert_eq!(table.questions(b"group", 31 * SECOND, 10), [b"id"]);
        assert!(table.overdue(u64::MAX - 1, 10).is_empty());
    }

    /// The broker knows what became of it, and only has to write it down.
    #[test]
    fn nobody_is_asked_about_a_message_that_is_stored() {
        // Also not if the group changes, or if the limits do.
        let changes: [fn(&mut TxnTable); 3] = [
            |_| {},
            |table| table.set_group(b"id", b"group"),
            |table| table.set_config(TxnConfig::default(), SECOND),
        ];
        for change in changes {
            let mut table = table();
            table.prepare(b"id", b"group", 0);
            table.set_stored(b"id", Offset::new(7), SECOND);
            change(&mut table);
            assert!(table.questions(b"group", u64::MAX, 10).is_empty());
            assert!(table.overdue(16 * SECOND - 1, 10).is_empty());
            assert_eq!(table.overdue(16 * SECOND, 10), [b"id"]);
            assert_eq!(table.state(b"id"), Some(TxnState::Stored(Offset::new(7))));
        }
    }

    /// Its producer could not hear the result again if it has got no answer.
    #[test]
    fn a_new_result_is_not_forgotten_first() {
        let mut table = TxnTable::new(TxnConfig {
            max_results: 2,
            ..TxnConfig::default()
        });
        assert_eq!(table.next_result_time(1_000), 1_000);
        // The clock goes on, stands still, and is set back.
        for (id, now, at) in [
            (9, 1_000, 1_000),
            (8, 1_000, 1_001),
            (7, 5, 1_002),
            (6, 2_000, 2_000),
        ] {
            assert_eq!(table.next_result_time(now), at);
            table.end(&[id], COMMITTED, at);
            assert_eq!(table.state(&[id]), Some(TxnState::Ended(COMMITTED)));
            assert_eq!(table.state(&[id + 2]), None);
        }
        table.end(b"last", COMMITTED, u64::MAX);
        assert_eq!(table.next_result_time(0), u64::MAX);
    }

    #[test]
    fn new_limits_hold_for_open_transactions() {
        let mut table = table_with_timeout(0);
        for (id, now) in [(b"1", 0), (b"2", SECOND)] {
            table.prepare(id, b"group", now);
        }
        let config = TxnConfig {
            max_prepared: 1,
            timeout_ms: 10_000,
            ..TxnConfig::default()
        };
        table.set_config(config, 5 * SECOND);
        assert_eq!(table.config(), config);
        assert_eq!(table.questions(b"group", 10 * SECOND, 10), [b"1", b"2"]);
        assert!(table.overdue(15 * SECOND - 1, 10).is_empty());
        assert_eq!(table.overdue(15 * SECOND, 10), [b"1", b"2"]);
        assert!(table.check_prepare(b"3").is_err());
    }

    /// These texts go to clients.
    #[test]
    fn errors_say_what_is_wrong() {
        let outcome = COMMITTED;
        let texts = [
            (TxnError::UnknownTxn, "never prepared"),
            (
                TxnError::AlreadyResolved { outcome },
                "is committed already",
            ),
            (TxnError::TxnIdSpent { outcome }, "needs another id"),
            (TxnError::TxnIdInUse, "another message"),
            (TxnError::TooManyPrepared { cap: 5 }, "there are 5 open"),
            (TxnError::TooManyPreparedBytes { budget: 6 }, "than 6 bytes"),
        ];
        for (error, text) in texts {
            assert!(error.to_string().contains(text), "{error}");
        }
        assert_eq!(TxnOutcome::RolledBack.to_string(), "rolled back");
    }

    /// Something that happens to a table.
    #[derive(Clone, Debug)]
    enum Step {
        Prepare(u8, u8),
        RestartTime(u8),
        SetGroup(u8, u8),
        SetStored(u8),
        End(u8, TxnOutcome, u64),
        Ask(u8, usize),
        Overdue(usize),
        Wait(u64),
        SetConfig(TxnConfig),
    }

    fn a_config() -> impl Strategy<Value = TxnConfig> {
        (1_usize..8, 1_usize..8, 0_u64..5).prop_map(|(max_prepared, max_results, timeout_ms)| {
            TxnConfig {
                max_prepared,
                max_results,
                timeout_ms,
                max_prepared_bytes: 0,
            }
        })
    }

    fn a_step() -> impl Strategy<Value = Step> {
        let outcome = prop_oneof![Just(COMMITTED), Just(TxnOutcome::RolledBack)];
        prop_oneof![
            4 => (0_u8..12, 0_u8..3).prop_map(|(id, group)| Step::Prepare(id, group)),
            1 => (0_u8..12).prop_map(Step::RestartTime),
            1 => (0_u8..12, 0_u8..3).prop_map(|(id, group)| Step::SetGroup(id, group)),
            2 => (0_u8..12).prop_map(Step::SetStored),
            2 => (0_u8..12, outcome, 0_u64..9).prop_map(|(id, how, at)| Step::End(id, how, at)),
            3 => (0_u8..3, 0_usize..4).prop_map(|(group, max)| Step::Ask(group, max)),
            3 => (0_usize..4).prop_map(Step::Overdue),
            4 => (0_u64..2_000_000).prop_map(Step::Wait),
            1 => a_config().prop_map(Step::SetConfig),
        ]
    }

    /// The group with this number. The first one is empty: nobody can be asked.
    fn group(number: u8) -> Vec<u8> {
        vec![b'g'; number.into()]
    }

    /// The same as a [`TxnTable`], only slower.
    #[derive(Default)]
    struct Model {
        open: Vec<(Vec<u8>, OpenTxn)>,
        ended: Vec<(u64, Vec<u8>, TxnOutcome)>,
    }

    impl Model {
        fn find(&mut self, id: u8) -> Option<&mut OpenTxn> {
            let mut open = self.open.iter_mut();
            open.find(|(other, _)| *other == [id]).map(|(_, txn)| txn)
        }

        /// The first `max` for which `due` returns a time that has come.
        fn first(
            &self,
            max: usize,
            now: u64,
            due: impl Fn(&OpenTxn) -> Option<u64>,
        ) -> Vec<Vec<u8>> {
            let open = self.open.iter();
            let due = open.filter_map(|(id, txn)| Some((due(txn).filter(|at| *at <= now)?, id)));
            let mut due: Vec<_> = due.collect();
            due.sort();
            due.into_iter()
                .take(max)
                .map(|(_, id)| id.clone())
                .collect()
        }
    }

    proptest! {
        #[test]
        fn a_table_does_the_same_as_a_simple_one(
            config in a_config(),
            steps in proptest::collection::vec(a_step(), 1..120),
        ) {
            let mut table = TxnTable::new(config);
            let mut model = Model::default();
            let mut now = 0;
            let mut config = config;
            for step in steps {
                let first = (now + config.ask_after_nanos(), now.saturating_add(config.timeout_nanos()));
                let next = now + config.again_after_nanos();
                match step {
                    Step::Prepare(id, number) => {
                        let decision = table.check_prepare(&[id]);
                        let is_open = model.find(id).is_some();
                        let result = model.ended.iter().find(|(_, other, _)| *other == [id]);
                        let expected = match result {
                            Some((_, _, outcome)) => Err(TxnError::TxnIdSpent { outcome: *outcome }),
                            None if is_open => Ok(PrepareDecision::Repeated),
                            None if model.open.len() >= config.max_prepared => {
                                Err(TxnError::TooManyPrepared { cap: config.max_prepared })
                            }
                            None => Ok(PrepareDecision::New),
                        };
                        prop_assert_eq!(decision, expected);
                        // A start does not ask, and there can be a second record with the same id in the log.
                        table.prepare(&[id], &group(number), now);
                        model.open.retain(|(other, _)| *other != [id]);
                        model.ended.retain(|(_, other, _)| *other != [id]);
                        let (asks_at, ends_at) = first;
                        let txn = OpenTxn { group: group(number), stored_at: None, asks_at, ends_at };
                        model.open.push((vec![id], txn));
                    }
                    Step::RestartTime(id) => {
                        table.restart_time(&[id], now);
                        if let Some(txn) = model.find(id).filter(|txn| txn.stored_at.is_none()) {
                            (txn.asks_at, txn.ends_at) = first;
                        }
                    }
                    Step::SetGroup(id, number) => {
                        table.set_group(&[id], &group(number));
                        if let Some(txn) = model.find(id) {
                            txn.group = group(number);
                        }
                    }
                    Step::SetStored(id) => {
                        table.set_stored(&[id], Offset::new(id.into()), now);
                        if let Some(txn) = model.find(id) {
                            txn.stored_at = Some(Offset::new(id.into()));
                            txn.ends_at = next;
                        }
                    }
                    Step::End(id, outcome, at) => {
                        table.end(&[id], outcome, at);
                        model.open.retain(|(other, _)| *other != [id]);
                        model.ended.retain(|(_, other, _)| *other != [id]);
                        model.ended.push((at, vec![id], outcome));
                        model.ended.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
                        let too_many = model.ended.len().saturating_sub(config.max_results);
                        model.ended.drain(..too_many);
                    }
                    Step::Ask(number, max) => {
                        let expected = model.first(max, now, |txn| {
                            let is_asked = txn.stored_at.is_none() && number > 0;
                            (is_asked && txn.group == group(number)).then_some(txn.asks_at)
                        });
                        prop_assert_eq!(&table.questions(&group(number), now, max), &expected);
                        for id in expected {
                            model.find(id[0]).unwrap().asks_at = next;
                        }
                    }
                    Step::Overdue(max) => {
                        let expected = model.first(max, now, |txn| Some(txn.ends_at));
                        prop_assert_eq!(&table.overdue(now, max), &expected);
                        for id in expected {
                            model.find(id[0]).unwrap().ends_at = next;
                        }
                    }
                    Step::Wait(nanos) => now += nanos,
                    Step::SetConfig(new) => {
                        config = new;
                        table.set_config(config, now);
                        let (asks_at, ends_at) = (now + config.ask_after_nanos(), now.saturating_add(config.timeout_nanos()));
                        for (_, txn) in model.open.iter_mut().filter(|(_, txn)| txn.stored_at.is_none()) {
                            (txn.asks_at, txn.ends_at) = (asks_at, ends_at);
                        }
                    }
                }

                let next = model.open.iter().map(|(_, txn)| txn.ends_at).min();
                prop_assert_eq!(table.next_overdue(), next);
                prop_assert_eq!(table.open_count(), model.open.len());
                prop_assert_eq!(table.open_ids().count(), model.open.len());
                for (id, txn) in &model.open {
                    let state = txn.stored_at.map_or(TxnState::Open, TxnState::Stored);
                    prop_assert_eq!(table.state(id), Some(state));
                    let known = Some(txn.group.as_slice()).filter(|group| !group.is_empty());
                    prop_assert_eq!(table.group_of(id), known);
                }
                let open = model.open.iter().filter(|(id, _)| table.is_open(id)).count();
                prop_assert_eq!(open, model.open.len());
                prop_assert!(!model.ended.iter().any(|(_, id, _)| table.is_open(id)));
                let results: Vec<_> = table.results().map(|(id, how, at)| (at, id.to_vec(), how)).collect();
                prop_assert_eq!(&results, &model.ended);
                for (at, id, outcome) in &model.ended {
                    prop_assert_eq!(table.state(id), Some(TxnState::Ended(*outcome)));
                    prop_assert_eq!(table.result(id), Some((*outcome, *at)));
                }
                prop_assert_eq!(table.result_count(), model.ended.len());
                let id_bytes: usize = model.ended.iter().map(|(_, id, _)| id.len()).sum();
                prop_assert_eq!(table.result_id_bytes(), id_bytes);
                // Nothing is left of those that have ended.
                prop_assert_eq!(table.ends.len(), model.open.len());
                let asked = model.open.iter().filter(|(_, txn)| txn.can_ask()).count();
                prop_assert_eq!(table.questions.values().map(BTreeSet::len).sum::<usize>(), asked);
                prop_assert!(table.questions.values().all(|due| !due.is_empty()));
            }
        }
    }
}
