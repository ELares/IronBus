// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages with numbers from their producers (#638). None of them is stored twice, also not if the broker crashes before the
//! producer gets its answer: each one says in the log who has published it, and as which of its messages
//! ([`ironbus_storage::producers`]).
//!
//! The commit of a transaction does the same. It stores the message as number 0 of a producer that only this transaction
//! has. So if the broker crashes before it has written down that the transaction is committed, the next commit finds the
//! message in the log, and stores no second one.

use super::{AppendOutcome, Engine, EngineError};
use ironbus_core::clock::Clock;
use ironbus_core::codec::BodyChecksums;
use ironbus_core::producer_mark::ProducerMark;
use ironbus_core::producer_seq::SeqDecision;
use ironbus_core::txn::{TxnError, TxnState};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::Append;
use ironbus_storage::txn::{HalfMessage, TxnStore};

/// What the ids begin with that only the broker itself uses.
const RESERVED_PREFIX: &[u8] = b"\x00ironbus-";

/// What the ids of the producers begin with that belong to transactions.
const TXN_PREFIX: &[u8] = b"\x00ironbus-txn:";

/// The producer that stores the message of a transaction.
pub(super) fn producer_of_txn(txn_id: &[u8]) -> Vec<u8> {
    [TXN_PREFIX, txn_id].concat()
}

/// Whether only the broker itself uses such an id. Clients must not: the commit of a transaction would take their message for
/// its own, and not store the right one.
pub(crate) fn is_reserved_producer(producer_id: &[u8]) -> bool {
    producer_id.starts_with(RESERVED_PREFIX)
}

/// Whether anything can still come from this producer. A transaction stores its message only once.
pub(super) fn is_active<F: Filesystem, C: Clock>(
    producer_id: &[u8],
    transactions: Option<&TxnStore<F, C>>,
) -> bool {
    let Some(txn_id) = producer_id.strip_prefix(TXN_PREFIX) else {
        return true;
    };
    let state = transactions.and_then(|store| store.table().state(txn_id));
    state == Some(TxnState::Prepared)
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Appends a message that has a number from its producer to the default stream, unless it is there already.
    ///
    /// - [`AppendOutcome::Duplicate`]: the producer has sent it again. The offset is that of its last message.
    /// - [`AppendOutcome::OutOfOrder`]: messages before it are missing. If it was stored, these could not come any more.
    /// - [`AppendOutcome::Fenced`]: somebody else has gone on with a higher epoch under the same id.
    ///
    /// # Errors
    /// As [`Engine::append_no_sync`].
    pub(super) fn append_numbered(
        &mut self,
        message: &Append<'_>,
        precomputed: Option<BodyChecksums>,
        mark: &ProducerMark<'_>,
    ) -> Result<AppendOutcome, EngineError> {
        let known = self.log.producers_mut();
        match known.map_or(SeqDecision::Fresh, |known| known.check(mark)) {
            SeqDecision::Fresh => {
                // It can come again before the sync, but its answer waits for the same sync.
                let offset = self.append_to_default(message, precomputed, b"", Some(mark))?;
                Ok(AppendOutcome::Appended(offset))
            }
            SeqDecision::Duplicate { offset } => {
                self.counters.dedup_hits = self.counters.dedup_hits.saturating_add(1);
                Ok(AppendOutcome::Duplicate(offset))
            }
            SeqDecision::OutOfOrder { expected } => {
                let count = self.counters.producer_out_of_order.saturating_add(1);
                self.counters.producer_out_of_order = count;
                Ok(AppendOutcome::OutOfOrder { expected })
            }
            SeqDecision::Fenced { current_epoch } => Ok(AppendOutcome::Fenced { current_epoch }),
        }
    }

    /// Appends the message of a transaction to the default stream, unless an earlier commit has done that already. Returns
    /// where it is.
    ///
    /// # Errors
    /// As [`Engine::append_no_sync`].
    pub(super) fn append_prepared(&mut self, half: &HalfMessage) -> Result<Offset, EngineError> {
        let mark = ProducerMark {
            producer_id: &producer_of_txn(&half.txn_id),
            // The id can have been that of an older transaction, too.
            epoch: half.prepared_at.get(),
            seq: 0,
        };
        match self.append_numbered(&as_message(half), None, &mark)? {
            AppendOutcome::Appended(offset) | AppendOutcome::Duplicate(offset) => Ok(offset),
            // That cannot happen: there is only one number, and nobody has a higher epoch.
            AppendOutcome::Fenced { .. } | AppendOutcome::OutOfOrder { .. } => {
                Err(EngineError::Txn(TxnError::UnknownTxn))
            }
        }
    }
}

/// The headers of a message as they are stored with a mark. The checksums are those of the message as it is here, if they are
/// known.
pub(super) fn marked_headers(
    mark: &ProducerMark<'_>,
    message: &Append<'_>,
    checksums: Option<BodyChecksums>,
) -> Vec<u8> {
    let compute = || BodyChecksums::compute(message.key, message.headers, message.payload);
    let checksums = checksums.unwrap_or_else(compute);
    debug_assert_eq!(
        checksums,
        compute(),
        "these are the checksums of something else"
    );
    mark.behind(message.headers, checksums)
}

/// The message of a transaction as its producer has sent it.
pub(super) fn as_message(half: &HalfMessage) -> Append<'_> {
    Append {
        timestamp_ms: half.timestamp_ms,
        // The log sets this bit itself if there is a key.
        flags: half.flags.without(RecordFlags::HAS_KEY),
        key: &half.key,
        headers: &half.headers,
        payload: &half.payload,
    }
}
