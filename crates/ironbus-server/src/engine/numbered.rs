// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages with numbers from their producers (#638). None of them is stored twice, also not if the broker crashes before the
//! producer gets its answer: each one says in the log who has published it, and as which of its messages
//! ([`ironbus_storage::producers`]).
//!
//! The commit of a transaction does the same. It stores the message as number 0 of a producer that only this transaction
//! has. So if the broker crashes before it has written down that the transaction is committed, the next commit finds the
//! message in the log, and stores no second one.
//!
//! Each stream has numbers of its own: a producer counts its messages separately for each one. This works for the default
//! stream and for named streams that have a log of their own. Streams with partitions or priority levels, and all named
//! streams if they share one log, ignore the numbers for now.

use super::{AppendOutcome, Counters, Engine, EngineError};
use crate::tenant::TenantId;
use ironbus_core::clock::Clock;
use ironbus_core::codec::BodyChecksums;
use ironbus_core::producer_mark::ProducerMark;
use ironbus_core::producer_seq::{SeqConfig, SeqDecision};
use ironbus_core::txn::TxnState;
use ironbus_core::types::RecordFlags;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, Log};
use ironbus_storage::segment::StorageError;
use ironbus_storage::streamset::StreamId;
use ironbus_storage::txn::{HalfMessage, TxnStore};

/// What the ids begin with that only the broker itself uses.
const RESERVED_PREFIX: &[u8] = b"\x00ironbus-";

/// What the ids of the producers begin with that belong to transactions.
const TXN_PREFIX: &[u8] = b"\x00ironbus-txn:";

/// What the ids of the producers begin with that belong to another tenant than the stream.
const IMPORTER_PREFIX: &[u8] = b"\x00ironbus-from:";

/// The producer `producer_id` of `tenant` in a stream that another tenant shares with it. It is somebody else than the
/// producer with the same id there: neither must take the numbers of the other. The name of a tenant has no slash.
pub(crate) fn producer_of_importer(tenant: &TenantId, producer_id: &[u8]) -> Vec<u8> {
    [
        IMPORTER_PREFIX,
        tenant.as_str().as_bytes(),
        b"/",
        producer_id,
    ]
    .concat()
}

/// The producer that stores the message of a transaction.
pub(super) fn producer_of_txn(txn_id: &[u8]) -> Vec<u8> {
    [TXN_PREFIX, txn_id].concat()
}

/// Whether only the broker itself uses such an id. Clients must not: the commit of a transaction would take their message for
/// its own, and not store the right one.
pub(crate) fn is_reserved_producer(producer_id: &[u8]) -> bool {
    producer_id.starts_with(RESERVED_PREFIX)
}

/// Whether anything can still come from this producer. A transaction stores its message only once, so nothing comes from the
/// producer of one that is not prepared any more.
pub(super) fn is_active(producer_id: &[u8], is_prepared: impl Fn(&[u8]) -> bool) -> bool {
    producer_id
        .strip_prefix(TXN_PREFIX)
        .map_or(true, is_prepared)
}

/// What the producer of a message with this mark is told if `log` has the message already, or if it must not have it:
///
/// - [`AppendOutcome::Duplicate`]: the producer has sent it again. The offset is that of its last message.
/// - [`AppendOutcome::OutOfOrder`]: messages before it are missing. If it was stored, these could not come any more.
/// - [`AppendOutcome::Fenced`]: somebody else has gone on with a higher epoch under the same id.
///
/// `None` means that it has to be stored.
fn recognise<F: Filesystem, C: Clock>(
    log: &mut Log<F, C>,
    mark: &ProducerMark<'_>,
    counters: &mut Counters,
) -> Option<AppendOutcome> {
    debug_assert!(
        log.producers().is_some(),
        "the log does not know its producers"
    );
    match log.producers_mut()?.check(mark) {
        SeqDecision::Fresh => None,
        SeqDecision::Duplicate { offset } => {
            counters.dedup_hits = counters.dedup_hits.saturating_add(1);
            Some(AppendOutcome::Duplicate(offset))
        }
        SeqDecision::OutOfOrder { expected } => {
            counters.producer_out_of_order = counters.producer_out_of_order.saturating_add(1);
            Some(AppendOutcome::OutOfOrder { expected })
        }
        SeqDecision::Fenced { current_epoch } => Some(AppendOutcome::Fenced { current_epoch }),
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Appends a message that has a number from its producer to the default stream, unless [`recognise`] says something else.
    ///
    /// # Errors
    /// As [`Engine::append_no_sync`].
    pub(super) fn append_numbered(
        &mut self,
        message: &Append<'_>,
        precomputed: Option<BodyChecksums>,
        subject: &[u8],
        mark: &ProducerMark<'_>,
    ) -> Result<AppendOutcome, EngineError> {
        if let Some(outcome) = recognise(&mut self.log, mark, &mut self.counters) {
            // It can come again before the sync, but its answer waits for the same sync.
            return Ok(outcome);
        }
        let offset = self.append_to_default(message, precomputed, subject, Some(mark))?;
        Ok(AppendOutcome::Appended(offset))
    }

    /// What the producer of a message with this mark is told if the named stream `id` has it already, or if it must not have
    /// it ([`recognise`]). The stream has a log of its own.
    ///
    /// # Errors
    /// [`EngineError::StreamUnavailable`] or a storage error if the stream cannot be opened, and
    /// [`StorageError::WriterFrozen`] if its last messages may not be on the disk.
    pub(super) fn recognise_in_stream(
        &mut self,
        id: &StreamId,
        mark: &ProducerMark<'_>,
    ) -> Result<Option<AppendOutcome>, EngineError> {
        if !self.known_named_streams.contains(id) {
            // Nobody has published to it yet.
            return Ok(None);
        }
        self.ensure_named_stream_open(id)?;
        let log = self
            .streams
            .get_mut(id)
            .ok_or(EngineError::MissingRecord { offset: 0 })?;
        if !log.is_writable() {
            // A sync has failed. So nobody can say whether the message that it already has survives a power loss.
            return Err(EngineError::Storage(StorageError::WriterFrozen));
        }
        Ok(recognise(log, mark, &mut self.counters))
    }

    /// Lets the log of the open named stream `id` keep track of its producers.
    ///
    /// # Errors
    /// As [`Log::track_producers`].
    pub(super) fn track_producers(&mut self, id: &StreamId) -> Result<(), EngineError> {
        let transactions = self.txn.as_ref().map(TxnStore::table);
        let is_prepared = |txn_id: &[u8]| {
            transactions.and_then(|table| table.state(txn_id)) == Some(TxnState::Prepared)
        };
        if let Some(log) = self.streams.get_mut(id) {
            log.track_producers(SeqConfig::default(), |producer_id| {
                is_active(producer_id, is_prepared)
            })?;
        }
        Ok(())
    }
}

/// The message as it is stored with a mark. `headers` are those that [`marked_headers`] has made for it.
pub(super) fn with_mark<'a>(message: &Append<'a>, headers: &'a [u8]) -> Append<'a> {
    Append {
        flags: message.flags.with(RecordFlags::HAS_PRODUCER),
        headers,
        ..*message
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
