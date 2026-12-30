// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages with numbers from their producers (#638). None of them is stored twice, also not if the broker crashes before the
//! producer gets its answer: each one says in the log who has published it, and as which of its messages
//! ([`ironbus_storage::producers`]).
//!
//! The commit of a transaction does the same. It stores the message as number 0 of a producer that only this transaction
//! has. So if the broker crashes before it has written down that the transaction is committed, the next commit finds the
//! message in the log, and stores no second one.
//!
//! Each stream has numbers of its own: a producer counts its messages separately for each one. The default stream and named
//! streams that have a log of their own work like this. For streams with partitions or priority levels, and for named ones
//! that share a log, the broker only knows the numbers as long as it runs ([`super::recent`]). It also is like this with
//! the ids that producers can give their messages instead (`msg_id`, #33), in every stream.

use super::recent::Recent;
use super::{AppendOutcome, DedupRequest, Engine, EngineError};
use crate::tenant::{TenantId, MAX_TENANT_ID_LEN};
use ironbus_core::clock::Clock;
use ironbus_core::codec::BodyChecksums;
use ironbus_core::dedup::{DedupConfig, DedupDecision, MAX_PRODUCER_ID_LEN};
use ironbus_core::producer_mark::{ProducerMark, MAX_LEN_WITHOUT_ID};
use ironbus_core::producer_seq::{SeqConfig, SeqDecision};
use ironbus_core::producer_table::limit_producers;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, Log};
use ironbus_storage::producers::Producers;
use ironbus_storage::segment::StorageError;
use ironbus_storage::streamset::StreamId;
use ironbus_storage::txn::TxnStore;

/// What the ids begin with that only the broker itself uses.
const RESERVED_PREFIX: &[u8] = b"\x00ironbus-";

/// What the ids of the producers begin with that belong to transactions.
const TXN_PREFIX: &[u8] = b"\x00ironbus-txn:";

/// What the ids of the producers begin with that belong to another tenant than the stream.
const IMPORTER_PREFIX: &[u8] = b"\x00ironbus-from:";

/// How long the id of a producer can be here: that of another tenant's is the longest.
pub(crate) const MAX_KNOWN_PRODUCER_ID_LEN: usize =
    IMPORTER_PREFIX.len() + MAX_TENANT_ID_LEN + 1 + MAX_PRODUCER_ID_LEN;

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

/// Whether a message with this producer is that of a transaction which is committed now.
pub(super) fn is_of_txn(producer_id: &[u8]) -> bool {
    producer_id.starts_with(TXN_PREFIX)
}

/// How long the mark is that says in the headers of a message which transaction it is from, at most.
pub(super) fn max_txn_mark_len(txn_id: &[u8]) -> usize {
    TXN_PREFIX.len() + txn_id.len() + MAX_LEN_WITHOUT_ID
}

/// Whether only the broker itself uses such an id. Clients must not: the commit of a transaction would take their message for
/// its own, and not store the right one.
pub(crate) fn is_reserved_producer(producer_id: &[u8]) -> bool {
    producer_id.starts_with(RESERVED_PREFIX)
}

/// Whether anything can still come from this producer. A transaction stores its message only once, so nothing comes from the
/// producer of one that has ended.
pub(super) fn is_active(producer_id: &[u8], is_open: impl Fn(&[u8]) -> bool) -> bool {
    producer_id.strip_prefix(TXN_PREFIX).map_or(true, is_open)
}

/// How many producers with numbers the broker remembers. If there are more, it forgets those that have been silent for the
/// longest time, and may store it twice if one of them repeats its last message.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ProducerLimits {
    in_one_stream: usize,
    /// At least as many as all streams together know. It is only counted again once it is above the limit.
    known: usize,
}

impl ProducerLimits {
    /// In this many streams at the same time, the broker can know as many producers as it can in one.
    pub(crate) const FULL_STREAMS: u64 = 4;

    /// The operator only sets one limit for both kinds of deduplication.
    pub(super) fn new(config: &DedupConfig) -> ProducerLimits {
        let mut limits = ProducerLimits {
            in_one_stream: config.max_producers.max(1),
            known: 0,
        };
        // The start does not count them, but it does not take over more than this.
        limits.known = limits.all_streams();
        limits
    }

    pub(super) fn one_stream(&self) -> SeqConfig {
        SeqConfig {
            max_producers: self.in_one_stream,
        }
    }

    pub(super) fn all_streams(&self) -> usize {
        let streams = usize::try_from(ProducerLimits::FULL_STREAMS).unwrap_or(usize::MAX);
        self.in_one_stream.saturating_mul(streams)
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// What the producer of a message with this mark is told if the stream has the message already, or if it must not have it.
    /// `after` is [`DedupRequest::after`].
    ///
    /// - [`AppendOutcome::Duplicate`]: the producer has sent it again. The offset is that of its last message.
    /// - [`AppendOutcome::OutOfOrder`]: messages before it are missing. If it was stored, these could not come any more.
    /// - [`AppendOutcome::Fenced`]: somebody else has gone on with a higher epoch under the same id.
    ///
    /// `None` means that it has to be stored. The stream is the default one, or an open one with a log of its own.
    fn recognise(
        &mut self,
        named: Option<&StreamId>,
        mark: &ProducerMark<'_>,
        after: Option<u64>,
    ) -> Option<AppendOutcome> {
        let log = match named {
            Some(id) => self.streams.get_mut(id),
            None => Some(&mut self.log),
        };
        let producers = log.and_then(Log::producers_mut);
        debug_assert!(producers.is_some(), "the log does not know its producers");
        let producers = producers?;
        let before = producers.count();
        let decision = producers.check(mark, after);
        if producers.count() > before {
            self.add_producers(1);
        }
        self.outcome_of(decision)
    }

    /// The same as [`Engine::recognise`] for a message whose stream does not keep in its log which messages it has: the broker
    /// only knows what has come since its start, and of messages with an id only the last ones. This is for every stream.
    pub(super) fn recognise_recent(
        &mut self,
        stream: &str,
        message: &DedupRequest<'_>,
    ) -> Option<AppendOutcome> {
        let now = self.log.now_monotonic();
        let decision = match self.recent.check(stream, message, now) {
            Recent::Number(decision) => decision,
            Recent::Id(DedupDecision::Duplicate { offset }) => SeqDecision::Duplicate { offset },
            Recent::Id(DedupDecision::Fenced { current_epoch }) => {
                SeqDecision::Fenced { current_epoch }
            }
            Recent::Id(DedupDecision::Fresh { out_of_window }) => {
                // Some ids are too old. If such a message came again, it would be stored again.
                let lapses = &mut self.counters.dedup_out_of_window;
                *lapses = lapses.saturating_add(out_of_window.into());
                SeqDecision::Fresh
            }
        };
        self.outcome_of(decision)
    }

    /// Remembers that a message for which [`Engine::recognise_recent`] has said `None` is stored now.
    pub(super) fn remember(&mut self, stream: &str, message: &DedupRequest<'_>, offset: Offset) {
        let now = self.log.now_monotonic();
        self.recent.record(stream, message, offset, now);
    }

    /// What the producer is told, or `None` if the message is new.
    fn outcome_of(&mut self, decision: SeqDecision) -> Option<AppendOutcome> {
        match decision {
            SeqDecision::Fresh => None,
            SeqDecision::Duplicate { offset } => {
                self.counters.dedup_hits = self.counters.dedup_hits.saturating_add(1);
                Some(AppendOutcome::Duplicate(offset))
            }
            SeqDecision::OutOfOrder { expected } => {
                let gaps = &mut self.counters.producer_out_of_order;
                *gaps = gaps.saturating_add(1);
                Some(AppendOutcome::OutOfOrder { expected })
            }
            SeqDecision::Fenced { current_epoch } => Some(AppendOutcome::Fenced { current_epoch }),
        }
    }

    /// Makes sure that all streams together do not know too many producers ([`limit_producers`]). One of them has `count`
    /// new ones.
    pub(super) fn add_producers(&mut self, count: usize) {
        let limit = self.producer_limits.all_streams();
        self.producer_limits.known = self.producer_limits.known.saturating_add(count);
        if self.producer_limits.known > limit {
            let named = self.streams.logs_mut().map(|(_, log)| log);
            let logs = std::iter::once(&mut self.log).chain(named);
            let producers = logs.filter_map(Log::producers_mut);
            self.producer_limits.known = limit_producers(producers, limit);
        }
    }

    /// Appends a message that has a number from its producer to the default stream, unless [`Engine::recognise`] says something
    /// else.
    ///
    /// # Errors
    /// As [`Engine::append_no_sync`].
    pub(super) fn append_numbered(
        &mut self,
        message: &Append<'_>,
        precomputed: Option<BodyChecksums>,
        subject: &[u8],
        mark: &ProducerMark<'_>,
        after: Option<u64>,
    ) -> Result<AppendOutcome, EngineError> {
        if let Some(outcome) = self.recognise(None, mark, after) {
            // It can come again before the sync, but its answer waits for the same sync.
            return Ok(outcome);
        }
        let offset = self.append_to_default(message, precomputed, subject, Some(mark))?;
        Ok(AppendOutcome::Appended(offset))
    }

    /// What the producer of a message with this mark is told if the named stream `id` has it already, or if it must not have
    /// it ([`Engine::recognise`]). The stream has a log of its own.
    ///
    /// # Errors
    /// [`EngineError::StreamUnavailable`] or a storage error if the stream cannot be opened, or if its last messages may not be
    /// on the disk.
    pub(super) fn recognise_in_stream(
        &mut self,
        id: &StreamId,
        mark: &ProducerMark<'_>,
        after: Option<u64>,
    ) -> Result<Option<AppendOutcome>, EngineError> {
        if self.log_with_numbers(id)?.is_none() {
            // The stream has no messages yet, so the one before this one is missing.
            let is_missing = after.map(|_| SeqDecision::OutOfOrder { expected: 0 });
            return Ok(is_missing.and_then(|decision| self.outcome_of(decision)));
        }
        Ok(self.recognise(Some(id), mark, after))
    }

    /// The log of the named stream `id`, which says which messages of a producer it has. `None`: nobody has published to the
    /// stream yet, or it has no log of its own.
    ///
    /// # Errors
    /// As [`Engine::recognise_in_stream`].
    fn log_with_numbers(&mut self, id: &StreamId) -> Result<Option<&Log<F, C>>, EngineError> {
        if !self.has_own_log(id) || !self.known_named_streams.contains(id) {
            return Ok(None);
        }
        self.ensure_named_stream_open(id)?;
        self.check_not_stopped(id)?;
        let log = self.streams.get(id);
        log.ok_or(EngineError::MissingRecord { offset: 0 })
            .map(Some)
    }

    /// Where the message of an open transaction is, if its stream has it already. A stream without a log of its own does not say
    /// this.
    ///
    /// # Errors
    /// If nobody can say it now, as [`Engine::recognise_in_stream`]. After a failed sync, the message can be in the stream without
    /// being on the disk.
    pub(super) fn where_stored(&mut self, txn_id: &[u8]) -> Result<Option<Offset>, EngineError> {
        let store = self.txn.as_ref();
        let Some(half) = store.and_then(|store| store.message(txn_id)) else {
            return Ok(None);
        };
        // The id can have been that of an older transaction, too.
        let epoch = half.prepared_at.get();
        self.check_available(&half.stream)?;
        let log = match StreamId::named(&half.stream) {
            Ok(id) => self.log_with_numbers(&id)?,
            Err(_) if !self.log.is_writable() => {
                return Err(EngineError::Storage(StorageError::WriterFrozen));
            }
            Err(_) => Some(&self.log),
        };
        let producers = log.and_then(Log::producers);
        let last = producers.and_then(|p| p.last_message_of(&producer_of_txn(txn_id)));
        Ok(last.filter(|last| last.0 == epoch).map(|last| last.1))
    }

    /// Forgets the number of a transaction for `stream` that has ended.
    pub(super) fn forget_number(&mut self, txn_id: &[u8], stream: &str) {
        let producer_id = producer_of_txn(txn_id);
        self.recent.forget(stream, &producer_id);
        let log = match StreamId::named(stream) {
            Ok(id) => self.streams.get_mut(&id),
            Err(_) => Some(&mut self.log),
        };
        if let Some(producers) = log.and_then(Log::producers_mut) {
            producers.forget(&producer_id);
        }
    }

    /// Lets the log of the open named stream `id` keep track of its producers.
    ///
    /// # Errors
    /// As [`Log::track_producers`].
    pub(super) fn track_producers(&mut self, id: &StreamId) -> Result<(), EngineError> {
        let transactions = self.txn.as_ref().map(TxnStore::table);
        let is_open = |txn_id: &[u8]| transactions.is_some_and(|table| table.is_open(txn_id));
        if let Some(log) = self.streams.get_mut(id) {
            log.track_producers(self.producer_limits.one_stream(), |producer_id| {
                is_active(producer_id, is_open)
            })?;
            let count = log.producers().map_or(0, Producers::count);
            self.add_producers(count);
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
