// SPDX-License-Identifier: MIT OR Apache-2.0
//! The transactions on the disk (#640): the messages of the open ones, and what became of the others.
//!
//! They have a log of their own in the directory `txn/`, which only exists once a producer has prepared a transaction. No
//! consumer reads it. The headers of each record say which of two kinds it is:
//!
//! - An **open transaction**: its message as the producer has sent it, and the stream that it is for.
//! - A **result**: whether a transaction is committed or rolled back, and where its message is.
//!
//! A start reads all of them in their order, and so knows the same transactions as before ([`TxnTable`]). It steps over records
//! that it cannot read.
//!
//! Most of these records are not needed for long: an open transaction only until it ends, and a result until there are many
//! newer ones. So from time to time, the store *cleans* its log ([`TxnStore::clean`]).
//!
//! If there will be no start ([`Filesystem::is_ephemeral`]), nothing is written, because the store has all of it in memory as
//! well.
//!
//! Whatever this store confirms is on the disk. The engine makes sure that this and the log of a stream fit each other.

use crate::compaction::CompactionConfig;
use crate::fs::Filesystem;
use crate::log::{Append, AtRestCrypto, Log, LogConfig, RetentionBounds};
use crate::segment::{frame_len, StorageError};
use ironbus_core::clock::Clock;
use ironbus_core::crc::crc32c;
use ironbus_core::txn::{PrepareDecision, TxnConfig, TxnError, TxnOutcome, TxnTable};
use ironbus_core::types::{Offset, RecordFlags};
use std::collections::HashMap;
use std::io;

/// The name of the directory below the data directory.
pub const TXN_SUBDIR: &str = "txn";

/// What the headers of an open transaction begin with.
pub const TXN_HALF_MAGIC: [u8; 4] = *b"TXNH";

/// What the headers of a result begin with.
pub const TXN_OP_MAGIC: [u8; 4] = *b"TXNO";

/// The version of the headers of an open transaction. Version 1 had neither the group nor the place.
pub const TXN_HALF_VERSION: u8 = 2;

/// The version of the headers of a result.
pub const TXN_OP_VERSION: u8 = 1;

const OP_KIND_COMMITTED: u8 = 0;
const OP_KIND_ROLLED_BACK: u8 = 1;

/// This stands for the place of the record itself.
const HERE: u64 = u64::MAX;

/// The log is cleaned when it has so many bytes more than twice of what is needed. So a cleaning never stores more again than
/// what it deletes.
const SPARE_BYTES: u64 = 4 << 20;

/// So much is stored again at once, or twice as much as was stored since the last time if that is more. Otherwise, the log
/// could grow faster than it is cleaned.
const BYTES_AT_ONCE: u64 = 64 << 10;

/// At most so many bytes the record of an open transaction has besides its message, its stream and its id.
const OPEN_OVERHEAD: u64 = 512;

/// So many bytes the record of a result has besides the id.
const RESULT_OVERHEAD: u64 = 64;

/// The message of an open transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HalfMessage {
    /// The stream that it is for. The default stream has the empty name.
    pub stream: String,
    /// When the producer has made it, in milliseconds since 1970.
    pub timestamp_ms: u64,
    /// Its key.
    pub key: Vec<u8>,
    /// Its headers.
    pub headers: Vec<u8>,
    /// Its payload.
    pub payload: Vec<u8>,
    /// Its flags.
    pub flags: RecordFlags,
    /// Where it was stored in `txn/` for the first time. No other transaction has this place, also not one with the same id.
    pub prepared_at: Offset,
}

impl HalfMessage {
    /// The message as it goes to its stream.
    #[must_use]
    pub fn message(&self) -> Append<'_> {
        Append {
            timestamp_ms: self.timestamp_ms,
            flags: without_key_flag(self.flags),
            key: &self.key,
            headers: &self.headers,
            payload: &self.payload,
        }
    }

    /// Whether a producer that prepares `message` for `stream` means this one. A repeated request can have another time.
    #[must_use]
    pub fn is_same(&self, stream: &str, message: &Append<'_>) -> bool {
        let own = self.message();
        self.stream == stream
            && own.flags == without_key_flag(message.flags)
            && own.key == message.key
            && own.headers == message.headers
            && own.payload == message.payload
    }
}

/// The log sets this flag itself if there is a key.
fn without_key_flag(flags: RecordFlags) -> RecordFlags {
    flags.without(RecordFlags::HAS_KEY)
}

/// How many bytes the message of an open transaction counts for in memory: everything that the producer can choose.
#[must_use]
pub fn resident_bytes(txn_id: &[u8], stream: &str, message: &Append<'_>) -> u64 {
    let parts = [
        txn_id.len(),
        stream.len(),
        message.key.len(),
        message.headers.len(),
        message.payload.len(),
    ];
    parts
        .iter()
        .fold(0, |sum: u64, len| sum.saturating_add(*len as u64))
}

/// What the headers of a record say.
#[derive(Debug, PartialEq, Eq)]
enum Entry<'a> {
    Open {
        txn_id: &'a [u8],
        stream: &'a str,
        /// The flags and headers of the message.
        flags: RecordFlags,
        headers: &'a [u8],
        /// The producers that can say what becomes of the transaction.
        group: &'a [u8],
        /// Where its message was stored for the first time, unless it is here.
        prepared_at: Option<Offset>,
    },
    Result {
        txn_id: &'a [u8],
        outcome: TxnOutcome,
    },
}

impl<'a> Entry<'a> {
    /// ```text
    /// "TXNH" | version | length of the id, the stream and the headers, u16 each | flags u8 | length of the group u16
    ///        | place of the first record u64 | id | stream | headers | group | CRC-32C of all this u32
    ///
    /// "TXNO" | version | kind u8 | length of the id u16 | offset of the message in its stream u64 | id | CRC-32C u32
    /// ```
    fn encode(&self) -> Result<Vec<u8>, StorageError> {
        let mut out = Vec::new();
        match self {
            Entry::Open {
                txn_id,
                stream,
                flags,
                headers,
                group,
                prepared_at,
            } => {
                out.extend_from_slice(&TXN_HALF_MAGIC);
                out.push(TXN_HALF_VERSION);
                for field in [txn_id, stream.as_bytes(), headers] {
                    out.extend_from_slice(&length_of(field)?);
                }
                out.push(flags.bits());
                out.extend_from_slice(&length_of(group)?);
                let place = prepared_at.map_or(HERE, Offset::get);
                out.extend_from_slice(&place.to_le_bytes());
                for field in [txn_id, stream.as_bytes(), headers, group] {
                    out.extend_from_slice(field);
                }
            }
            Entry::Result { txn_id, outcome } => {
                let (kind, offset) = match outcome {
                    TxnOutcome::Committed(offset) => (OP_KIND_COMMITTED, offset.get()),
                    TxnOutcome::RolledBack => (OP_KIND_ROLLED_BACK, 0),
                };
                out.extend_from_slice(&TXN_OP_MAGIC);
                out.extend_from_slice(&[TXN_OP_VERSION, kind]);
                out.extend_from_slice(&length_of(txn_id)?);
                out.extend_from_slice(&offset.to_le_bytes());
                out.extend_from_slice(txn_id);
            }
        }
        out.extend_from_slice(&crc32c(&out).to_le_bytes());
        Ok(out)
    }

    /// Returns `None` for headers that say something else, that are damaged, or that a later version of the broker has made.
    fn decode(headers: &'a [u8]) -> Option<Entry<'a>> {
        let (fields, crc) = headers.split_at(headers.len().checked_sub(4)?);
        if crc32c(fields).to_le_bytes() != crc {
            return None;
        }
        let mut fields = Fields(fields);
        let magic: [u8; 4] = fields.array()?;
        let [version] = fields.array()?;
        let entry = match (magic, version) {
            (TXN_HALF_MAGIC, 1 | TXN_HALF_VERSION) => {
                let lengths = [fields.length()?, fields.length()?, fields.length()?];
                let [flags] = fields.array()?;
                let (group, place) = match version {
                    1 => (0, HERE),
                    _ => (fields.length()?, u64::from_le_bytes(fields.array()?)),
                };
                Entry::Open {
                    txn_id: fields.take(lengths[0])?,
                    stream: std::str::from_utf8(fields.take(lengths[1])?).ok()?,
                    flags: RecordFlags::from_bits(flags),
                    headers: fields.take(lengths[2])?,
                    group: fields.take(group)?,
                    prepared_at: (place != HERE).then(|| Offset::new(place)),
                }
            }
            (TXN_OP_MAGIC, TXN_OP_VERSION) => {
                let [kind] = fields.array()?;
                let length = fields.length()?;
                let offset = Offset::new(u64::from_le_bytes(fields.array()?));
                Entry::Result {
                    txn_id: fields.take(length)?,
                    outcome: match kind {
                        OP_KIND_COMMITTED => TxnOutcome::Committed(offset),
                        OP_KIND_ROLLED_BACK => TxnOutcome::RolledBack,
                        _ => return None,
                    },
                }
            }
            _ => return None,
        };
        fields.0.is_empty().then_some(entry)
    }
}

/// The length of a field as it is in the headers. No client can send a longer one.
fn length_of(field: &[u8]) -> Result<[u8; 2], StorageError> {
    let length = u16::try_from(field.len()).map_err(|_| {
        let message = "a transaction has a field with more than 65535 bytes";
        StorageError::Io(io::Error::new(io::ErrorKind::InvalidInput, message))
    })?;
    Ok(length.to_le_bytes())
}

/// What has not been read yet.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let field = self.0.get(..length)?;
        self.0 = &self.0[length..];
        Some(field)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn length(&mut self) -> Option<usize> {
        self.array().map(u16::from_le_bytes).map(usize::from)
    }
}

/// What the next step of the cleaning is.
#[derive(Debug)]
enum NextStep {
    /// To begin, once there is enough to delete.
    Begin,
    /// To store again what is known about these transactions. Then nothing before this place is needed any more.
    StoreAgain(Offset, Vec<Vec<u8>>),
    /// To delete the oldest segment, until nothing before this place is left.
    DeleteBefore(Offset),
}

/// The transactions that the broker knows, and their log.
pub struct TxnStore<F: Filesystem, C: Clock> {
    log: Log<F, C>,
    table: TxnTable,
    /// The messages of the open transactions.
    messages: HashMap<Vec<u8>, HalfMessage>,
    /// All of their [`resident_bytes`].
    message_bytes: u64,
    next_step: NextStep,
    /// How many transactions were prepared without writing them to the log.
    unwritten: u64,
    /// How much had been written to the log when the last step was over.
    written: u64,
    /// [`SPARE_BYTES`], or less in tests.
    spare_bytes: u64,
}

impl<F: Filesystem, C: Clock> std::fmt::Debug for TxnStore<F, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxnStore")
            .field("open", &self.messages.len())
            .field("message_bytes", &self.message_bytes)
            .finish_non_exhaustive()
    }
}

impl<F: Filesystem, C: Clock> TxnStore<F, C> {
    /// Opens the store in the data directory `parent`, or creates it. It is encrypted with `at_rest` (#780).
    ///
    /// # Errors
    /// [`StorageError`] if the directory cannot be created, or the log cannot be opened or read.
    pub fn open(
        parent: &F,
        clock: C,
        log: LogConfig,
        config: TxnConfig,
        at_rest: AtRestCrypto,
    ) -> Result<TxnStore<F, C>, StorageError> {
        let mut store = TxnStore {
            log: Log::open_with_at_rest(parent.subdir(TXN_SUBDIR)?, clock, log, at_rest)?,
            table: TxnTable::new(config),
            messages: HashMap::new(),
            message_bytes: 0,
            next_step: NextStep::Begin,
            unwritten: 0,
            written: 0,
            spare_bytes: SPARE_BYTES,
        };
        store.read()?;
        Ok(store)
    }

    /// Whether the data directory `parent` has such a store. This does not create it.
    ///
    /// # Errors
    /// [`StorageError::Io`] if nobody can say.
    pub fn dir_exists(parent: &F) -> Result<bool, StorageError> {
        Ok(parent.subdir_exists(TXN_SUBDIR)?)
    }

    /// Reads what the log has. The broker has been away, so its producers get as much time as after a prepare to end their open
    /// transactions.
    fn read(&mut self) -> Result<(), StorageError> {
        let now = self.log.now_monotonic();
        let end = self.log.flushed_offset();
        for id in crate::naming::segment_ids(self.log.filesystem())? {
            for record in self.log.intact_records(id)? {
                if record.offset >= end {
                    break;
                }
                match Entry::decode(&record.headers) {
                    Some(Entry::Open {
                        txn_id,
                        stream,
                        flags,
                        headers,
                        group,
                        prepared_at,
                    }) => {
                        let message = Append {
                            timestamp_ms: record.timestamp_ms,
                            flags,
                            key: &record.key,
                            headers,
                            payload: &record.payload,
                        };
                        self.table.prepare(txn_id, group, now);
                        self.keep(
                            txn_id,
                            stream,
                            &message,
                            prepared_at.unwrap_or(record.offset),
                        );
                    }
                    Some(Entry::Result { txn_id, outcome }) => {
                        self.table.end(txn_id, outcome, record.timestamp_ms);
                        self.drop_message(txn_id);
                    }
                    None => {}
                }
            }
        }
        Ok(())
    }

    /// The transactions.
    #[must_use]
    pub fn table(&self) -> &TxnTable {
        &self.table
    }

    /// The message of a transaction that has not ended.
    #[must_use]
    pub fn message(&self, txn_id: &[u8]) -> Option<&HalfMessage> {
        self.messages.get(txn_id)
    }

    /// Changes the limits ([`TxnTable::set_config`]).
    pub fn set_config(&mut self, config: TxnConfig) {
        self.table.set_config(config, self.log.now_monotonic());
    }

    /// Gives an open transaction as much time as a new one ([`TxnTable::restart_time`]).
    pub fn restart_time(&mut self, txn_id: &[u8]) {
        self.table.restart_time(txn_id, self.log.now_monotonic());
    }

    /// Whether a transaction with this id and message can be prepared, and whether it is a new one.
    ///
    /// # Errors
    /// Those of [`TxnTable::check_prepare`]. [`TxnError::TxnIdInUse`] if the id belongs to an open transaction with another
    /// message, and [`TxnError::TooManyPreparedBytes`] if the messages of all of them would become too large.
    pub fn check_prepare(
        &self,
        txn_id: &[u8],
        stream: &str,
        message: &Append<'_>,
    ) -> Result<PrepareDecision, TxnError> {
        let decision = self.table.check_prepare(txn_id)?;
        let budget = self.table.config().max_prepared_bytes;
        let bytes = resident_bytes(txn_id, stream, message);
        let is_same = |open: &HalfMessage| open.is_same(stream, message);
        match decision {
            PrepareDecision::Repeated if !self.message(txn_id).is_some_and(is_same) => {
                Err(TxnError::TxnIdInUse)
            }
            PrepareDecision::New
                if budget > 0 && self.message_bytes.saturating_add(bytes) > budget =>
            {
                Err(TxnError::TooManyPreparedBytes { budget })
            }
            _ => Ok(decision),
        }
    }

    /// Stores the message of a new transaction, which is open from then on ([`TxnTable::prepare`]).
    ///
    /// # Errors
    /// [`StorageError`] if the message cannot be stored. Then there is no such transaction.
    pub fn prepare(
        &mut self,
        txn_id: &[u8],
        group: &[u8],
        stream: &str,
        message: &Append<'_>,
    ) -> Result<(), StorageError> {
        let prepared_at = if self.log.filesystem().is_ephemeral() {
            self.unwritten += 1;
            Offset::new(self.unwritten)
        } else {
            let place = append_open(&mut self.log, txn_id, group, stream, message, None)?;
            self.log.sync()?;
            place
        };
        self.table.prepare(txn_id, group, self.log.now_monotonic());
        self.keep(txn_id, stream, message, prepared_at);
        Ok(())
    }

    /// Says that the message of an open transaction is in its stream now ([`TxnTable::set_stored`]).
    pub fn set_stored(&mut self, txn_id: &[u8], offset: Offset) {
        self.table
            .set_stored(txn_id, offset, self.log.now_monotonic());
    }

    /// Says that other producers can say now what becomes of an open transaction ([`TxnTable::set_group`]). This is not stored at
    /// once, so after a restart of the broker, it can be again those that have prepared it.
    pub fn set_group(&mut self, txn_id: &[u8], group: &[u8]) {
        self.table.set_group(txn_id, group);
    }

    /// Ends open transactions: stores their result, and forgets their messages. It returns those that have ended. If not all of
    /// them have, it also says why. The others are still open.
    pub fn end<'a>(
        &mut self,
        txn_ids: &'a [Vec<u8>],
        outcome: TxnOutcome,
    ) -> (&'a [Vec<u8>], Result<(), StorageError>) {
        let first = self.table.next_result_time(self.log.now_unix_millis());
        let mut ended = Vec::new();
        let mut result = Ok(());
        for (txn_id, later) in txn_ids.iter().zip(0..) {
            let at = first.saturating_add(later);
            result = self.append_result(txn_id, outcome, at);
            if result.is_err() {
                break;
            }
            ended.push((txn_id, at));
        }
        if !ended.is_empty() {
            if let Err(failure) = self.log.sync() {
                return (&[], Err(failure));
            }
        }
        for (txn_id, at) in &ended {
            self.table.end(txn_id, outcome, *at);
            self.drop_message(txn_id);
        }
        (&txn_ids[..ended.len()], result)
    }

    fn append_result(
        &mut self,
        txn_id: &[u8],
        outcome: TxnOutcome,
        at: u64,
    ) -> Result<(), StorageError> {
        if self.log.filesystem().is_ephemeral() {
            return Ok(());
        }
        // Whatever keeps the disk full, the transaction and the old records can go once this is stored.
        self.log.append_urgent(&Append {
            timestamp_ms: at,
            flags: RecordFlags::EMPTY,
            key: &[],
            headers: &Entry::Result { txn_id, outcome }.encode()?,
            payload: &[],
        })?;
        Ok(())
    }

    /// Deletes what nobody needs any more, once that is more than half of the log and [`SPARE_BYTES`]. To this end, it stores
    /// again what is still needed, and then deletes everything before that.
    ///
    /// That could take long, so each call does only one step. There has to be one after each round of requests. If the broker
    /// ends in between, the next start finds some transactions twice, which does not matter.
    ///
    /// # Errors
    /// [`StorageError`] if a step fails. Nothing is lost then. The next one is tried again after some seconds.
    pub fn clean(&mut self) -> Result<(), StorageError> {
        if !self.log.is_housekeeping_due() {
            return Ok(());
        }
        let written = self.log.physical_bytes_written();
        let new = written.saturating_sub(self.written);
        let result = match std::mem::replace(&mut self.next_step, NextStep::Begin) {
            NextStep::Begin => self.begin_cleaning(),
            NextStep::StoreAgain(before, left) => {
                let bytes = new.saturating_mul(2).max(BYTES_AT_ONCE);
                self.store_again(before, left, written.saturating_add(bytes))
            }
            NextStep::DeleteBefore(before) => self.delete_before(before),
        };
        self.written = self.log.physical_bytes_written();
        if result.is_err() {
            self.log.pause_housekeeping();
        }
        result
    }

    /// At most so many bytes the records have that are needed.
    fn needed_bytes(&self) -> u64 {
        // An encrypted record has so many bytes more.
        let more = (self.log.stored_len(0, b"") - frame_len(0, b"")) as u64;
        let open = self.table.open_count() as u64 * (OPEN_OVERHEAD + more);
        let results = self.table.result_count() as u64 * (RESULT_OVERHEAD + more);
        self.message_bytes + open + results + self.table.result_id_bytes() as u64
    }

    fn begin_cleaning(&mut self) -> Result<(), StorageError> {
        let enough = self.needed_bytes().saturating_mul(2);
        if self.log.durable_record_bytes() <= enough.saturating_add(self.spare_bytes) {
            return Ok(());
        }
        // Only whole segments can be deleted.
        self.log.seal_active_segment()?;
        let results = self.table.results().map(|(txn_id, ..)| txn_id);
        let known = self.table.open_ids().chain(results).map(<[u8]>::to_vec);
        self.next_step = NextStep::StoreAgain(self.log.next_offset(), known.collect());
        Ok(())
    }

    /// Goes on until so much has been written to the log. The transactions can have ended since the cleaning began, or can be
    /// forgotten.
    fn store_again(
        &mut self,
        before: Offset,
        mut left: Vec<Vec<u8>>,
        stop_at: u64,
    ) -> Result<(), StorageError> {
        let mut result = Ok(());
        while result.is_ok() && self.log.physical_bytes_written() < stop_at {
            let Some(txn_id) = left.pop() else {
                self.log.sync()?;
                self.next_step = NextStep::DeleteBefore(before);
                return Ok(());
            };
            result = self.append_again(&txn_id);
            if result.is_err() {
                left.push(txn_id);
            }
        }
        self.next_step = NextStep::StoreAgain(before, left);
        result
    }

    fn append_again(&mut self, txn_id: &[u8]) -> Result<(), StorageError> {
        if let Some((outcome, at)) = self.table.result(txn_id) {
            return self.append_result(txn_id, outcome, at);
        }
        if let Some(half) = self.messages.get(txn_id) {
            let group = self.table.group_of(txn_id).unwrap_or_default();
            let (message, place) = (half.message(), Some(half.prepared_at));
            append_open(&mut self.log, txn_id, group, &half.stream, &message, place)?;
        }
        Ok(())
    }

    /// Deletes the oldest segment if all of its records are before this place.
    fn delete_before(&mut self, before: Offset) -> Result<(), StorageError> {
        let without_one = RetentionBounds {
            max_bytes: self.log.durable_record_bytes().saturating_sub(1),
            ..RetentionBounds::default()
        };
        let off = CompactionConfig::default();
        let done = self.log.housekeep(without_one, before.get(), &off);
        if self.log.earliest_offset() < before {
            self.next_step = NextStep::DeleteBefore(before);
        }
        done.failed.map_or(Ok(()), |(_, error)| Err(error))
    }

    /// The transactions whose producers have to be asked now ([`TxnTable::questions`]).
    pub fn questions(&mut self, group: &[u8], max: usize) -> Vec<Vec<u8>> {
        self.table.questions(group, self.log.now_monotonic(), max)
    }

    /// The transactions that the broker has to end now ([`TxnTable::overdue`]).
    pub fn overdue(&mut self, max: usize) -> Vec<Vec<u8>> {
        self.table.overdue(self.log.now_monotonic(), max)
    }

    /// When there is something to do again without a request, on the monotonic clock: the next step of a cleaning, or a
    /// transaction whose time is over. `None` if there is nothing.
    #[must_use]
    pub fn due_at(&self) -> Option<u64> {
        let is_cleaning = !matches!(self.next_step, NextStep::Begin);
        if is_cleaning && self.log.is_housekeeping_due() {
            return Some(0);
        }
        self.table.next_overdue()
    }

    /// The open transactions: their ids and messages.
    pub fn messages(&self) -> impl Iterator<Item = (&[u8], &HalfMessage)> {
        let messages = self.messages.iter();
        messages.map(|(txn_id, half)| (txn_id.as_slice(), half))
    }

    /// How many bytes they have in memory ([`resident_bytes`]).
    #[must_use]
    pub fn message_bytes(&self) -> u64 {
        self.message_bytes
    }

    /// The log of the store.
    #[must_use]
    pub fn log(&self) -> &Log<F, C> {
        &self.log
    }

    /// What [`Log::look_after_file`] does, for the log of the store.
    pub fn look_after_file(&mut self) {
        self.log.look_after_file();
    }

    fn keep(&mut self, txn_id: &[u8], stream: &str, message: &Append<'_>, prepared_at: Offset) {
        self.drop_message(txn_id);
        let half = HalfMessage {
            stream: stream.to_string(),
            timestamp_ms: message.timestamp_ms,
            key: message.key.to_vec(),
            headers: message.headers.to_vec(),
            payload: message.payload.to_vec(),
            flags: message.flags,
            prepared_at,
        };
        let bytes = resident_bytes(txn_id, stream, message);
        self.message_bytes = self.message_bytes.saturating_add(bytes);
        self.messages.insert(txn_id.to_vec(), half);
    }

    fn drop_message(&mut self, txn_id: &[u8]) {
        if let Some(half) = self.messages.remove(txn_id) {
            let bytes = resident_bytes(txn_id, &half.stream, &half.message());
            self.message_bytes = self.message_bytes.saturating_sub(bytes);
        }
    }
}

/// Stores the message of an open transaction. `prepared_at` is where this was done for the first time, unless that is now.
fn append_open<F: Filesystem, C: Clock>(
    log: &mut Log<F, C>,
    txn_id: &[u8],
    group: &[u8],
    stream: &str,
    message: &Append<'_>,
    prepared_at: Option<Offset>,
) -> Result<Offset, StorageError> {
    let entry = Entry::Open {
        txn_id,
        stream,
        flags: message.flags,
        headers: message.headers,
        group,
        prepared_at,
    };
    log.append(&Append {
        flags: without_key_flag(message.flags),
        headers: &entry.encode()?,
        ..*message
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::io::RandomAccessFile;
    use crate::io::Reservation;
    use crate::limited::LimitedFs;
    use crate::log::{DamagedSegments, HOUSEKEEPING_PAUSE_NANOS};
    use crate::sim::{seeds, SplitMix64};
    use ironbus_core::clock::ManualClock;
    use ironbus_core::txn::TxnState;
    use std::sync::Arc;

    type Store<F> = TxnStore<F, Arc<ManualClock>>;

    const COMMITTED: TxnOutcome = TxnOutcome::Committed(Offset::new(0x0102_0304_0506_0708));

    fn start<F: Filesystem>(fs: &F) -> Result<Store<F>, StorageError> {
        start_with(fs, TxnConfig::default())
    }

    fn start_with<F: Filesystem>(fs: &F, config: TxnConfig) -> Result<Store<F>, StorageError> {
        let clock = Arc::new(ManualClock::new());
        TxnStore::open(
            fs,
            clock,
            LogConfig::default(),
            config,
            AtRestCrypto::default(),
        )
    }

    fn message(payload: &[u8]) -> Append<'_> {
        Append {
            timestamp_ms: 1234,
            flags: RecordFlags::COMPRESSED,
            key: b"key",
            headers: b"headers",
            payload,
        }
    }

    fn end<F: Filesystem>(store: &mut Store<F>, id: &[u8], outcome: TxnOutcome) {
        let ids = [id.to_vec()];
        let (ended, result) = store.end(&ids, outcome);
        result.unwrap();
        assert_eq!(ended, ids);
    }

    /// The id of an open transaction, its group, and its message.
    type Open = (Vec<u8>, Option<Vec<u8>>, Option<HalfMessage>);

    /// Everything that a start has to find out again.
    #[derive(Debug, PartialEq)]
    struct Contents {
        open: Vec<Open>,
        results: Vec<(Vec<u8>, TxnOutcome, u64)>,
        message_bytes: u64,
    }

    fn contents<F: Filesystem>(store: &Store<F>) -> Contents {
        let table = store.table();
        let open = table.open_ids().map(|id| {
            let group = table.group_of(id).map(<[u8]>::to_vec);
            (id.to_vec(), group, store.message(id).cloned())
        });
        let mut open: Vec<_> = open.collect();
        open.sort_by(|a, b| a.0.cmp(&b.0));
        let results = table.results().map(|(id, how, at)| (id.to_vec(), how, at));
        Contents {
            open,
            results: results.collect(),
            message_bytes: store.message_bytes,
        }
    }

    #[test]
    fn a_start_finds_the_same_transactions() {
        let fs = InMemoryFs::new();
        let mut store = start(&fs).unwrap();
        let plain = Append {
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            ..message(b"")
        };
        store
            .prepare(b"open", b"group", "orders", &message(b"payload"))
            .unwrap();
        store.prepare(b"plain", b"", "", &plain).unwrap();
        for id in [b"1", b"2", b"3"] {
            store.prepare(id, b"group", "orders", &message(id)).unwrap();
        }
        for (id, outcome) in [(b"3", COMMITTED), (b"1", TxnOutcome::RolledBack)] {
            end(&mut store, id, outcome);
        }
        // An id can be used again as soon as the broker has forgotten the old result.
        for payload in [&b"old"[..], b"new"] {
            store
                .prepare(b"again", b"group", "orders", &message(payload))
                .unwrap();
        }
        let expected = HalfMessage {
            stream: "orders".to_string(),
            timestamp_ms: 1234,
            key: b"key".to_vec(),
            headers: b"headers".to_vec(),
            payload: b"new".to_vec(),
            flags: RecordFlags::COMPRESSED,
            prepared_at: Offset::new(8),
        };
        for _ in 0..3 {
            assert_eq!(store.message(b"again"), Some(&expected));
            assert_eq!(store.message(b"1"), None);
            assert_eq!(store.table().open_count(), 4);
            let results: Vec<_> = store.table().results().map(|result| result.0).collect();
            assert_eq!(results, [b"3", b"1"]);
            let restarted = start(&fs).unwrap();
            assert_eq!(contents(&store), contents(&restarted));
            store = restarted;
        }
    }

    /// The time in which its producer can say something does not go on while there is no broker.
    #[test]
    fn a_transaction_has_the_whole_time_again_after_a_start() {
        let fs = InMemoryFs::new();
        start(&fs)
            .unwrap()
            .prepare(b"id", b"group", "", &message(b""))
            .unwrap();
        let clock = Arc::new(ManualClock::new());
        clock.advance_monotonic_nanos(1_000_000);
        let config = TxnConfig {
            timeout_ms: 2,
            ..TxnConfig::default()
        };
        let mut store = TxnStore::open(
            &fs,
            clock.clone(),
            LogConfig::default(),
            config,
            AtRestCrypto::default(),
        )
        .unwrap();
        assert!(store.questions(b"group", 10).is_empty());
        clock.advance_monotonic_nanos(1_000_000);
        assert_eq!(store.questions(b"group", 10), [b"id"]);
        assert!(store.overdue(10).is_empty());
        clock.advance_monotonic_nanos(1_000_000);
        assert_eq!(store.overdue(10), [b"id"]);
        let without_limit = TxnConfig {
            timeout_ms: 0,
            ..config
        };
        store.set_config(without_limit);
        clock.advance_monotonic_nanos(1_000_000_000_000);
        assert!(store.overdue(10).is_empty());
    }

    const OPEN: Entry<'_> = Entry::Open {
        txn_id: b"id",
        stream: "orders",
        flags: RecordFlags::COMPRESSED,
        headers: b"headers",
        group: b"group",
        prepared_at: Some(Offset::new(0x0102_0304_0506_0708)),
    };

    const RESULT: Entry<'_> = Entry::Result {
        txn_id: b"id",
        outcome: COMMITTED,
    };

    fn with_crc(fields: &[u8]) -> Vec<u8> {
        [fields, &crc32c(fields).to_le_bytes()].concat()
    }

    /// The broker has to be able to read what is on the disk.
    #[test]
    fn the_formats_on_the_disk_do_not_change() {
        let place = b"\x08\x07\x06\x05\x04\x03\x02\x01";
        let open = b"TXNH\x02\x02\0\x06\0\x07\0\x01\x05\0";
        let open = [&open[..], place, b"idordersheadersgroup"].concat();
        let result = [&b"TXNO\x01\0\x02\0"[..], place, b"id"].concat();
        for (entry, fields) in [(OPEN, open), (RESULT, result)] {
            assert_eq!(entry.encode().unwrap(), with_crc(&fields));
            assert_eq!(Entry::decode(&with_crc(&fields)), Some(entry));
        }

        let rolled_back = Entry::Result {
            txn_id: b"",
            outcome: TxnOutcome::RolledBack,
        };
        let fields = b"TXNO\x01\x01\0\0\0\0\0\0\0\0\0\0";
        assert_eq!(rolled_back.encode().unwrap(), with_crc(fields));
        assert_eq!(Entry::decode(&with_crc(fields)), Some(rolled_back));

        // Version 0.1.0 has written this.
        let old = b"TXNH\x01\x02\0\x06\0\x07\0\x01idordersheaders";
        let expected = Entry::Open {
            txn_id: b"id",
            stream: "orders",
            flags: RecordFlags::COMPRESSED,
            headers: b"headers",
            group: b"",
            prepared_at: None,
        };
        assert_eq!(Entry::decode(&with_crc(old)), Some(expected));
    }

    #[test]
    fn headers_that_say_something_else_are_not_misread() {
        for entry in [OPEN, RESULT] {
            let headers = entry.encode().unwrap();
            let fields = &headers[..headers.len() - 4];
            for len in 0..headers.len() {
                assert_eq!(Entry::decode(&headers[..len]), None);
                // Also not if somebody has made the checksum fit.
                let is_whole = len == fields.len();
                assert_eq!(
                    Entry::decode(&with_crc(&headers[..len])).is_some(),
                    is_whole
                );
            }
            for i in 0..headers.len() {
                let mut damaged = headers.clone();
                damaged[i] ^= 1;
                assert_eq!(Entry::decode(&damaged), None);
            }
            // The magic, the version, and the kind of a result or the length of an id.
            for i in 0..6 {
                let mut other = fields.to_vec();
                other[i] ^= 0x80;
                assert_eq!(Entry::decode(&with_crc(&other)), None, "{i}");
            }
        }
        let no_name = b"TXNH\x01\0\0\x01\0\0\0\0\xff";
        assert_eq!(Entry::decode(&with_crc(no_name)), None);
    }

    /// Older versions also have written how often they had asked for a transaction.
    #[test]
    fn the_transactions_of_an_older_version_are_still_there() {
        let fs = InMemoryFs::new();
        let dir = fs.subdir(TXN_SUBDIR).unwrap();
        let mut log = Log::open(dir, ManualClock::new(), LogConfig::default()).unwrap();
        let transactions = [
            &b"TXNH\x01\x01\0\x01\0\x01\0\0ash"[..],
            b"TXNH\x01\x01\0\x01\0\x01\0\0bsh",
            b"TXNO\x01\x01\x01\0\0\0\0\0\0\0\0\0b",
        ];
        let question = &b"TXNB\x01\x01\0\x02\0\0\0\x04\0\0\0\0\0\0\0a"[..];
        for headers in transactions.into_iter().chain([question; 30]) {
            let headers = with_crc(headers);
            log.append(&Append {
                headers: &headers,
                ..message(b"payload")
            })
            .unwrap();
        }
        log.sync().unwrap();
        drop(log);

        let mut store = start(&fs).unwrap();
        assert_eq!(store.table().open_ids().collect::<Vec<_>>(), [b"a"]);
        assert_eq!(store.table().group_of(b"a"), None);
        let open = store.message(b"a").unwrap();
        let sent = Append {
            flags: RecordFlags::EMPTY,
            headers: b"h",
            ..message(b"payload")
        };
        assert!(open.is_same("s", &sent));
        assert_eq!(open.prepared_at, Offset::ZERO);
        let rolled_back = TxnState::Ended(TxnOutcome::RolledBack);
        assert_eq!(store.table().state(b"b"), Some(rolled_back));

        // A cleaning stores them again as this version does it.
        let expected = contents(&store);
        store.spare_bytes = 0;
        for _ in 0..3 {
            store.clean().unwrap();
        }
        assert!(store.log().earliest_offset() > Offset::ZERO);
        assert_eq!(contents(&start(&fs).unwrap()), expected);
    }

    #[test]
    fn a_damaged_record_costs_only_its_own_transaction() {
        let fs = InMemoryFs::new();
        let config = LogConfig {
            max_segment_bytes: 500,
            ..LogConfig::default()
        };
        let open = |config| {
            TxnStore::open(
                &fs,
                ManualClock::new(),
                config,
                TxnConfig::default(),
                AtRestCrypto::default(),
            )
        };
        let mut store = open(config).unwrap();
        for id in 0..12_u8 {
            store.prepare(&[id], b"", "orders", &message(b"p")).unwrap();
        }
        assert!(store.log().segment_count() > 1);
        let file = fs.subdir(TXN_SUBDIR).unwrap();
        let file = file.open(&crate::naming::segment_file_name(0)).unwrap();
        let mut bytes = file.snapshot();
        let first = ironbus_core::codec::decode(&bytes[64..]).unwrap().1;
        bytes[64 + first + 5] ^= 1;
        file.write_all_at(&bytes, 0).unwrap();

        assert!(matches!(open(config), Err(StorageError::Damaged(_))));
        let accept = config.with_damaged_segments(DamagedSegments::Accept);
        for config in [accept, config] {
            let store = open(config).unwrap();
            assert_eq!(store.table().open_count(), 11);
            for id in 0..12_u8 {
                assert_eq!(store.message(&[id]).is_some(), id != 1);
            }
        }
    }

    #[test]
    fn a_repeated_request_has_the_same_message() {
        let mut store = start(&InMemoryFs::new()).unwrap();
        let sent = message(b"payload");
        let check =
            |store: &Store<_>, stream, message| store.check_prepare(b"id", stream, &message);
        assert_eq!(check(&store, "s", sent), Ok(PrepareDecision::New));
        store.prepare(b"id", b"", "s", &sent).unwrap();
        // The flag for the key is that of the record, not of the message.
        let same = Append {
            timestamp_ms: 5,
            flags: sent.flags.with(RecordFlags::HAS_KEY),
            ..sent
        };
        assert_eq!(check(&store, "s", same), Ok(PrepareDecision::Repeated));
        let others = [
            ("other", sent),
            (
                "s",
                Append {
                    flags: RecordFlags::EMPTY,
                    ..sent
                },
            ),
            ("s", Append { key: b"", ..sent }),
            (
                "s",
                Append {
                    headers: b"header",
                    ..sent
                },
            ),
            (
                "s",
                Append {
                    payload: b"payloads",
                    ..sent
                },
            ),
        ];
        for (stream, other) in others {
            assert_eq!(check(&store, stream, other), Err(TxnError::TxnIdInUse));
        }
    }

    #[test]
    fn the_messages_can_only_take_so_much_memory() {
        let budget = 2 * resident_bytes(b"1", "s", &message(b"12345"));
        assert_eq!(budget, 2 * (1 + 1 + 3 + 7 + 5));
        let config = TxnConfig {
            max_prepared_bytes: budget,
            ..TxnConfig::default()
        };
        let mut store = start_with(&InMemoryFs::new(), config).unwrap();
        let refused = Err(TxnError::TooManyPreparedBytes { budget });
        let check = |store: &Store<_>, payload| store.check_prepare(b"3", "s", &message(payload));
        store.prepare(b"1", b"", "s", &message(b"12345")).unwrap();
        assert_eq!(check(&store, b"12345"), Ok(PrepareDecision::New));
        assert_eq!(check(&store, b"123456"), refused);
        // A start takes over what there is, also if it is more.
        store.prepare(b"2", b"", "s", &message(b"1234567")).unwrap();
        assert_eq!(check(&store, b""), refused);
        // A repeated request needs no space.
        let repeated = store.check_prepare(b"1", "s", &message(b"12345"));
        assert_eq!(repeated, Ok(PrepareDecision::Repeated));
        end(&mut store, b"2", TxnOutcome::RolledBack);
        assert_eq!(check(&store, b"12345"), Ok(PrepareDecision::New));
        end(&mut store, b"1", COMMITTED);
        assert_eq!(store.message_bytes, 0);
    }

    #[test]
    fn a_field_that_is_too_long_is_refused() {
        let long = "x".repeat(65_536);
        let mut store = start(&InMemoryFs::new()).unwrap();
        let headers = Append {
            headers: long.as_bytes(),
            ..message(b"")
        };
        assert!(store.prepare(b"id", b"", &long, &message(b"")).is_err());
        assert!(store
            .prepare(b"id", long.as_bytes(), "", &message(b""))
            .is_err());
        assert!(store.prepare(b"id", b"", "", &headers).is_err());
        assert_eq!(store.log().next_offset(), Offset::ZERO);
        assert_eq!(store.table().open_count(), 0);
        store
            .prepare(b"id", b"", &long[1..], &message(b""))
            .unwrap();
    }

    /// Whatever the store has confirmed is still there after a power loss, and nothing else has ended.
    #[test]
    fn nothing_that_is_confirmed_gets_lost() {
        let ids = [b"1".to_vec(), b"2".to_vec(), b"3".to_vec()];
        let mut is_done = false;
        for changes in 0..100 {
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            control.stop_after(changes);
            let mut open = Vec::new();
            let mut ended = Vec::new();
            if let Ok(mut store) = start(&fs) {
                for id in &ids {
                    if store.prepare(id, b"group", "s", &message(id)).is_ok() {
                        open.push(id.clone());
                    }
                }
                let known: Vec<_> = store.table().open_ids().map(<[u8]>::to_vec).collect();
                assert_eq!(known.len(), open.len());
                if open.len() == 3 {
                    let (first, result) = store.end(&ids[..2], TxnOutcome::RolledBack);
                    ended = first.to_vec();
                    is_done = result.is_ok();
                    assert_eq!(store.table().open_count(), 3 - ended.len());
                    assert_eq!(store.messages.len(), 3 - ended.len());
                }
            }
            disk.simulate_power_loss();
            let store = start(&disk).unwrap();
            for id in &ids {
                let state = store.table().state(id);
                if ended.contains(id) {
                    assert_eq!(state, Some(TxnState::Ended(TxnOutcome::RolledBack)));
                } else if open.contains(id) {
                    // Nobody has got an answer for it.
                    let is_open = state == Some(TxnState::Open);
                    assert!(
                        is_open || state.is_some() && id != b"3",
                        "{changes}: {state:?}"
                    );
                }
            }
            if is_done {
                break;
            }
        }
        assert!(is_done);
    }

    /// If there is only space for some of the results, those have ended.
    #[test]
    fn some_transactions_can_end_without_the_others() {
        let mut counts = std::collections::BTreeSet::new();
        for free in (0..600).step_by(20) {
            let disk = InMemoryFs::new();
            let (fs, space) = LimitedFs::new(disk.clone(), 1 << 30);
            space.set_reservation(Reservation::Nothing);
            let mut store = start(&fs).unwrap();
            let ids: Vec<Vec<u8>> = (0..5_u8).map(|id| vec![id]).collect();
            for id in &ids {
                store.prepare(id, b"group", "s", &message(id)).unwrap();
            }
            space.set_free(free);
            let (ended, result) = store.end(&ids, COMMITTED);
            assert_eq!(result.is_ok(), ended.len() == 5);
            assert_eq!(ended, &ids[..ended.len()]);
            assert_eq!(store.table().results().count(), ended.len());
            counts.insert(ended.len());

            space.set_free(1 << 30);
            assert_eq!(contents(&store), contents(&start(&fs).unwrap()));
            let rest = ids[ended.len()..].to_vec();
            store.end(&rest, COMMITTED).1.unwrap();
            assert_eq!(store.table().open_count(), 0);
        }
        assert!(counts.len() > 3, "{counts:?}");
    }

    /// The transactions come and go for a long time, and sometimes the power fails. Some are open for longer than others, and
    /// only some results are remembered.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_log_has_little_more_than_is_needed() {
        for seed in seeds(1..2) {
            check_size(&AtRestCrypto::default(), seed);
            #[cfg(feature = "encryption")]
            {
                let key = crate::crypto::AeadKey::from_bytes([3; 32]);
                check_size(&AtRestCrypto::with_key(7, key), seed);
            }
        }
    }

    fn check_size(at_rest: &AtRestCrypto, seed: u64) {
        const SPARE_BYTES: u64 = 10_000;
        const LARGEST: usize = 2_000;
        let log = LogConfig {
            max_segment_bytes: 5_000,
            ..LogConfig::default()
        };
        let config = TxnConfig {
            max_results: 10,
            ..TxnConfig::default()
        };
        let disk = InMemoryFs::new();
        let start = || {
            let clock = Arc::new(ManualClock::new());
            let mut store = TxnStore::open(&disk, clock, log, config, at_rest.clone()).unwrap();
            store.spare_bytes = SPARE_BYTES;
            store
        };
        let mut random = SplitMix64::new(seed);
        let mut below = |end: usize| usize::try_from(random.next_u64() % end as u64).unwrap();
        let mut store = start();
        let mut stored = 0;
        let mut most = 0;
        // Since the last time that there was nothing to clean: the most bytes that were needed, and how often the power has failed.
        let (mut needed, mut failures) = (0, 0);
        // How many bytes were written for requests, and how many for cleaning.
        let mut written = [0, 0];
        for _ in 0..4_000 {
            let start_at = store.log().physical_bytes_written();
            let id = [u8::try_from(below(40)).unwrap()];
            match store.table().state(&id) {
                // The first ones stay open for long.
                Some(TxnState::Open) if id[0] > 5 || below(100) == 0 => {
                    let outcome = [COMMITTED, TxnOutcome::RolledBack][below(2)];
                    end(&mut store, &id, outcome);
                }
                Some(_) => {}
                None => {
                    let payload = vec![b'x'; below(LARGEST)];
                    let message = message(&payload);
                    store.prepare(&id, b"group", "s", &message).unwrap();
                    stored += payload.len();
                }
            }
            let requests_at = store.log().physical_bytes_written();
            store.clean().unwrap();
            written[0] += requests_at - start_at;
            written[1] += store.log().physical_bytes_written() - requests_at;
            let bytes = store.log().durable_record_bytes();
            if bytes <= 2 * store.needed_bytes() + SPARE_BYTES {
                (needed, failures) = (0, 0);
            }
            needed = needed.max(store.needed_bytes());
            // While the needed ones are stored again and the old ones are deleted, some more can come. After a power failure, the
            // cleaning begins again.
            let limit = (3 + failures) * needed + SPARE_BYTES + 10 * LARGEST as u64;
            assert!(bytes <= limit, "seed {seed}: {bytes} {limit}");
            most = most.max(bytes);
            if below(50) == 0 {
                let expected = contents(&store);
                disk.simulate_power_loss_with(below(8) as u64);
                store = start();
                assert_eq!(contents(&store), expected);
                failures += 1;
            }
        }
        assert!(stored as u64 > 5 * most, "seed {seed}: {stored} {most}");
        // It is not worth it to clean more often.
        assert!(written[1] < written[0], "seed {seed}: {written:?}");
    }

    /// A store in which there is something to delete, and what a start has to find in it.
    fn start_with_much_to_delete(disk: &InMemoryFs, payload: &[u8]) -> TxnConfig {
        let config = TxnConfig {
            max_results: 3,
            ..TxnConfig::default()
        };
        let mut store = start_with(disk, config).unwrap();
        for id in 0..20_u8 {
            store
                .prepare(&[id], b"group", "s", &message(payload))
                .unwrap();
            if id % 5 > 0 {
                end(&mut store, &[id], COMMITTED);
            }
        }
        config
    }

    /// The power can fail at any time. What is not needed any more can still be there then, but nothing else is missing.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_cleaning_can_be_interrupted() {
        for written in [0, 1, 2, u64::MAX] {
            let mut is_done = false;
            for changes in 0..100 {
                let disk = InMemoryFs::new();
                let config = start_with_much_to_delete(&disk, &[b'x'; 1_000]);
                let expected = contents(&start_with(&disk, config).unwrap());
                let (fs, control) = FaultFs::new(disk.clone());
                let mut store = start_with(&fs, config).unwrap();
                store.spare_bytes = 0;
                control.stop_after(control.change_count() + changes);
                is_done = (0..3).all(|_| store.clean().is_ok());
                assert_eq!(contents(&store), expected);
                let first = store.log().earliest_offset();
                assert!(!is_done || first > Offset::ZERO, "{changes}");
                drop(store);
                disk.simulate_power_loss_with(written);
                let store = start_with(&disk, config).unwrap();
                assert_eq!(contents(&store), expected, "{written} {changes}");
                if is_done {
                    break;
                }
            }
            assert!(is_done);
        }
    }

    /// Messages leave some of the disk free. A result also gets this space, or a full disk could stay full.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_result_can_take_the_last_space() {
        const KEPT_FREE: u64 = 1_000_000;
        let (fs, space) = LimitedFs::new(InMemoryFs::new(), 1 << 30);
        let log = LogConfig {
            min_free_bytes: Some(KEPT_FREE),
            ..LogConfig::default()
        };
        let mut store = TxnStore::open(
            &fs,
            Arc::new(ManualClock::new()),
            log,
            TxnConfig::default(),
            AtRestCrypto::default(),
        )
        .unwrap();
        let ids: Vec<Vec<u8>> = (0..4_000_u16).map(|id| id.to_le_bytes().to_vec()).collect();
        for id in &ids {
            store.prepare(id, b"group", "s", &message(b"")).unwrap();
        }
        let is_refused = |store: &mut Store<_>| {
            let refused = store.prepare(b"id", b"group", "s", &message(&vec![b'x'; 200_000]));
            matches!(refused, Err(StorageError::DiskFull(_)))
        };
        space.set_free(KEPT_FREE);
        assert!(is_refused(&mut store));
        let written = store.log().physical_bytes_written();
        let (ended, result) = store.end(&ids, TxnOutcome::RolledBack);
        result.unwrap();
        assert_eq!(ended.len(), ids.len());
        // It does not take more of it than it needs.
        let written = store.log().physical_bytes_written() - written;
        assert!(space.free() < KEPT_FREE, "{written}");
        assert!(space.free() >= KEPT_FREE - written, "{written}");
        assert!(is_refused(&mut store));

        // Not more than there is, also on a disk where this would only be noticed later.
        space.set_free(0);
        for reservation in [Reservation::Kept, Reservation::Unsure, Reservation::Nothing] {
            for is_found_by_sync in [false, true] {
                space.set_reservation(reservation);
                space.set_found_by_sync(is_found_by_sync);
                let refused = store.log.append_urgent(&message(&vec![b'x'; 200_000]));
                assert!(matches!(refused, Err(StorageError::DiskFull(_))));
                store.log.sync().unwrap();
            }
        }
    }

    /// The messages have to be stored again before the old ones can be deleted. If there is no space for them, the broker
    /// tries it again later.
    #[test]
    fn a_cleaning_waits_for_space() {
        let disk = InMemoryFs::new();
        let config = start_with_much_to_delete(&disk, &[b'x'; 1_000]);
        let (fs, space) = LimitedFs::new(disk.clone(), 1 << 30);
        space.set_reservation(Reservation::Nothing);
        let clock = Arc::new(ManualClock::new());
        let mut store = TxnStore::open(
            &fs,
            Arc::clone(&clock),
            LogConfig::default(),
            config,
            AtRestCrypto::default(),
        )
        .unwrap();
        store.spare_bytes = 0;
        let expected = contents(&store);
        store.clean().unwrap();
        assert!(matches!(store.next_step, NextStep::StoreAgain(..)));
        assert_eq!(store.due_at(), Some(0));
        space.set_free(2_500);
        for _ in 0..3 {
            assert!(store.clean().is_err());
            // It does not try it all the time.
            assert_ne!(store.due_at(), Some(0));
            store.clean().unwrap();
            assert_eq!(contents(&store), expected);
            assert_eq!(contents(&start_with(&disk, config).unwrap()), expected);
            clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
        }
        space.set_free(1 << 30);
        let before = store.log().durable_record_bytes();
        store.clean().unwrap();
        store.clean().unwrap();
        assert!(store.log().durable_record_bytes() < before / 2);
        assert_eq!(contents(&start_with(&disk, config).unwrap()), expected);
        // Now the next thing is the end of the transactions that are still open.
        assert_eq!(store.due_at(), store.table().next_overdue());
        assert_ne!(store.due_at(), Some(0));
        for id in [0, 5, 10, 15] {
            end(&mut store, &[id], TxnOutcome::RolledBack);
        }
        assert_eq!(store.due_at(), None);
    }

    /// Not even the first cleaning after an update holds the broker up, which can find a lot to delete.
    #[test]
    fn a_step_deletes_one_segment() {
        let log = LogConfig {
            max_segment_bytes: 5_000,
            ..LogConfig::default()
        };
        let disk = InMemoryFs::new();
        let config = start_with_much_to_delete(&disk, b"");
        let mut store = TxnStore::open(
            &disk,
            Arc::new(ManualClock::new()),
            log,
            config,
            AtRestCrypto::default(),
        )
        .unwrap();
        store.spare_bytes = 1_000;
        for id in 100..200_u8 {
            store
                .prepare(&[id], b"group", "s", &message(&[b'x'; 1_000]))
                .unwrap();
            end(&mut store, &[id], COMMITTED);
        }
        for _ in 0..2 {
            store.clean().unwrap();
        }
        assert!(matches!(store.next_step, NextStep::DeleteBefore(..)));
        let old = store.log().segment_count() - 1;
        assert!(old > 10, "{old}");
        for left in (0..old).rev() {
            store.clean().unwrap();
            assert_eq!(store.log().segment_count(), left + 1);
        }
        // There is nothing more to do.
        let written = store.log().physical_bytes_written();
        for _ in 0..3 {
            store.clean().unwrap();
        }
        assert_eq!(store.log().physical_bytes_written(), written);
        let expected = contents(&store);
        assert_eq!(contents(&start_with(&disk, config).unwrap()), expected);
    }

    /// Nobody has to wait long because of a cleaning, but it must be faster than the log grows.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_cleaning_is_done_in_steps() {
        let disk = InMemoryFs::new();
        let config = start_with_much_to_delete(&disk, &vec![b'x'; 100_000]);
        let mut store = start_with(&disk, config).unwrap();
        store.spare_bytes = 0;
        // The new group of a transaction is stored together with its message.
        store.set_group(&[0], b"other");
        store.clean().unwrap();
        let mut written = || {
            let before = store.log().physical_bytes_written();
            store.clean().unwrap();
            store.log().physical_bytes_written() - before
        };
        // There are four messages. One of them is already more than what is stored again at once.
        for _ in 0..2 {
            let step = written();
            assert!((100_000..101_000).contains(&step), "{step}");
        }
        store
            .prepare(b"other", b"", "s", &message(&vec![b'x'; 80_000]))
            .unwrap();
        let before = store.log().physical_bytes_written();
        store.clean().unwrap();
        let step = store.log().physical_bytes_written() - before;
        assert!((200_000..201_000).contains(&step), "{step}");
        assert!(matches!(store.next_step, NextStep::StoreAgain(..)));
        store.clean().unwrap();
        assert!(matches!(store.next_step, NextStep::DeleteBefore(..)));
        store.clean().unwrap();
        assert!(store.log().durable_record_bytes() < 500_000);
        let expected = contents(&store);
        assert_eq!(contents(&start_with(&disk, config).unwrap()), expected);
    }
}
