// SPDX-License-Identifier: MIT OR Apache-2.0
//! Publishing to named streams (#1193).
//!
//! A sync takes far longer than everything else that a message needs. So the broker first appends all messages that are
//! waiting, whichever streams they are for ([`Engine::append_to_named`]). Then it syncs each log with new ones once, several of
//! them at the same time ([`Engine::commit_named`]). Only then do the producers get their answers ([`Engine::final_outcome`]),
//! because a message that is confirmed has to be on the disk. No consumer sees it before that, either.
//!
//! Each log stands for itself. If one cannot be synced, it takes no messages any more, and whoever has published to it hears
//! that. The others go on.

use super::logs::LogId;
use super::{
    numbered, shared_mode_unsupported, AppendOutcome, DedupRequest, Destination, Engine,
    EngineError, Target, MAX_PARTITIONS,
};
use crate::flusher::sync_files;
use ironbus_core::clock::Clock;
use ironbus_core::partition::PartitionIndex;
use ironbus_core::types::Offset;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, Log};
use ironbus_storage::segment::StorageError;
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::StreamId;

/// The lower bits of what the broker remembers about a message are its offset. Those above say which partition or priority
/// level it is in.
const OFFSET_BITS: u32 = 52;
const _: () = assert!(MAX_PARTITIONS as u64 <= 1 << (u64::BITS - OFFSET_BITS));

/// What has become of a message for a named stream. It only counts after the next commit ([`Engine::final_outcome`]).
#[derive(Debug)]
pub(crate) struct Appended {
    log: LogId,
    outcome: AppendOutcome,
}

impl Appended {
    /// Whether the message was stored. Otherwise the stream has it already, or it was refused.
    pub(crate) fn is_new(&self) -> bool {
        matches!(self.outcome, AppendOutcome::Appended(_))
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Appends a message to a named stream. If there is no such stream, this creates it. A message with `dedup` is only stored
    /// if the stream does not have it yet.
    ///
    /// # Errors
    /// Same as [`Engine::produce_in_stream`].
    pub(crate) fn append_to_named(
        &mut self,
        to: &Destination<'_>,
        message: &Append<'_>,
        dedup: Option<&DedupRequest<'_>>,
    ) -> Result<Appended, EngineError> {
        let appended = self.append_unless_known(to, message, dedup);
        if let Err(EngineError::Storage(StorageError::WriterFrozen)) = appended {
            self.check_not_stopped(&StreamId::named(to.stream)?)?;
        }
        appended
    }

    fn append_unless_known(
        &mut self,
        to: &Destination<'_>,
        message: &Append<'_>,
        dedup: Option<&DedupRequest<'_>>,
    ) -> Result<Appended, EngineError> {
        let &Destination {
            stream,
            subject,
            priority,
        } = to;
        self.check_no_mirror(stream)?;
        let message = &self.with_a_time(message);
        let delayed_headers = self.with_due_time(message.headers)?;
        let delayed = delayed_headers.as_ref().map(|headers| Append {
            headers,
            ..*message
        });
        let message = delayed.as_ref().unwrap_or(message);
        let id = StreamId::named(stream)?;
        self.check_available(stream)?;
        // What the log says is known for longer than what the broker remembers. But not every log can say it.
        let mark = dedup.and_then(DedupRequest::mark);
        let mark = mark.filter(|_| self.has_own_log(&id));
        let recent = dedup.filter(|_| mark.is_none());
        let is_known = match (&mark, recent) {
            (Some(mark), _) => self.recognise_in_stream(&id, mark)?,
            (None, Some(message)) => self.recognise_recent(stream, message),
            (None, None) => None,
        };
        // This comes before the limit of the tenant, because a repeated message takes no space.
        if let Some(outcome) = is_known {
            return Ok(self.find(id, outcome));
        }
        let is_first = mark.is_some() && !self.known_named_streams.contains(&id);
        let mut stored = Vec::new();
        let compressed = self.compressed(message, &mut stored);
        let message = compressed.as_ref().unwrap_or(message);
        let marked_headers;
        let marked;
        let message = match &mark {
            None => message,
            Some(mark) => {
                marked_headers = numbered::marked_headers(mark, message, None);
                marked = numbered::with_mark(message, &marked_headers);
                &marked
            }
        };
        // For the message of a transaction, there is room since it was prepared.
        if !dedup.is_some_and(|message| numbered::is_of_txn(message.producer_id)) {
            self.reserve_tenant_bytes(&id, self.stored_len(&id, message, subject))?;
        }
        let part = self.part_for(&id, message.key, priority);
        let log = LogId { stream: id, part };
        let offset = self.append_to_log(&log, message, subject)?;
        self.accepted(stream);
        if is_first {
            // Nobody has looked for the producer, because the stream was not there yet.
            self.add_producers(1);
        }
        if let Some(message) = recent {
            // This is before the sync, so that the message is recognised if it comes again until then. The answers to both
            // wait for the sync.
            self.remember(stream, message, in_part(part, offset));
        }
        if !self.uncommitted.contains(&log) {
            self.uncommitted.insert(log.clone());
        }
        Ok(Appended {
            log,
            outcome: AppendOutcome::Appended(offset),
        })
    }

    /// Finds out which log of the stream `id` has a message that is known already.
    fn find(&self, id: StreamId, outcome: AppendOutcome) -> Appended {
        match outcome {
            AppendOutcome::Duplicate(place) if self.partitioned.contains_key(&id) => {
                let (part, offset) = split(place);
                Appended {
                    log: LogId {
                        stream: id,
                        part: Some(part),
                    },
                    outcome: AppendOutcome::Duplicate(offset),
                }
            }
            outcome => Appended {
                log: LogId::of(id),
                outcome,
            },
        }
    }

    /// The partition or priority level of the stream `id` that a message goes to. `None` if the stream has neither.
    fn part_for(&mut self, id: &StreamId, key: &[u8], priority: u8) -> Option<u32> {
        // A stream with priority levels is in the map of the partitioned ones, too (#553).
        let has_levels = self.priority_streams.contains(id);
        let parts = self.partitioned.get_mut(id)?;
        let part = if has_levels {
            // The producer need not know how many levels there are.
            u32::from(priority).min(parts.count().get() - 1)
        } else {
            // The key decides which partition gets it (#693).
            parts.next_partition(key).get()
        };
        Some(part)
    }

    /// Appends a message to the log of a named stream, or of one of its parts, and makes room for it if necessary.
    fn append_to_log(
        &mut self,
        log: &LogId,
        message: &Append<'_>,
        subject: &[u8],
    ) -> Result<Offset, EngineError> {
        let id = &log.stream;
        let appended = if let Some(part) = log.part {
            // The declaration refuses such a stream already. This is for one that is older than the key.
            if self.log.is_at_rest_encrypted() {
                return Err(EngineError::EncryptedPartitionedStreamUnsupported);
            }
            let part = PartitionIndex::new(part);
            self.append_making_room(Target::Partition(id, part), message, |engine| {
                let log = engine.partition_log_mut(id, part);
                let error = || std::io::Error::other("the partition is not open");
                log.ok_or_else(|| StorageError::Io(error()))?
                    .append(message)
            })
        } else {
            let is_shared = self.shared_wal.is_some();
            if is_shared && !subject.is_empty() {
                // A message can only have a subject or the name of a stream, and it needs the name there (#1122).
                return Err(shared_mode_unsupported(
                    "a stored per-record subject (#594, publish-by-subject with subject storage)",
                ));
            }
            self.check_stream_cap(id)?;
            // This creates the stream, or opens it if it was closed. It closes another one if too many are open (#565).
            self.ensure_named_stream_open(id)?;
            let target = if is_shared {
                Target::Shared
            } else {
                Target::Named(id)
            };
            self.append_making_room(target, message, |engine| match &mut engine.shared_wal {
                Some(wal) => wal.append_to(id, message).map(Offset::new),
                None => engine.streams.append_to_with_subject(id, message, subject),
            })
        };
        appended.map_err(|error| self.append_failed(log, error))
    }

    /// Makes all messages durable that were appended since the last commit, and shows them to the consumers. Then it deletes
    /// what retention does not keep any more, now that the logs are longer. Returns how many nanoseconds the syncs took.
    ///
    /// If this does not work for a log, the log has stopped. [`Engine::final_outcome`] says that about its messages.
    pub(crate) fn commit_named(&mut self) -> u64 {
        let logs = std::mem::take(&mut self.uncommitted);
        if logs.is_empty() {
            return 0;
        }
        // If the streams share a log, one sync is for all of them.
        let is_shared = self.shared_wal.is_some();
        let to_sync = if is_shared { 1 } else { logs.len() };
        let mut tickets = Vec::with_capacity(to_sync);
        let mut files = Vec::with_capacity(to_sync);
        for log in logs.iter().take(to_sync) {
            let staged = self.log_to_sync(log).map(Log::prepare_async_sync);
            // There is nothing to sync if the log was closed or has finished its segment, and nothing to save if it has stopped.
            if let Some(Ok(Some((file, ticket)))) = staged {
                tickets.push((log, ticket));
                files.push(file);
            }
        }
        let started = self.log.now_monotonic();
        let (synced, rounds) = sync_files(&files, self.sync_nanos);
        let took = self.log.now_monotonic().saturating_sub(started);
        self.sync_nanos = took.checked_div(rounds).unwrap_or(self.sync_nanos);
        for ((log, ticket), synced) in tickets.into_iter().zip(synced) {
            let Some(log) = self.log_to_sync(log) else {
                continue;
            };
            match synced {
                Ok(()) => log.complete_async_sync(&ticket),
                Err(error) => {
                    log.freeze_after_external_failure("flushing records to disk failed", &error);
                }
            }
        }
        for log in &logs {
            self.wake_all(log);
        }
        if is_shared {
            self.shared_reap_for_retention();
        } else {
            for log in &logs {
                self.clean_log(log);
            }
        }
        took
    }

    /// The log that has the messages of the named stream `log`, for a sync. `None` if it is closed.
    fn log_to_sync(&mut self, log: &LogId) -> Option<&mut Log<F, C>> {
        if self.shared_wal.is_some() {
            return self.shared_wal.as_mut().map(SharedWal::log_to_sync);
        }
        self.log_mut(log)
    }

    /// What the producer of a message is told after the commit ([`Engine::commit_named`]).
    ///
    /// # Errors
    /// [`EngineError::StreamUnavailable`] if the message may not be on the disk, because its log could not be synced. This also
    /// goes for a message that has come again.
    pub(crate) fn final_outcome(
        &mut self,
        appended: &Appended,
    ) -> Result<AppendOutcome, EngineError> {
        let Appended { log, outcome } = appended;
        let is_final = match (outcome.offset(), self.source_of(log)) {
            (Some(offset), Some(source)) => source.end() > offset,
            // It was refused, or its log is closed. A log is synced before that.
            (None, _) | (_, None) => true,
        };
        if is_final {
            return Ok(*outcome);
        }
        self.check_not_stopped(&log.stream)?;
        Err(EngineError::Storage(StorageError::WriterFrozen))
    }
}

/// The place of a message in its stream, as the broker remembers it: the offset, and which partition or priority level it is in.
fn in_part(part: Option<u32>, offset: Offset) -> Offset {
    debug_assert!(offset.get() < 1 << OFFSET_BITS, "no log is that long");
    Offset::new((u64::from(part.unwrap_or(0)) << OFFSET_BITS) | offset.get())
}

/// Splits what [`in_part`] has made for a stream with partitions or priority levels.
fn split(place: Offset) -> (u32, Offset) {
    let part = place.get() >> OFFSET_BITS;
    let offset = place.get() & ((1 << OFFSET_BITS) - 1);
    // The upper bits always fit.
    (u32::try_from(part).unwrap_or(0), Offset::new(offset))
}
