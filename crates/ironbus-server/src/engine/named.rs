// SPDX-License-Identifier: MIT OR Apache-2.0
//! Publishing to named streams (#1193).
//!
//! A sync takes far longer than everything else that a message needs. So the broker first appends all messages that are
//! waiting, whichever streams they are for ([`Engine::append_to_named`]). Then it syncs each log with new ones once, several of
//! them at the same time. Only then do the producers get their answers ([`Engine::final_outcome`]), because a message that is
//! confirmed has to be on the disk. No consumer sees it before that, either.
//!
//! Such a commit has two halves ([`Engine::begin_named_commit`], [`Engine::complete_named_commit`]). The syncs are in between.
//! Another thread can do them, while the engine goes on.
//!
//! Each log stands for itself. If one cannot be synced, it takes no messages any more, and whoever has published to it hears
//! that. The others go on.

use super::logs::LogId;
use super::{
    numbered, shared_mode_unsupported, write_budget, AppendOutcome, DedupRequest, Destination,
    Engine, EngineError, Target, MAX_PARTITIONS,
};
use crate::flusher::{sync_files, Synced};
use ironbus_core::clock::Clock;
use ironbus_core::partition::PartitionIndex;
use ironbus_core::types::Offset;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, Log, SyncTicket};
use ironbus_storage::segment::StorageError;
use ironbus_storage::shared_file::SharedFile;
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::StreamId;
use std::collections::BTreeSet;
use std::sync::Arc;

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

/// A commit for named streams whose syncs are not over yet.
#[derive(Debug)]
pub(crate) struct NamedCommit {
    /// The logs that had new messages.
    logs: BTreeSet<LogId>,
    /// For the first ones of them, what has to be synced, if anything.
    tickets: Vec<Option<SyncTicket>>,
    /// When it began, on the monotonic clock.
    started: u64,
}

/// The files that a commit has to sync.
pub(crate) type FilesToSync<File> = Vec<Arc<SharedFile<File>>>;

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
        let after = dedup.and_then(|message| message.after);
        let is_known = match (&mark, recent) {
            (Some(mark), _) => self.recognise_in_stream(&id, mark, after)?,
            (None, Some(message)) => self.recognise_recent(stream, message),
            (None, None) => None,
        };
        // This comes before the limit of the tenant, because a repeated message takes no space.
        if let Some(outcome) = is_known {
            return Ok(self.find(id, outcome));
        }
        let is_first = mark.is_some() && !self.known_named_streams.contains(&id);
        let sent_len = write_budget::len(message);
        let mut stored = Vec::new();
        let compressed = self.compressed(message, &mut stored);
        let message = compressed.as_ref().unwrap_or(message);
        let stored_len = write_budget::len(message);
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
        self.count_stored(stored_len);
        self.accepted(stream, sent_len);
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
            let part = PartitionIndex::new(part);
            self.append_making_room(Target::Partition(id, part), message, |engine| {
                let log = engine.partition_log_mut(id, part);
                let error = || std::io::Error::other("the partition is not open");
                log.ok_or_else(|| StorageError::Io(error()))?
                    .append_with_subject(message, subject)
            })
        } else {
            let is_shared = self.shared_wal.is_some();
            if is_shared && !subject.is_empty() {
                // A message can only have a subject or the name of a stream, and it needs the name there (#1122).
                return Err(shared_mode_unsupported(
                    "a subject for a message of a named stream (#594)",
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

    /// Makes all messages durable that were appended since the last commit began, and shows them to the consumers.
    pub(crate) fn commit_named(&mut self) {
        let (commit, files) = self.begin_named_commit();
        let synced = self.sync_here(&files);
        self.complete_named_commit(commit, synced);
    }

    /// Does the syncs for a commit on this thread.
    pub(crate) fn sync_here(&self, files: &FilesToSync<F::File>) -> Synced {
        let started = self.log.now_monotonic();
        let mut synced = sync_files(files, self.sync_nanos);
        synced.nanos = self.log.now_monotonic().saturating_sub(started);
        synced
    }

    /// Begins to make all messages durable that were appended since the last commit began. The caller syncs these files, and then
    /// calls [`Engine::complete_named_commit`]. Messages that are appended in the meantime belong to the next commit.
    pub(crate) fn begin_named_commit(&mut self) -> (NamedCommit, FilesToSync<F::File>) {
        let started = self.log.now_monotonic();
        let logs = std::mem::take(&mut self.uncommitted);
        // If the streams share a log, one sync is for all of them.
        let is_shared = self.shared_wal.is_some();
        let to_sync = if is_shared { 1 } else { logs.len() };
        let mut tickets = Vec::with_capacity(to_sync);
        let mut files = Vec::with_capacity(to_sync);
        for log in logs.iter().take(to_sync) {
            let staged = self.log_to_sync(log).map(Log::prepare_async_sync);
            // There is nothing to sync if the log was closed or has finished its segment, and nothing to save if it has stopped.
            let staged = staged.and_then(Result::ok).flatten();
            let (file, ticket) = staged.unzip();
            files.extend(file);
            tickets.push(ticket);
        }
        let commit = NamedCommit {
            logs,
            tickets,
            started,
        };
        (commit, files)
    }

    /// Ends a commit after its syncs: shows the messages to the consumers. Then it deletes what retention does not keep any
    /// more, now that the logs are longer.
    ///
    /// If a sync has failed, its log has stopped. [`Engine::final_outcome`] says that about its messages.
    pub(crate) fn complete_named_commit(&mut self, commit: NamedCommit, synced: Synced) {
        let NamedCommit {
            logs,
            tickets,
            started,
        } = commit;
        if let Some(took) = synced.nanos.checked_div(synced.rounds) {
            self.sync_nanos = took;
            let worked = synced.results.iter().filter(|result| result.is_ok());
            let worked = worked.count() as u64;
            self.registry.observe_fsyncs(took, worked);
            if worked > 0 {
                let all_took = self.log.now_monotonic().saturating_sub(started);
                self.registry.observe_produce_ack_nanos(all_took);
            }
        }
        let mut results = synced.results.into_iter();
        for (log, ticket) in logs.iter().zip(tickets) {
            let Some(ticket) = ticket else {
                continue;
            };
            let result = results.next();
            // If it was closed meanwhile, that has synced it. If it is open again, the log knows that this one is over.
            let Some(log) = self.log_to_sync(log) else {
                continue;
            };
            // A file is only synced if somebody says so.
            let nobody = || Err(std::io::Error::other("nobody has synced the file"));
            match result.unwrap_or_else(nobody) {
                Ok(()) => log.complete_async_sync(&ticket),
                Err(error) => {
                    log.freeze_after_external_failure("flushing records to disk failed", &error);
                }
            }
        }
        for log in &logs {
            self.wake_all(log);
        }
        if self.shared_wal.is_none() {
            for log in &logs {
                self.clean_log(log);
            }
        } else if !logs.is_empty() {
            self.shared_reap_for_retention();
        }
    }

    /// How many nanoseconds one sync for a commit took the last time.
    pub(crate) fn named_sync_nanos(&self) -> u64 {
        self.sync_nanos
    }

    #[cfg(test)]
    pub(crate) fn set_named_sync_nanos(&mut self, nanos: u64) {
        self.sync_nanos = nanos;
    }

    /// The log that has the messages of the named stream `log`, for a sync. `None` if it is closed.
    fn log_to_sync(&mut self, log: &LogId) -> Option<&mut Log<F, C>> {
        if self.shared_wal.is_some() {
            return self.shared_wal.as_mut().map(SharedWal::log_to_sync);
        }
        self.log_mut(log)
    }

    /// What the producer of a message is told after the commit.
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
