// SPDX-License-Identifier: MIT OR Apache-2.0
//! A `SharedWal`: ONE shared commit log holding MANY named streams' records, interleaved and tagged,
//! demultiplexed per-stream on read and recovery (#597, V2-M2-I13 — the shared-WAL fallback for high
//! stream counts).
//!
//! ## Why (first principles)
//!
//! A [`crate::streamset::StreamSet`] gives every named stream its OWN [`Log`] — its own segment set
//! and open file descriptor(s). That is the resilience-isolation default (I2): a torn segment in one
//! stream cannot touch a sibling. But each per-stream log costs at least one open active segment
//! (an fd + its write buffer), so beyond roughly a core's worth of streams the fd/buffer overhead
//! dominates even with the #565 hot-set LRU bounding the OPEN set (a stream is still a directory + a
//! segment file, and churning the LRU re-pays open/recover per touch). The shared-WAL fallback is the
//! explicit density-over-isolation tradeoff: MANY streams write to ONE commit log (RocketMQ's
//! CommitLog model), tagged by stream, with a DERIVED per-stream index that keeps the single
//! interleaved log per-stream-addressable. `N` streams then cost ONE segment set and ONE fd, not `N`.
//!
//! ## The demux key (the stored stream tag)
//!
//! Every record appended for stream `S` is framed with `S`'s validated name as its stored STREAM TAG
//! ([`ironbus_core::codec::encode_with_stream_tag`], gated by the additive
//! [`RecordFlags::HAS_STREAM_TAG`] bit, CRC-covered independently of the body). The tag is the demux
//! key: it is what lets a shared, interleaved log be split back into per-stream record sequences on
//! read and recovery. Because the tag rides its own CRC'd frame field, a corrupted tag is a
//! fail-closed reject (`DecodeError::BadStreamTagCrc`), never a silent cross-stream mis-delivery.
//!
//! ## The derived per-stream index (rebuilt from the log)
//!
//! [`SharedWal`] keeps a DERIVED index `stream -> [shared-log offsets]`: for each stream, the ordered
//! list of shared-log offsets whose record carries that stream's tag, in stream order. It is
//! append-maintained on write and REBUILT FROM THE LOG on [`SharedWal::open`] by scanning the shared
//! commit log once and demultiplexing each record's tag (RocketMQ's ConsumeQueue, rebuilt from the
//! CommitLog). The index is a pure function of the log's durable bytes, so recovery reconstructs it
//! exactly; it is not a second durable format to keep consistent.
//!
//! ## Reads demultiplex by the index, and VERIFY the tag (invariant 1)
//!
//! A consumer of stream `S` reads by a STREAM-RELATIVE position over `S`'s index (0, 1, 2, …); each
//! position maps to a shared-log offset the reader fetches and decodes. The decode re-reads the
//! stored tag and asserts it equals `S` before the record is returned — belt-and-suspenders on top of
//! the authoritative index — so a record written for stream `A` can NEVER be delivered to a consumer
//! of stream `B` even if the index were somehow wrong. A read never returns a not-yet-durable record
//! (it stops at the shared log's flushed head).
//!
//! ## Recovery (invariant 2)
//!
//! [`SharedWal::open`] opens the shared log with a longest-valid-prefix recovery (see
//! [`LogConfig::cut_at_damage`]: a torn or corrupt tail is truncated, its loss bounded and reported),
//! then rebuilds the per-stream index from the surviving durable bytes. Each stream's committed record sequence is
//! therefore reconstructed with no lost/duplicated/reordered records per stream: shared-log offsets
//! are stable and the demux scan is deterministic, so a per-stream cursor (a stream-relative position,
//! #681) resumes exactly where it left off across a restart.
//!
//! ## The reduced contract vs. the per-stream default (the honest tradeoff)
//!
//! This mode DELIBERATELY trades away per-stream resilience isolation for density:
//! - **Resilience isolation is SHARED, not per-stream.** A torn tail on the ONE commit log truncates
//!   whichever streams had records in the torn region (bounded/reported over the shared bytes),
//!   whereas per-stream logs contain a torn segment's blast radius to one stream. This is the I2
//!   tradeoff the issue names explicitly.
//! - **Retention (#566) is a GLOBAL commit-log reap, not per-stream** ([`SharedWal::housekeep`]). The
//!   interleaved records cannot be reaped for one stream independently; RocketMQ reaps the whole
//!   CommitLog by time/size and trims the derived indexes. The reap is FLOORED by the caller at the
//!   minimum committed offset across EVERY stream's consumer groups (mapped to a shared-log offset),
//!   so one slow stream pins the whole shared log: the documented reduced contract. Only
//!   [`SharedWal::drop_oldest`] ignores that, to make room for a new message.
//! - **Subjects (#594) are not stored in shared mode** (the stored subject and the stream tag share
//!   the fixed post-header frame slot and are mutually exclusive). Per-subject filtering within a
//!   shared-WAL stream is therefore fail-closed rejected by the engine (a typed error, never a
//!   silently empty filtered read).
//! - **The DLQ (#1110) still composes per stream**: the dead-letter sink is a SEPARATE per-stream log
//!   keyed by [`StreamId`], orthogonal to whether the SOURCE is a per-stream log or the shared WAL, so
//!   a poisoned record's forensic copy still lands in its stream's DLQ unchanged.
//!
//! ## Per-stream POSITIONS survive the global reap (the demux-floor checkpoint)
//!
//! A consumer's durable cursor (#681) is a STREAM-RELATIVE position, so positions must be STABLE
//! across restarts even after a reap deleted the tagged records that defined them. The shared WAL
//! makes them stable with a small crash-safe checkpoint (`shared-wal/reap-0.ckpt` and `reap-1.ckpt`, two files that take turns):
//! before ANY segment is unlinked, the reap durably records the new LOGICAL EARLIEST shared offset
//! `E` plus, per stream, the count of its records below `E` (that stream's position BASE). The
//! write-then-unlink order is the safety argument: a crash anywhere leaves the physical log AT OR
//! BEHIND the checkpointed `E`, and every record below `E` was already committed by every group (the
//! reap floor) or given up on purpose ([`SharedWal::drop_oldest`]), so recovery scans the log from `E`,
//! numbers each stream's survivors from its checkpointed base, and every position is exactly what it
//! was: no loss, no duplication, no renumbering. A physical earliest AHEAD of the checkpoint is
//! impossible under this discipline and is refused fail-closed (foreign interference, never a silent
//! mis-numbering). The files get their space before it is needed, so that messages can be deleted on a full disk, too.
//!
//! Older versions had one file, `reap.ckpt`, with room for a few thousand streams at most. With more of them, nothing was deleted.
//! What it says is taken over, and with the next reap it goes away.
//!
//! ## Scope boundary
//!
//! This module is the shared-WAL STORAGE substrate: tagged interleaved append, per-stream demux
//! read over stable stream-relative positions, index-rebuilding recovery, and the checkpointed
//! global reap. The ENGINE wiring (produce/poll/ack routing, per-stream durable cursors and DLQ
//! sinks under `streams/<hex(name)>/`, the reap floor across every stream's groups) lives in
//! `ironbus-server`'s engine (#597 wiring phase). The default per-stream mode is byte-for-byte
//! untouched.

use crate::checkpoint::{
    record_checkpoint_damage, CheckpointArtifact, RecoveredCheckpoint, SharedWalReapCheckpoint,
};
use crate::compaction::CompactionConfig;
use crate::damage::DamagedRange;
use crate::fs::Filesystem;
use crate::layout::SHARED_WAL_SUBDIR;
use crate::log::{
    Append, AtRestCrypto, DamagedSegments, Housekeeping, HousekeepingStep, Log, LogConfig,
    ReapOutcome, RetentionBounds,
};
use crate::loss::LossReport;
use crate::offline::OfflineReader;
use crate::saves::{Found, Saves};
use crate::segment::{OwnedRecord, StorageError, RECOVERY_WINDOW_BYTES};
use crate::stream_logs::LogRange;
use crate::streamset::{StreamError, StreamId};
use ironbus_core::clock::Clock;
use ironbus_core::types::{Offset, RecordFlags};
use std::collections::BTreeMap;

/// How a broker stores its NAMED streams — the storage-mode selector (#597), a tunable an operator
/// sets on `EngineConfig`. The SAFE default is [`StorageMode::PerStreamLogs`] (today's behavior,
/// byte-for-byte), so the shared-WAL fallback is strictly OPT-IN and an existing deployment is
/// unchanged. The choice is a tradeoff, not a one-way door: per-stream logs give per-stream resilience
/// isolation; the shared WAL gives density at high stream counts (see [`SharedWal`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum StorageMode {
    /// Each NAMED stream is its OWN [`Log`] under `streams/<hex(name)>/` (a
    /// [`crate::streamset::StreamSet`]) — the DEFAULT. Per-stream resilience isolation (a torn segment
    /// in one stream cannot touch a sibling), at the cost of one open segment/fd per resident stream
    /// (bounded by the #565 hot-set LRU). This is today's behavior, unchanged.
    #[default]
    PerStreamLogs,
    /// MANY named streams share ONE [`SharedWal`] commit log (records interleaved and tagged, #597) —
    /// the high-stream-count density fallback. `N` streams cost one segment set / fd instead of `N`,
    /// trading away per-stream resilience isolation (a torn tail is shared) and independent per-stream
    /// retention (a global commit-log reap) for that density. Opt-in.
    SharedWal,
}

/// The result of [`SharedWal::open`]: the opened shared WAL paired with its recovery summary. Named so
/// the two-element tuple does not trip `type_complexity` and reads as one value at the call site.
pub type OpenedSharedWal<F, C> = (SharedWal<F, C>, SharedWalRecovery);

/// The recovery summary of a [`SharedWal::open`]: how the ONE shared commit log recovered (its bounded
/// reported loss) plus the per-stream record counts the demux scan reconstructed. Unlike the
/// per-stream [`crate::streamset::StreamRecovery`], the loss here is SHARED (one commit log, one
/// longest-valid-prefix recovery) — the density-over-isolation tradeoff made explicit.
#[derive(Clone, Debug)]
pub struct SharedWalRecovery {
    /// The bytes recovery truncated from the shared log's torn/unsynced active-segment tail (the
    /// silent loss, made explicit). Zero for a clean recovery.
    pub recovered_truncated_bytes: u64,
    /// The structured, versioned loss report from the shared log's recovery: every byte span recovery
    /// skipped (torn tail or corrupt body), bounded and reported. Empty for a clean recovery. This is
    /// the SHARED report (one commit log), not per stream.
    pub loss_report: LossReport,
    /// The number of durable records the demux scan reconstructed per stream, keyed by [`StreamId`] in
    /// deterministic order. A stream declared but never written durably is absent (it left no bytes).
    pub stream_record_counts: BTreeMap<StreamId, usize>,
    /// The count of durable records whose stored tag was ABSENT or not a valid stream name (deep
    /// corruption that nonetheless passed the frame CRCs, or a foreign writer). Such a record is
    /// delivered to NO stream — isolation-friendly, never mis-delivered — and reported here.
    pub undecodable_tag_records: u64,
}

/// ONE shared commit log holding MANY named streams' records, interleaved and TAGGED by stream, with a
/// DERIVED per-stream index that demultiplexes the single log back into per-stream record sequences on
/// read and recovery (#597). See the module docs for the design, the demux-key/CRC guarantees, and the
/// reduced-contract tradeoff vs the per-stream [`crate::streamset::StreamSet`] default.
///
/// `F` is the backing filesystem and `C` the clock seam, exactly as for a single [`Log`]. The shared
/// commit log lives under the reserved [`SHARED_WAL_SUBDIR`] of the data directory.
pub struct SharedWal<F: Filesystem, C: Clock> {
    /// The single shared commit log holding every stream's records, interleaved and tagged. ONE
    /// segment set + fd(s) for ALL streams — the density win.
    log: Log<F, C>,
    /// The DERIVED per-stream index: for each stream, its position BASE (the count of its records
    /// the checkpointed global reap has retired, see the module docs) plus the ordered shared-log
    /// offsets of its SURVIVING records (ascending, since shared-log offsets are monotonic and a
    /// stream's records are appended in order). Stream-relative position `base + i` maps to
    /// `offsets[i]`. Rebuilt from the log + the reap checkpoint on [`SharedWal::open`],
    /// append-maintained on write, trimmed by [`SharedWal::housekeep`]. A `BTreeMap` keeps iteration
    /// deterministic and the per-stream lookup O(log streams).
    index: BTreeMap<StreamId, StreamSlot>,
    /// The `shared-wal/` subdirectory handle, held so the reap checkpoint file can be created and
    /// reopened beside the shared log's segments.
    shared_fs: F,
    /// The LOGICAL earliest shared-log offset: every record below it has been retired from the
    /// per-stream indexes by a checkpointed reap (its bytes may briefly outlive it on disk in the
    /// crash window between the checkpoint fsync and the segment unlink — such survivors are
    /// invisible, all below the reap floor, and reclaimed by the next physical reap). Always at or
    /// ahead of the PHYSICAL [`Log::earliest_offset`]; recovery fails closed on the reverse.
    logical_earliest: u64,
    /// The demux-floor checkpoint.
    reap_files: ReapFiles,
}

/// One stream's slot in the derived index: its position BASE (records retired by the checkpointed
/// global reap) plus the shared-log offsets of its surviving records, in stream order.
#[derive(Default)]
struct StreamSlot {
    /// The count of this stream's records the global reap has retired: its first SURVIVING record
    /// is stream-relative position `base`. `0` until a reap retires one of its records.
    base: u64,
    /// The shared-log offsets of the surviving records, ascending; `offsets[i]` is stream-relative
    /// position `base + i`.
    offsets: Vec<Offset>,
    /// How many bytes the surviving records have in each segment of the log that has some, with the first offset of that
    /// segment, ascending.
    bytes: Vec<(Offset, u64)>,
}

impl StreamSlot {
    /// The next append's stream-relative position: `base + len` (total positions ever assigned).
    fn next_position(&self) -> u64 {
        self.base + self.offsets.len() as u64
    }

    /// The number of surviving offsets strictly below the shared-log offset `bound` — the
    /// partition point the reap trim and the durable-head gate share.
    fn surviving_below(&self, bound: u64) -> usize {
        self.offsets.partition_point(|o| o.get() < bound)
    }

    /// Adds the record at `offset`, which takes up `bytes` in the segment that begins at `segment`.
    fn push(&mut self, offset: Offset, segment: Offset, bytes: u64) {
        self.offsets.push(offset);
        match self.bytes.last_mut() {
            Some((last, sum)) if *last == segment => *sum += bytes,
            _ => self.bytes.push((segment, bytes)),
        }
    }

    /// Gives up the records below `bound`, which is where a segment begins.
    fn retire_below(&mut self, bound: u64) {
        let retired = self.surviving_below(bound);
        self.offsets.drain(..retired);
        self.base += retired as u64;
        let segments = self
            .bytes
            .partition_point(|(segment, _)| segment.get() < bound);
        self.bytes.drain(..segments);
    }
}

impl<F: Filesystem, C: Clock> std::fmt::Debug for SharedWal<F, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedWal")
            .field("stream_count", &self.index.len())
            .field("segment_count", &self.log.segment_count())
            .field("next_offset", &self.log.next_offset())
            .finish_non_exhaustive()
    }
}

/// The files of the shared WAL's crash-safe REAP (demux-floor) checkpoint, under
/// [`SHARED_WAL_SUBDIR`] beside the shared log's segments. See the module docs: written and fsynced
/// BEFORE any segment is unlinked, so per-stream positions survive a crash anywhere in a reap.
const REAP_FILES: [&str; 2] = ["reap-0.ckpt", "reap-1.ckpt"];

/// The file of older versions.
const OLD_REAP_FILE: &str = "reap.ckpt";

/// The reap-checkpoint snapshot format version (the payload's first byte).
const REAP_SNAPSHOT_VERSION: u8 = 1;

impl<F: Filesystem, C: Clock> SharedWal<F, C> {
    /// Opens (recovering, or creating fresh) the shared WAL rooted at `fs`: opens the ONE shared commit
    /// log under [`SHARED_WAL_SUBDIR`] with the standard longest-valid-prefix recovery, recovers the
    /// reap (demux-floor) checkpoint if one exists, then REBUILDS the per-stream index by scanning the
    /// log from the checkpointed logical earliest and demultiplexing each record's stored tag, numbering
    /// each stream's survivors from its checkpointed position base.
    ///
    /// The returned [`SharedWalRecovery`] carries the shared log's bounded/reported loss and the
    /// per-stream record counts the scan reconstructed. A torn tail is truncated fail-closed (its loss
    /// reported); every surviving durable record is placed under its stream's index by its tag, so each
    /// stream's committed sequence — and every stream-relative POSITION — is reconstructed exactly
    /// (invariant 2), reap or no reap.
    ///
    /// # Errors
    /// Propagates a [`StorageError`] from creating the `shared-wal/` subdir, opening/recovering the
    /// shared log, or reading it during the demux scan. Fails CLOSED ([`StorageError::SharedLogCorrupt`]) when the reap
    /// checkpoint is present but undecodable, or when the physical log starts AHEAD of the
    /// checkpointed logical earliest — either would silently mis-number per-stream positions, which
    /// this mode must never do.
    pub fn open(
        fs: &F,
        clock: C,
        config: LogConfig,
    ) -> Result<OpenedSharedWal<F, C>, StorageError> {
        Self::open_with_at_rest(fs, clock, config, AtRestCrypto::default())
    }

    /// Opens the shared WAL with the encryption `at_rest` (#780). Without a key, this is [`SharedWal::open`].
    ///
    /// # Errors
    /// As [`SharedWal::open`] and [`Log::open_with_at_rest`].
    pub fn open_with_at_rest(
        fs: &F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
    ) -> Result<OpenedSharedWal<F, C>, StorageError> {
        let log_fs = fs.subdir(SHARED_WAL_SUBDIR)?;
        let shared_fs = fs.subdir(SHARED_WAL_SUBDIR)?;
        // A single damaged record cannot be given up here. Nothing tells which stream it was in, and the later
        // ones of that stream would all get the wrong position.
        let config = LogConfig {
            damaged_segments: DamagedSegments::Refuse,
            cut_at_damage: true,
            ..config
        };
        let log = Log::open_with_at_rest(log_fs, clock, config, at_rest)?;
        let (reap_files, reaped) = ReapFiles::open(&shared_fs)?;
        reaped.check(log.earliest_offset())?;
        let Reaped {
            logical_earliest,
            bases,
        } = reaped;
        let mut wal = SharedWal {
            log,
            index: BTreeMap::new(),
            shared_fs,
            logical_earliest,
            reap_files,
        };
        let undecodable = wal.rebuild_index(&bases)?;
        let names = wal.index.keys().map(StreamId::name);
        wal.reap_files.make_room(&wal.shared_fs, names);
        let recovery = SharedWalRecovery {
            recovered_truncated_bytes: wal.log.recovered_truncated_bytes(),
            loss_report: wal.log.loss_report().clone(),
            stream_record_counts: wal
                .index
                .iter()
                .map(|(id, slot)| (id.clone(), slot.offsets.len()))
                .collect(),
            undecodable_tag_records: undecodable,
        };
        Ok((wal, recovery))
    }

    /// Scans the shared commit log from the LOGICAL earliest offset to its durable head,
    /// demultiplexing each record's stored tag into the per-stream index and numbering each stream's
    /// survivors from its checkpointed base in `bases`. Returns the count of records whose tag was
    /// absent or not a valid stream name (undecodable — placed under no stream). The scan reads at
    /// most [`RECOVERY_WINDOW_BYTES`] at a time, or one record if that is longer, and not the whole
    /// log at once. Only the DURABLE prefix (below the flushed head) is scanned, which is exactly
    /// the longest valid prefix the shared log's own recovery already established.
    ///
    /// A stream present in `bases` but with NO surviving record still gets a slot (its base alone):
    /// its position space must continue where it left off, so a fully-reaped stream's next append is
    /// `base`, never a renumbered `0`.
    fn rebuild_index(&mut self, bases: &BTreeMap<StreamId, u64>) -> Result<u64, StorageError> {
        self.index.clear();
        for (id, &base) in bases {
            self.index.insert(
                id.clone(),
                StreamSlot {
                    base,
                    ..StreamSlot::default()
                },
            );
        }
        let mut undecodable = 0u64;
        let flushed = self.log.flushed_offset().get();
        let mut cursor = self.logical_earliest;
        while cursor < flushed {
            // The records are verified again. The log's recovery kept only intact ones, so a damaged one was damaged since.
            // The read that starts at it fails: whose record it was is unknown, so the index cannot be rebuilt exactly.
            let window = Some(RECOVERY_WINDOW_BYTES);
            let from = Offset::new(cursor);
            let records = self.log.read_range(from, usize::MAX, window)?;
            let Some(last) = records.last() else {
                // The durable range `[logical_earliest, flushed)` of the shared commit log is
                // contiguous BY CONSTRUCTION: the only prefix remover is the checkpointed reap
                // (whole leading segments) and compaction is never wired onto the shared log. A
                // hole here would mean the index under-counts a stream's records, which moves the
                // positions of the others. So it is a fail-closed error, never a skipped span (#1123
                // item 3).
                return Err(StorageError::SharedLogCorrupt(format!(
                    "the shared commit log has no readable run at offset {cursor} inside its \
                     durable range (flushed {flushed}); the per-stream index cannot be rebuilt \
                     exactly, refusing to open (fail-closed)"
                )));
            };
            cursor = last.offset.get() + 1;
            for record in &records {
                if let Some(id) = tag_to_stream_id(&record.name) {
                    let segment = self.log.segment_start(record.offset);
                    let bytes = self.log.stored_len(record.body_len(), &record.name);
                    let slot = self.index.entry(id).or_default();
                    slot.push(record.offset, segment, bytes as u64);
                } else {
                    undecodable += 1;
                }
            }
        }
        Ok(undecodable)
    }

    /// Declares NAMED stream `id` so it can be appended to and read: registers an index entry. Unlike a
    /// per-stream [`Log`], this creates NO new files or fds — a stream in shared mode is just a tag and
    /// an index slot, which is the whole density point. Re-declaring an existing stream is idempotent.
    /// Returns whether the stream was NEWLY declared (`true`) versus already present (`false`).
    ///
    /// # Errors
    /// Returns [`StreamError::InvalidName`] for the DEFAULT stream (`""`): the default stream is the
    /// engine's root log and is never routed into the shared WAL (it has no non-empty tag to demux by),
    /// so declaring it here is rejected at the boundary.
    pub fn declare(&mut self, id: &StreamId) -> Result<bool, StreamError> {
        if id.is_default() {
            return Err(StreamError::InvalidName {
                name: id.name().to_string(),
            });
        }
        if self.index.contains_key(id) {
            Ok(false)
        } else {
            self.index.insert(id.clone(), StreamSlot::default());
            self.reap_files.make_room(&self.shared_fs, [id.name()]);
            Ok(true)
        }
    }

    /// Routes one append to stream `id` in the SHARED commit log: frames the record with `id`'s name as
    /// its stored stream tag (the demux key), appends it, and records the assigned shared-log offset in
    /// `id`'s index. Returns the STREAM-RELATIVE position the record took in `id`'s sequence (0 for the
    /// first record of the stream), which is the offset a consumer resumes from. The record is durable
    /// only after a subsequent [`SharedWal::sync`].
    ///
    /// # Errors
    /// Returns [`StorageError::Io`] wrapping `NotFound` if `id` is not declared (declare it first, so a
    /// typo'd id fails closed rather than silently minting a stream), or `InvalidInput` for the default
    /// stream; else propagates the shared log's [`Log::append_with_stream_tag`] error unchanged.
    pub fn append_to(&mut self, id: &StreamId, record: &Append<'_>) -> Result<u64, StorageError> {
        if id.is_default() {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "the default stream is not routable into the shared WAL (it is the root log)",
            )));
        }
        if !self.index.contains_key(id) {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("stream {:?} is not declared in the shared WAL", id.name()),
            )));
        }
        let bytes_before = self.log.durable_record_bytes();
        let offset = self
            .log
            .append_with_stream_tag(record, id.name().as_bytes())?;
        let bytes = self.log.durable_record_bytes().saturating_sub(bytes_before);
        let segment = self.log.segment_start(offset);
        // `id` was confirmed present above and `declare`/`housekeep` (the only index mutators) do not run
        // during this call, so the entry is still present; map the impossible `None` to a typed error
        // rather than an unwrap, so this method carries no panic path.
        let entry = self.index.get_mut(id).ok_or_else(|| {
            StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("stream {:?} vanished from the shared-WAL index", id.name()),
            ))
        })?;
        let stream_pos = entry.next_position();
        entry.push(offset, segment, bytes);
        Ok(stream_pos)
    }

    /// Reads up to `max` of stream `id`'s records starting at STREAM-RELATIVE position `from_stream_pos`
    /// (0 = the stream's first-ever record), demultiplexed from the shared commit log via `id`'s index.
    /// Each returned record is fully CRC-validated AND its stored tag is verified to equal `id` before
    /// it is returned (invariant 1: a sibling stream's record can never be delivered here), and its
    /// `offset` field carries its STREAM-RELATIVE position (the consumer-visible per-stream offset
    /// space). A record that is not yet durable (at or past the shared log's flushed head) is not
    /// returned; because a stream's index offsets are ascending, the read stops at the first
    /// non-durable one. A `from_stream_pos` below the stream's reaped earliest position starts at the
    /// earliest surviving record instead (the caller-visible truncation signal is the ENGINE's
    /// below-earliest check against [`SharedWal::stream_earliest`]).
    ///
    /// # Errors
    /// The same as [`SharedWal::read_at`]. A damaged record ends the read, and is an error only if it is
    /// the first one.
    pub fn read_stream(
        &self,
        id: &StreamId,
        from_stream_pos: u64,
        max: usize,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        if !self.index.contains_key(id) {
            return Err(not_declared(id));
        }
        let mut out = Vec::new();
        let mut pos = from_stream_pos.max(self.stream_earliest(id));
        while out.len() < max {
            match self.read_at(id, pos) {
                Ok(Some(record)) => out.push(record),
                Ok(None) => break,
                // The next read starts at the damaged record and reports it.
                Err(StorageError::Damaged(_)) if !out.is_empty() => break,
                Err(e) => return Err(e),
            }
            pos += 1;
        }
        Ok(out)
    }

    /// Reads the ONE record of stream `id` at STREAM-RELATIVE position `pos`, or `Ok(None)` when
    /// `pos` is at or past the stream's DURABLE head (appended-but-unsynced records are invisible,
    /// the per-stream durable-head gate). The record's stored tag is verified to equal `id`
    /// (invariant 1) and its `offset` field is remapped to `pos` — the stream-relative position IS
    /// the consumer-visible offset space in shared mode, dense per stream exactly like a per-stream
    /// log's offsets. This is the engine's per-record consume read seam (#597 wiring).
    ///
    /// # Errors
    /// [`StorageError::Io`]/`NotFound` if `id` is not declared; `InvalidData` if `pos` is below the
    /// stream's reaped earliest position (the caller checks [`SharedWal::stream_earliest`] first, so
    /// reaching this is an internal-ordering bug surfaced fail-closed, never a silent wrong record);
    /// [`StorageError::Damaged`] if the record is damaged, with the range of the STREAM's positions that
    /// are lost with it (its bytes include records of other streams that lie in between);
    /// else a storage error from the positioned read or the tag re-verify.
    pub fn read_at(&self, id: &StreamId, pos: u64) -> Result<Option<OwnedRecord>, StorageError> {
        let slot = self.index.get(id).ok_or_else(|| not_declared(id))?;
        if pos < slot.base {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "shared-WAL read of stream {:?} at position {pos} below its reaped earliest \
                     {} (fail-closed; the caller must surface truncation instead)",
                    id.name(),
                    slot.base,
                ),
            )));
        }
        let Ok(idx) = usize::try_from(pos - slot.base) else {
            return Ok(None);
        };
        let Some(&offset) = slot.offsets.get(idx) else {
            return Ok(None);
        };
        // The per-stream durable-head gate: never return a not-yet-durable record.
        if offset.get() >= self.log.flushed_offset().get() {
            return Ok(None);
        }
        let mut record = self
            .read_one_demuxed(id, offset)
            .map_err(|error| match error {
                StorageError::Damaged(range) => {
                    let to = slot.base + slot.surviving_below(range.to) as u64;
                    StorageError::Damaged(DamagedRange {
                        from: pos,
                        to,
                        records: to - pos,
                        ..range
                    })
                }
                error => error,
            })?;
        // The consumer-visible offset space is the STREAM-RELATIVE position: dense per stream, the
        // exact shape a per-stream log's offsets have, so the engine's cursor/lease machinery (#681)
        // composes unchanged.
        record.offset = Offset::new(pos);
        Ok(Some(record))
    }

    /// Reads and demultiplexes the single record at shared-log `offset`, verifying its stored tag
    /// equals `id`'s name before materializing it. The verification is the belt-and-suspenders guard
    /// for invariant 1: even if the index were wrong, a record tagged for another stream is refused
    /// here rather than mis-delivered.
    fn read_one_demuxed(&self, id: &StreamId, offset: Offset) -> Result<OwnedRecord, StorageError> {
        let Some(mut record) = self.log.read_range(offset, 1, None)?.pop() else {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("shared-WAL index offset {offset} is not readable in the commit log"),
            )));
        };
        if record.name != id.name().as_bytes() {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "shared-WAL demux violation: offset {offset} indexed under stream {:?} but its \
                     stored tag is {:?}",
                    id.name(),
                    String::from_utf8_lossy(&record.name),
                ),
            )));
        }
        // A shared-WAL record carries a tag, never a subject. The tag stays in `name`, so byte-capped
        // read paths account the frame size exactly (#1123 item 2), while the `HAS_STREAM_TAG` bit is
        // CLEARED: the tag is storage-internal demux state, and a downstream re-encode of this record
        // (the per-stream DLQ sink's forensic copy) must not claim a tag field it does not carry.
        record.flags = record.flags.without(RecordFlags::HAS_STREAM_TAG);
        Ok(record)
    }

    /// This stream's DURABLE head in its stream-relative POSITION space: the position one past its
    /// last durable record (`base + surviving-durable count`), i.e. the per-stream twin of
    /// [`Log::flushed_offset`]. `0` for an undeclared stream (the caller gates existence separately).
    #[must_use]
    pub fn stream_durable_len(&self, id: &StreamId) -> u64 {
        let Some(slot) = self.index.get(id) else {
            return 0;
        };
        let flushed = self.log.flushed_offset().get();
        slot.base + slot.surviving_below(flushed) as u64
    }

    /// This stream's EARLIEST retained stream-relative position (its reap base): positions below it
    /// were retired by the checkpointed global reap, the per-stream twin of [`Log::earliest_offset`].
    /// `0` for an undeclared or never-reaped stream.
    #[must_use]
    pub fn stream_earliest(&self, id: &StreamId) -> u64 {
        self.index.get(id).map_or(0, |slot| slot.base)
    }

    /// The SHARED-log offset of stream `id`'s first surviving record at or after stream-relative
    /// position `pos`, or `None` when the stream has no surviving record there (fully consumed past
    /// `pos`, or undeclared/empty). This is the position -> shared-offset mapping the engine's
    /// global-reap FLOOR uses: a group committed to position `p` still needs every record from `p`
    /// on, i.e. every shared offset at or above this mapping — so the min of it across all streams'
    /// groups is exactly the offset no reap may cross (invariant: never reap un-consumed records).
    #[must_use]
    pub fn first_offset_at_or_after(&self, id: &StreamId, pos: u64) -> Option<Offset> {
        let slot = self.index.get(id)?;
        let idx = usize::try_from(pos.saturating_sub(slot.base)).unwrap_or(usize::MAX);
        slot.offsets.get(idx).copied()
    }

    /// The GLOBAL retention reap of the ONE shared commit log (#597 wiring, the documented reduced
    /// per-stream-retention contract): reaps whole leading sealed segments under `bounds`, floored at
    /// `protect_below` — the SHARED-log offset below which every stream's every group has committed
    /// (the engine computes it as the min of [`SharedWal::first_offset_at_or_after`] over all
    /// streams' min committed positions), so no stream's un-consumed record is ever reclaimed.
    ///
    /// The POSITION-EXACTNESS discipline (see the module docs): when advancing is possible (a sealed
    /// prefix ends at or below the floor and a retention bound is tripped), the reap first writes and
    /// FSYNCS the demux-floor checkpoint — the new logical earliest plus every affected stream's
    /// position base — and only then trims the in-memory indexes and unlinks segments. A crash
    /// anywhere leaves the physical log at-or-behind the checkpoint, and recovery renumbers nothing.
    ///
    /// This is part of the housekeeping after a commit, so it treats failures like [`Log::housekeep`]. If the
    /// checkpoint cannot be written, nothing is trimmed or unlinked.
    pub fn housekeep(&mut self, bounds: RetentionBounds, protect_below: Offset) -> Housekeeping {
        if !self.log.is_housekeeping_due() {
            return Housekeeping::default();
        }
        // A segment has to be finished before the messages in it can be given up.
        let raised = self
            .log
            .finish_segment_in_the_way(bounds)
            .and_then(|()| self.raise_logical_earliest(bounds, protect_below));
        if let Err(e) = raised {
            self.log.pause_housekeeping();
            return Housekeeping {
                failed: Some((HousekeepingStep::Retention, e)),
                ..Housekeeping::default()
            };
        }
        self.log
            .housekeep(bounds, self.logical_earliest, &CompactionConfig::default())
    }

    /// As [`SharedWal::housekeep`], but this also deletes from the active segment ([`Log::reap_with_active`]).
    pub fn reap_with_active(
        &mut self,
        bounds: RetentionBounds,
        protect_below: Offset,
    ) -> Housekeeping {
        let finished = self.log.finish_expired_segment(bounds, protect_below.get());
        if let Err(e) = finished {
            self.log.pause_housekeeping();
            return Housekeeping {
                failed: Some((HousekeepingStep::Retention, e)),
                ..Housekeeping::default()
            };
        }
        self.housekeep(bounds, protect_below)
    }

    /// Advances the demux floor to where the following physical reap will end, so that no message becomes
    /// unreadable that the bounds still keep. If that reap has nothing to do, this does nothing either, which
    /// keeps the checkpoint fsync OFF the produce path.
    fn raise_logical_earliest(
        &mut self,
        bounds: RetentionBounds,
        protect_below: Offset,
    ) -> Result<(), StorageError> {
        if let Some(end) = self.log.retention_end(bounds, protect_below.get()) {
            self.raise_logical_earliest_to(end)?;
        }
        Ok(())
    }

    /// Advances the demux floor to `end` if it is lower. Everything below it can be deleted when this returns.
    fn raise_logical_earliest_to(&mut self, end: u64) -> Result<(), StorageError> {
        // If a start has found messages that a reap wanted to delete, it is not sure that the checkpoint of that reap is on the disk.
        let is_saved = self.reap_files.keep_found(&self.shared_fs);
        if end <= self.logical_earliest && is_saved {
            return Ok(());
        }
        let end = end.max(self.logical_earliest);
        self.write_reap_checkpoint(end)?;
        // The checkpoint is durable: retiring everything below `end` from the indexes is now
        // crash-safe (recovery scans from `end` and numbers from the bases just checkpointed,
        // whether or not the unlink after this completes).
        for slot in self.index.values_mut() {
            slot.retire_below(end);
        }
        self.logical_earliest = end;
        Ok(())
    }

    /// Deletes the oldest segment to make room for `record`, as [`Log::drop_oldest`] does. That takes messages from
    /// every stream that has some there. The positions of the others do not change, since the same checkpoint is
    /// written first as in [`SharedWal::housekeep`]. If it cannot be written, this returns `None`, too.
    ///
    /// # Errors
    /// As [`Log::drop_oldest`], or what the checkpoint fails with.
    pub fn drop_oldest(
        &mut self,
        record: &Append<'_>,
    ) -> Result<Option<ReapOutcome>, StorageError> {
        self.drop_messages(Some(record))
    }

    /// Deletes the oldest segment as [`Log::drop_oldest_segment`] does.
    ///
    /// # Errors
    /// As [`SharedWal::drop_oldest`].
    pub fn drop_oldest_segment(&mut self) -> Result<Option<ReapOutcome>, StorageError> {
        self.drop_messages(None)
    }

    fn drop_messages(
        &mut self,
        record: Option<&Append<'_>>,
    ) -> Result<Option<ReapOutcome>, StorageError> {
        let Some(end) = self.log.prepare_drop(record)? else {
            return Ok(None);
        };
        match self.raise_logical_earliest_to(end) {
            Ok(()) => self.log.reap_oldest_forced(),
            Err(StorageError::DiskFull(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// As [`Log::finish_active_segment`].
    ///
    /// # Errors
    /// The same.
    pub fn finish_active_segment(&mut self, bytes: u64) -> Result<(), StorageError> {
        self.log.finish_active_segment(bytes)
    }

    /// Writes (and fsyncs) the demux-floor checkpoint for a reap advancing the logical earliest to
    /// `end`: `end` plus, per stream, its position base AT `end` (current base + survivors below
    /// `end`). If there is no next start that could read it, there is nothing to write.
    fn write_reap_checkpoint(&mut self, end: u64) -> Result<(), StorageError> {
        if self.shared_fs.is_ephemeral() {
            return Ok(());
        }
        let bases: BTreeMap<&str, u64> = self
            .index
            .iter()
            .map(|(id, slot)| (id.name(), slot.base + slot.surviving_below(end) as u64))
            .filter(|&(_, base)| base > 0)
            .collect();
        let snapshot = encode_reap_snapshot(end, &bases);
        self.reap_files.save(&self.shared_fs, &snapshot)
    }

    /// Writes the last checkpoint again, although nothing was deleted since. If its files are gone or damaged, it is there again.
    ///
    /// # Errors
    /// An error of the disk.
    pub fn save_again(&mut self) -> Result<(), StorageError> {
        self.write_reap_checkpoint(self.logical_earliest)
    }

    /// The LOGICAL earliest shared-log offset (see the struct field): for tests and observability.
    #[must_use]
    pub fn logical_earliest(&self) -> u64 {
        self.logical_earliest
    }

    /// Makes every appended record durable (ONE `fdatasync` on the shared commit log, for ALL streams —
    /// the density win extends to commits). Returns the new durable head.
    ///
    /// # Errors
    /// Propagates the shared log's [`Log::sync`] error (which freezes the writer on a barrier failure).
    pub fn sync(&mut self) -> Result<Offset, StorageError> {
        self.log.sync()?;
        Ok(self.log.synced_offset())
    }

    /// The number of declared streams (index entries).
    #[must_use]
    pub fn stream_count(&self) -> usize {
        self.index.len()
    }

    /// Whether stream `id` is declared.
    #[must_use]
    pub fn is_declared(&self, id: &StreamId) -> bool {
        self.index.contains_key(id)
    }

    /// The declared stream ids, in deterministic (name) order.
    #[must_use]
    pub fn stream_ids(&self) -> Vec<StreamId> {
        self.index.keys().cloned().collect()
    }

    /// The stream's NEXT append position (`base + surviving count`, including not-yet-synced
    /// appends) — the total positions ever assigned to `id` — or `0` if `id` is not declared.
    #[must_use]
    pub fn stream_len(&self, id: &StreamId) -> usize {
        usize::try_from(self.index.get(id).map_or(0, StreamSlot::next_position))
            .unwrap_or(usize::MAX)
    }

    /// How many bytes the messages of the stream `id` have in the shared log.
    #[must_use]
    pub fn stored_bytes(&self, id: &StreamId) -> u64 {
        let slot = self.index.get(id);
        slot.map_or(0, |slot| slot.bytes.iter().map(|(_, bytes)| bytes).sum())
    }

    /// The number of on-disk segment FILES the shared commit log holds — the density quantity: ONE
    /// segment set serves ALL streams, so this stays small (typically 1) as the stream count grows,
    /// where `N` per-stream logs would cost at least `N` segment files (one per stream subdir).
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.log.segment_count()
    }

    /// The shared commit log's next (append) offset — the total number of records ever appended across
    /// all streams.
    #[must_use]
    pub fn next_offset(&self) -> Offset {
        self.log.next_offset()
    }

    /// The shared commit log's durable head ([`Log::synced_offset`]).
    #[must_use]
    pub fn synced_offset(&self) -> Offset {
        self.log.synced_offset()
    }

    /// Borrows the shared commit log (read-only), for inspection/metrics. Reads should go through
    /// [`SharedWal::read_stream`], which demultiplexes by stream; this is the raw, undemuxed log.
    #[must_use]
    pub fn shared_log(&self) -> &Log<F, C> {
        &self.log
    }

    /// What [`Log::look_after_file`] does, for the shared log.
    pub fn look_after_file(&mut self) {
        self.log.look_after_file();
    }

    /// The shared log, for a caller that syncs it on its own ([`Log::prepare_async_sync`]). It must not write to it, because no
    /// stream would know of the new records.
    pub fn log_to_sync(&mut self) -> &mut Log<F, C> {
        &mut self.log
    }
}

/// Maps a stored stream tag (raw bytes from a decoded frame) back to a [`StreamId`], or `None` if the
/// tag is not valid UTF-8 or not a valid stream name. `None` routes the record to no stream (counted
/// as undecodable), never to the wrong one — the fail-safe for a corrupt-but-CRC-valid or foreign tag.
fn tag_to_stream_id(tag: &[u8]) -> Option<StreamId> {
    let name = std::str::from_utf8(tag).ok()?;
    StreamId::named(name).ok()
}

/// The typed not-declared error every read/append boundary of the shared WAL returns for a stream
/// that was never [`SharedWal::declare`]d — a typo'd id fails closed, never a silently-minted stream.
fn not_declared(id: &StreamId) -> StorageError {
    StorageError::Io(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        format!("stream {:?} is not declared in the shared WAL", id.name()),
    ))
}

/// What the reap (demux-floor) checkpoint says: which records no longer count, although some of them can still be there.
#[derive(Default)]
struct Reaped {
    /// The offset of the first record that counts.
    logical_earliest: u64,
    /// How many records each stream had before that.
    bases: BTreeMap<StreamId, u64>,
}

impl Reaped {
    /// Reads what [`encode_reap_snapshot`] has made. A name that is no name of a stream is corrupt, too: without it, the positions of that
    /// stream would begin at 0 again.
    fn decode(snapshot: &[u8]) -> Result<Reaped, StorageError> {
        let (logical_earliest, names) = decode_reap_snapshot(snapshot).ok_or_else(|| {
            StorageError::SharedLogCorrupt(
                "the shared-WAL reap checkpoint is undecodable; refusing to open rather than \
                 mis-number per-stream positions (fail-closed)"
                    .to_string(),
            )
        })?;
        let mut bases = BTreeMap::new();
        for (name, base) in names {
            let id = StreamId::named(&name).map_err(|_| {
                StorageError::SharedLogCorrupt(format!(
                    "the shared-WAL reap checkpoint names an invalid stream {name:?}; \
                     refusing to open (fail-closed)"
                ))
            })?;
            bases.insert(id, base);
        }
        Ok(Reaped {
            logical_earliest,
            bases,
        })
    }

    /// Fails if the log begins at `physical_earliest` and that is too late.
    fn check(&self, physical_earliest: Offset) -> Result<(), StorageError> {
        let logical_earliest = self.logical_earliest;
        if physical_earliest.get() > logical_earliest {
            return Err(StorageError::SharedLogCorrupt(format!(
                "the shared commit log starts at offset {physical_earliest} but the reap \
                 checkpoint records logical earliest {logical_earliest}: segments were removed \
                 without the checkpointed write-then-unlink discipline, so per-stream positions \
                 cannot be reconstructed exactly; refusing to open (fail-closed)"
            )));
        }
        Ok(())
    }
}

/// The files with the reap (demux-floor) checkpoint.
#[derive(Debug)]
struct ReapFiles {
    saves: Saves,
    /// Whether the checkpoint has to be written again before anything is deleted, because a power loss could still take away what it says,
    /// or because that is only in the file of an older version.
    must_save: bool,
    has_old_file: bool,
    /// How many bytes the checkpoint has if every stream is in it.
    needed: usize,
    /// How many there is space for.
    room: usize,
}

/// At least this much space is reserved for the checkpoint.
const LEAST_REAP_ROOM: usize = 16 * 1024;

impl ReapFiles {
    /// Reads the checkpoint in the directory of the shared log (see the module docs).
    ///
    /// Its payload is LOAD-BEARING for position exactness, so unlike the tolerant cursor checkpoints a
    /// valid-but-undecodable payload is a fail-closed refusal, never a silent bases-of-zero fallback (which
    /// would renumber every reaped stream's positions). If there is none (or only one that was interrupted), no
    /// reap ever completed its checkpoint and therefore, by the write-then-unlink discipline, no reap ever
    /// unlinked a segment, which [`Reaped::check`] pins.
    ///
    /// That also shows if one of the files is not only an interrupted save, but really damaged, and the other one is too old. So a damaged
    /// file is not refused as such, not even in a cluster: a long save needs several entries, and a node can have only the first ones
    /// when it takes over.
    fn open<F: Filesystem>(shared_fs: &F) -> Result<(ReapFiles, Reaped), StorageError> {
        let (saves, found, _) = Saves::open(shared_fs, REAP_FILES)?;
        let has_old_file = shared_fs.exists(OLD_REAP_FILE)?;
        let old = has_old_file.then(|| SharedWalReapCheckpoint::open_in(shared_fs, OLD_REAP_FILE));
        let old = old.transpose()?.map(|(_, recovered)| recovered);
        let is_old_damaged = old.as_ref().is_some_and(RecoveredCheckpoint::is_damaged);
        if found == Found::Damaged || is_old_damaged {
            // No crash does that (#1142). Surface it via the metric (this is the storage crate; the loud `warn!`
            // rides the server-side observer). Correctness is unaffected: this recovers as
            // "no reap floor", and `Reaped::check` still fail-closes if any segment was already unlinked.
            record_checkpoint_damage(CheckpointArtifact::SharedWalReap);
        }
        let new = match found {
            Found::Save(bytes) => Some(bytes),
            Found::Nothing | Found::Damaged => None,
        };
        let mut reaped = Reaped::default();
        for snapshot in [old.and_then(RecoveredCheckpoint::into_option), new] {
            // An older version of the broker can have been used again in between.
            let found = snapshot.map(|bytes| Reaped::decode(&bytes)).transpose()?;
            if let Some(found) = found.filter(|it| it.logical_earliest > reaped.logical_earliest) {
                reaped = found;
            }
        }
        let files = ReapFiles {
            saves,
            must_save: has_old_file,
            has_old_file,
            needed: encode_reap_snapshot(0, &BTreeMap::new()).len(),
            room: 0,
        };
        Ok((files, reaped))
    }

    /// Makes sure that there is space for the checkpoint with these further streams, too. Nothing can be deleted without it, so it must
    /// have its space before the disk is full. If that does not work, the next stream tries it again, and the checkpoint itself.
    fn make_room<'a, F: Filesystem>(
        &mut self,
        shared_fs: &F,
        names: impl IntoIterator<Item = &'a str>,
    ) {
        self.needed += names.into_iter().map(entry_len).sum::<usize>();
        if self.needed <= self.room || shared_fs.is_ephemeral() {
            return;
        }
        // More streams may follow.
        for room in [LEAST_REAP_ROOM.max(2 * self.needed), self.needed] {
            if self.saves.reserve(shared_fs, room).is_ok() {
                self.room = room;
                return;
            }
        }
    }

    /// Whether the checkpoint that the start has found is on the disk for good. If not, it has to be written again before anything is
    /// deleted.
    fn keep_found<F: Filesystem>(&mut self, shared_fs: &F) -> bool {
        self.must_save |= !self.saves.keep_found(shared_fs).unwrap_or(false);
        !self.must_save
    }

    /// Writes the checkpoint. It is on the disk when this returns.
    fn save<F: Filesystem>(&mut self, shared_fs: &F, snapshot: &[u8]) -> Result<(), StorageError> {
        self.saves.save(shared_fs, snapshot)?;
        self.must_save = false;
        if self.has_old_file {
            // If it is still there after a crash, that does no harm: what it says is older.
            self.has_old_file = shared_fs.remove(OLD_REAP_FILE).is_err();
        }
        Ok(())
    }
}

/// Finds out which messages each stream has in the shared log in the data directory `data`. Changes nothing.
///
/// This reads all of them, one segment at a time, as [`SharedWal::open_with_at_rest`] does.
///
/// # Errors
/// If the broker would not open the shared log either. In particular, that is so if messages are damaged: nobody knows
/// which stream they belong to, so the positions of the later ones cannot be known.
pub(crate) fn ranges_of_streams<F: Filesystem>(
    data: &F,
    at_rest: &AtRestCrypto,
) -> Result<BTreeMap<String, LogRange>, StorageError> {
    let (reader, reaped) = open_to_look(data, at_rest)?;
    let has_loss = !reader.loss_report().is_empty();
    let after = |base| LogRange {
        earliest_retained: base,
        durable_head: base,
        records: 0,
        has_loss,
    };
    let bases = reaped.bases.iter();
    let mut ranges: BTreeMap<_, _> = bases
        .map(|(id, &base)| (id.name().to_string(), after(base)))
        .collect();
    for &segment in reader.segment_ids() {
        for record in reader.read_segment(segment)? {
            if record.offset.get() < reaped.logical_earliest {
                continue;
            }
            // In the shared log, a record has the name of its stream.
            if let Some(id) = tag_to_stream_id(&record.name) {
                let name = id.name().to_string();
                let range = ranges.entry(name).or_insert_with(|| after(0));
                range.durable_head += 1;
                range.records += 1;
            }
        }
    }
    Ok(ranges)
}

/// The shared log in the data directory `data`, and what the reap checkpoint says about it. Changes nothing.
///
/// # Errors
/// If the broker would not open the shared log either.
fn open_to_look<F: Filesystem>(
    data: &F,
    at_rest: &AtRestCrypto,
) -> Result<(OfflineReader<F>, Reaped), StorageError> {
    let reader = OfflineReader::open_as(data.subdir(SHARED_WAL_SUBDIR)?, true)?;
    let reader = reader.with_at_rest(at_rest.clone());
    reader.refuse_new_damage()?;
    // A running broker writes this before it deletes segments. So read after the names of the segments, it fits them.
    let (_, reaped) = ReapFiles::open(reader.filesystem())?;
    reaped.check(reader.earliest_retained())?;
    Ok((reader, reaped))
}

/// Which records of the shared log are the messages of one stream.
#[derive(Clone, Debug)]
pub(crate) struct StreamInLog {
    name: String,
    /// The offset of the first record that counts.
    logical_earliest: u64,
    /// The offset that the next message has in the stream.
    next: u64,
}

impl StreamInLog {
    /// The shared log in the data directory `data`, and which records there are the messages of `stream`. Changes nothing.
    ///
    /// # Errors
    /// As [`ranges_of_streams`].
    pub(crate) fn find<F: Filesystem>(
        data: &F,
        at_rest: &AtRestCrypto,
        stream: &str,
    ) -> Result<(OfflineReader<F>, StreamInLog), StorageError> {
        let (reader, reaped) = open_to_look(data, at_rest)?;
        let mut bases = reaped.bases.iter();
        let base = bases.find(|(id, _)| id.name() == stream);
        let messages = StreamInLog {
            name: stream.to_owned(),
            logical_earliest: reaped.logical_earliest,
            next: base.map_or(0, |(_, &base)| base),
        };
        Ok((reader, messages))
    }

    /// Returns `record` with the offset that it has in the stream, or `None` if it does not belong there. Wants every record of the
    /// log, from the oldest to the newest one.
    pub(crate) fn take(&mut self, mut record: OwnedRecord) -> Option<OwnedRecord> {
        let counts = record.offset.get() >= self.logical_earliest;
        if !counts || record.name != self.name.as_bytes() {
            return None;
        }
        record.offset = Offset::new(self.next);
        self.next += 1;
        Some(record)
    }
}

/// Encodes the reap (demux-floor) snapshot: `[version u8][logical earliest u64 le][count u32 le]`
/// then per entry `[name len u16 le][name bytes][base u64 le]`, names in deterministic (`BTreeMap`)
/// order. Only streams with a NON-ZERO base are included (a zero base is the decode-side default),
/// keeping the snapshot proportional to the streams the reap has actually touched.
fn encode_reap_snapshot(earliest: u64, bases: &BTreeMap<&str, u64>) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + bases.keys().map(|name| entry_len(name)).sum::<usize>());
    out.push(REAP_SNAPSHOT_VERSION);
    out.extend_from_slice(&earliest.to_le_bytes());
    out.extend_from_slice(&u32::try_from(bases.len()).unwrap_or(u32::MAX).to_le_bytes());
    for (name, base) in bases {
        // A stream's name has at most `MAX_STREAM_NAME_LEN` bytes, so the u16 length always fits.
        out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(u16::MAX).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&base.to_le_bytes());
    }
    out
}

/// How many bytes a stream takes in the reap snapshot.
fn entry_len(name: &str) -> usize {
    2 + name.len() + 8
}

/// A bounds-checked split (the MSRV-friendly `split_at_checked`): `Some((head, tail))` with `head`
/// exactly `mid` bytes, or `None` when the slice is too short.
fn take_bytes(bytes: &[u8], mid: usize) -> Option<(&[u8], &[u8])> {
    if mid > bytes.len() {
        None
    } else {
        Some(bytes.split_at(mid))
    }
}

/// Decodes a reap (demux-floor) snapshot, or `None` for a payload this version cannot interpret
/// EXACTLY (wrong version, short buffer, trailing garbage, non-UTF-8 name, duplicate name). `None`
/// is a FAIL-CLOSED open (see [`SharedWal::open`]) — the snapshot is load-bearing for per-stream
/// position exactness, so a partially-understood one must never be silently half-applied.
fn decode_reap_snapshot(bytes: &[u8]) -> Option<(u64, BTreeMap<String, u64>)> {
    let (&version, rest) = bytes.split_first()?;
    if version != REAP_SNAPSHOT_VERSION {
        return None;
    }
    let (earliest_bytes, rest) = take_bytes(rest, 8)?;
    let earliest = u64::from_le_bytes(earliest_bytes.try_into().ok()?);
    let (count_bytes, mut rest) = take_bytes(rest, 4)?;
    let count = u32::from_le_bytes(count_bytes.try_into().ok()?);
    let mut bases = BTreeMap::new();
    for _ in 0..count {
        let (len_bytes, r) = take_bytes(rest, 2)?;
        let name_len = usize::from(u16::from_le_bytes(len_bytes.try_into().ok()?));
        let (name_bytes, r) = take_bytes(r, name_len)?;
        let (base_bytes, r) = take_bytes(r, 8)?;
        let name = std::str::from_utf8(name_bytes).ok()?.to_string();
        let base = u64::from_le_bytes(base_bytes.try_into().ok()?);
        if bases.insert(name, base).is_some() {
            return None; // a duplicate name means a corrupt snapshot
        }
        rest = r;
    }
    if !rest.is_empty() {
        return None; // trailing bytes mean a corrupt snapshot
    }
    Some((earliest, bases))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::io::RandomAccessFile;
    use crate::limited::LimitedFs;
    use crate::log::HOUSEKEEPING_PAUSE_NANOS;
    use crate::naming::{segment_file_name, stream_subdir_name};
    use crate::stream_logs::StreamLog;
    use crate::streamset::StreamSet;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::types::RecordFlags;
    use std::sync::Arc;

    fn cfg() -> LogConfig {
        LogConfig::default()
    }

    fn rec(payload: &[u8]) -> Append<'_> {
        Append {
            timestamp_ms: 7,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        }
    }

    fn open(fs: &InMemoryFs) -> OpenedSharedWal<InMemoryFs, ManualClock> {
        SharedWal::open(fs, ManualClock::new(), cfg()).unwrap()
    }

    fn named(name: &str) -> StreamId {
        StreamId::named(name).unwrap()
    }

    /// The positions behind a record that is given up would no longer be the right ones.
    #[test]
    fn a_damaged_record_is_never_given_up() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        wal.declare(&named("alpha")).unwrap();
        for i in 0..20u8 {
            wal.append_to(&named("alpha"), &rec(&[i])).unwrap();
            if i == 9 {
                wal.log.seal_active_segment().unwrap();
            }
        }
        wal.sync().unwrap();
        let dir = fs.subdir(SHARED_WAL_SUBDIR).unwrap();
        let file = dir.open(&segment_file_name(0)).unwrap();
        let intact = file.snapshot();
        file.write_all_at(&[0xFF], 64 + 33).unwrap();
        let damaged = file.snapshot();
        let config = cfg().with_damaged_segments(DamagedSegments::Accept);
        let error = SharedWal::open(&fs, ManualClock::new(), config).unwrap_err();
        assert!(matches!(error, StorageError::Damaged(_)), "{error}");
        assert_eq!(file.snapshot(), damaged);
        file.write_all_at(&intact, 0).unwrap();

        // In the newest segment, the log is cut off there.
        let file = dir.open(&segment_file_name(1)).unwrap();
        let written = file.snapshot().iter().rposition(|&byte| byte != 0).unwrap() as u64;
        let record_len = (written + 4 - 64) / 10;
        file.write_all_at(&[0xFF], 64 + 4 * record_len + 33)
            .unwrap();
        let (wal, recovery) = open(&fs);
        assert_eq!(wal.stream_len(&named("alpha")), 14);
        assert_eq!(recovery.loss_report.total_records_lost_estimate(), 6);
    }

    /// Every stream learns which of ITS positions are lost, and nothing about those of the others.
    #[test]
    fn a_damaged_stretch_is_reported_in_each_streams_own_positions() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        let ids = [named("alpha"), named("beta"), named("gamma")];
        for id in &ids {
            wal.declare(id).unwrap();
        }
        // alpha gets every other record, beta and gamma share the rest.
        let mut starts = vec![64];
        for i in 0..20u8 {
            let id = &ids[[0, 1, 0, 2][usize::from(i) % 4]];
            let position = wal.append_to(id, &rec(&[i])).unwrap();
            assert_eq!(position, u64::from(if i % 2 == 0 { i / 2 } else { i / 4 }));
            starts.push(starts[usize::from(i)] + 44 + 1 + 6 + id.name().len());
        }
        wal.sync().unwrap();

        // Two broken headers make everything between them unreadable: the shared records 6 to 9.
        let file = fs
            .subdir(SHARED_WAL_SUBDIR)
            .unwrap()
            .open(&segment_file_name(0))
            .unwrap();
        for record in [6, 9] {
            file.write_all_at(&[0xFF], starts[record] as u64 + 33)
                .unwrap();
        }

        let mut lost = Vec::new();
        for id in &ids {
            let mut next = 0;
            while next < wal.stream_durable_len(id) {
                match wal.read_stream(id, next, 100) {
                    Ok(records) => {
                        assert!(!records.is_empty());
                        for record in records {
                            assert_eq!(record.offset.get(), next);
                            next += 1;
                        }
                    }
                    Err(StorageError::Damaged(range)) => {
                        assert_eq!(range.records, range.to - range.from);
                        assert_eq!(range.from, next);
                        assert!(range.to > next);
                        lost.push((id.name(), range.from, range.to));
                        next = range.to;
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        }
        assert_eq!(lost, [("alpha", 3, 5), ("beta", 2, 3), ("gamma", 1, 2)]);
    }

    /// N streams write to ONE shared WAL; each consumer reads ONLY its own stream's records, in order,
    /// and a record written for stream A is NEVER delivered to a consumer of stream B (the headline
    /// tag-demux correctness invariant, #1).
    #[test]
    fn each_consumer_reads_only_its_own_streams_records_in_order() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        let a = named("alpha");
        let b = named("beta");
        let c = named("gamma");
        for id in [&a, &b, &c] {
            assert!(wal.declare(id).unwrap());
        }
        // Interleave appends across the three streams so their records are truly intermixed in the one
        // shared commit log.
        wal.append_to(&a, &rec(b"a0")).unwrap();
        wal.append_to(&b, &rec(b"b0")).unwrap();
        wal.append_to(&a, &rec(b"a1")).unwrap();
        wal.append_to(&c, &rec(b"c0")).unwrap();
        wal.append_to(&b, &rec(b"b1")).unwrap();
        wal.append_to(&a, &rec(b"a2")).unwrap();
        wal.sync().unwrap();

        // Each stream reads back EXACTLY its own records, in append order — nothing from a sibling.
        let ra = wal.read_stream(&a, 0, 100).unwrap();
        assert_eq!(
            ra.iter().map(|r| r.payload.to_vec()).collect::<Vec<_>>(),
            vec![b"a0".to_vec(), b"a1".to_vec(), b"a2".to_vec()]
        );
        let rb = wal.read_stream(&b, 0, 100).unwrap();
        assert_eq!(
            rb.iter().map(|r| r.payload.to_vec()).collect::<Vec<_>>(),
            vec![b"b0".to_vec(), b"b1".to_vec()]
        );
        let rc = wal.read_stream(&c, 0, 100).unwrap();
        assert_eq!(
            rc.iter().map(|r| r.payload.to_vec()).collect::<Vec<_>>(),
            vec![b"c0".to_vec()]
        );
        // Cross-stream isolation stated directly: no record of A appears in B's or C's read, ever.
        for r in rb.iter().chain(rc.iter()) {
            assert!(!r.payload.starts_with(b"a"), "an A record leaked to B/C");
        }
    }

    /// A stream-relative read RESUMES from a cursor position and returns the correct suffix (the
    /// per-stream durable cursor, #681, composes: the same offset space, one stream at a time).
    #[test]
    fn stream_relative_read_resumes_from_a_cursor_position() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        let a = named("alpha");
        let b = named("beta");
        wal.declare(&a).unwrap();
        wal.declare(&b).unwrap();
        for i in 0..5u8 {
            wal.append_to(&a, &rec(&[b'a', b'0' + i])).unwrap();
            wal.append_to(&b, &rec(&[b'b', b'0' + i])).unwrap();
        }
        wal.sync().unwrap();
        // Resume A from position 2: the next records are a2, a3, a4 (never a B record).
        let tail = wal.read_stream(&a, 2, 100).unwrap();
        assert_eq!(
            tail.iter().map(|r| r.payload.to_vec()).collect::<Vec<_>>(),
            vec![b"a2".to_vec(), b"a3".to_vec(), b"a4".to_vec()]
        );
        // A bounded read honors `max`.
        let two = wal.read_stream(&b, 1, 2).unwrap();
        assert_eq!(
            two.iter().map(|r| r.payload.to_vec()).collect::<Vec<_>>(),
            vec![b"b1".to_vec(), b"b2".to_vec()]
        );
    }

    /// Restarting the shared WAL reconstructs EACH stream's committed record sequence correctly, from
    /// the shared log alone — the derived index is rebuilt by demultiplexing tags (invariant 2).
    #[test]
    fn recovery_rebuilds_each_streams_cursor_from_the_shared_log() {
        let fs = InMemoryFs::new();
        let a = named("alpha");
        let b = named("beta");
        let c = named("gamma");
        {
            let (mut wal, _) = open(&fs);
            for id in [&a, &b, &c] {
                wal.declare(id).unwrap();
            }
            // Different counts per stream so a mis-assembled demux would surface as the wrong sequence.
            for i in 0..2u8 {
                wal.append_to(&a, &rec(format!("a{i}").as_bytes())).unwrap();
            }
            for i in 0..4u8 {
                wal.append_to(&b, &rec(format!("b{i}").as_bytes())).unwrap();
            }
            wal.append_to(&c, &rec(b"c0")).unwrap();
            wal.sync().unwrap();
        }
        // Reopen over the same durable image: the index is rebuilt from the shared log's tags.
        let (wal, recovery) = open(&fs);
        assert!(recovery.loss_report.is_empty(), "clean recovery");
        assert_eq!(recovery.undecodable_tag_records, 0);
        assert_eq!(recovery.stream_record_counts[&a], 2);
        assert_eq!(recovery.stream_record_counts[&b], 4);
        assert_eq!(recovery.stream_record_counts[&c], 1);
        // And each stream reads back exactly its own records, in order, after the restart.
        assert_eq!(
            wal.read_stream(&a, 0, 100)
                .unwrap()
                .iter()
                .map(|r| r.payload.to_vec())
                .collect::<Vec<_>>(),
            vec![b"a0".to_vec(), b"a1".to_vec()]
        );
        assert_eq!(
            wal.read_stream(&b, 0, 100)
                .unwrap()
                .iter()
                .map(|r| r.payload.to_vec())
                .collect::<Vec<_>>(),
            vec![
                b"b0".to_vec(),
                b"b1".to_vec(),
                b"b2".to_vec(),
                b"b3".to_vec()
            ]
        );
        assert_eq!(
            wal.read_stream(&c, 0, 100).unwrap()[0].payload.as_ref(),
            b"c0"
        );
    }

    /// THE DENSITY WIN, measured: MANY streams in shared mode cost ONE segment set / a HANDFUL of
    /// files, where an equivalent per-stream [`StreamSet`] costs one subtree PER stream. We count the
    /// actual on-disk files on both sides.
    #[test]
    fn shared_wal_uses_far_fewer_files_than_per_stream_logs() {
        const N: usize = 40;

        // Shared WAL: one record per stream to N streams, all in the ONE commit log.
        let shared_fs = InMemoryFs::new();
        {
            let (mut wal, _) = open(&shared_fs);
            for i in 0..N {
                let id = named(&format!("s{i}"));
                wal.declare(&id).unwrap();
                wal.append_to(&id, &rec(b"one")).unwrap();
            }
            wal.sync().unwrap();
            // ONE shared segment set (a single active segment for these tiny records) serves all N.
            assert_eq!(
                wal.segment_count(),
                1,
                "all {N} streams share one active segment"
            );
            assert_eq!(wal.stream_count(), N);
        }
        // Count the shared WAL's segment files under shared-wal/.
        let shared_seg_files = shared_fs
            .subdir(SHARED_WAL_SUBDIR)
            .unwrap()
            .list()
            .unwrap()
            .into_iter()
            .filter(|f| f.starts_with("seg-"))
            .count();

        // Per-stream StreamSet: the same N streams, each its own log under streams/<hex>/.
        let per_stream_fs = InMemoryFs::new();
        {
            let (mut set, _) = StreamSet::open(&per_stream_fs, ManualClock::new(), cfg()).unwrap();
            for i in 0..N {
                let id = named(&format!("s{i}"));
                set.declare(&id).unwrap();
                set.append_to(&id, &rec(b"one")).unwrap();
            }
            set.sync_all().unwrap();
        }
        // Count the per-stream segment files: at least one per stream subdir.
        let streams_fs = per_stream_fs.subdir("streams").unwrap();
        let mut per_stream_seg_files = 0usize;
        for i in 0..N {
            let sub = streams_fs
                .subdir(&stream_subdir_name(&format!("s{i}")))
                .unwrap();
            per_stream_seg_files += sub
                .list()
                .unwrap()
                .into_iter()
                .filter(|f| f.starts_with("seg-"))
                .count();
        }

        assert!(
            per_stream_seg_files >= N,
            "per-stream logs cost at least one segment file per stream (got {per_stream_seg_files})"
        );
        assert!(
            shared_seg_files < per_stream_seg_files,
            "shared WAL uses fewer segment files ({shared_seg_files}) than per-stream logs \
             ({per_stream_seg_files})"
        );
        assert_eq!(
            shared_seg_files, 1,
            "one shared segment file for all {N} streams"
        );
    }

    /// A torn tail on the shared commit log is truncated fail-closed (its loss reported), and the
    /// surviving durable prefix per stream is reconstructed correctly — the shared, not per-stream,
    /// isolation contract, made explicit.
    #[test]
    fn a_torn_shared_tail_fails_closed_and_recovers_the_valid_prefix() {
        let fs = InMemoryFs::new();
        let a = named("alpha");
        let b = named("beta");
        {
            let (mut wal, _) = open(&fs);
            wal.declare(&a).unwrap();
            wal.declare(&b).unwrap();
            wal.append_to(&a, &rec(b"a0")).unwrap();
            wal.append_to(&b, &rec(b"b0")).unwrap();
            wal.append_to(&a, &rec(b"a1")).unwrap();
            wal.sync().unwrap();
        }
        // Tear 3 bytes off the END of the shared commit log's active segment 0.
        let shared = fs.subdir(SHARED_WAL_SUBDIR).unwrap();
        let seg = shared.open(&segment_file_name(0)).unwrap();
        let torn = seg.len().unwrap() - 3;
        seg.set_len(torn).unwrap();
        seg.sync_data().unwrap();

        // Reopen: the torn last record is truncated, loss is reported, and the valid prefix survives.
        let (wal, recovery) = open(&fs);
        assert!(
            recovery.recovered_truncated_bytes > 0,
            "the torn tail was truncated"
        );
        assert!(!recovery.loss_report.is_empty(), "the loss is reported");
        // a0 and b0 survived (a1 was the torn last record).
        assert_eq!(
            wal.read_stream(&a, 0, 100).unwrap()[0].payload.as_ref(),
            b"a0"
        );
        assert_eq!(wal.stream_len(&a), 1, "a1 was lost with the torn tail");
        assert_eq!(
            wal.read_stream(&b, 0, 100).unwrap()[0].payload.as_ref(),
            b"b0"
        );
    }

    /// Reads never return a not-yet-durable record: appended-but-unsynced records are invisible until
    /// a `sync`, and a fresh open reconstructs only what was durable.
    #[test]
    fn reads_stop_at_the_durable_head() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        let a = named("alpha");
        wal.declare(&a).unwrap();
        wal.append_to(&a, &rec(b"a0")).unwrap();
        wal.append_to(&a, &rec(b"a1")).unwrap();
        // Before sync: the index knows 2 records, but neither is durable, so the read is empty.
        assert_eq!(wal.stream_len(&a), 2);
        assert!(wal.read_stream(&a, 0, 100).unwrap().is_empty());
        wal.sync().unwrap();
        assert_eq!(wal.read_stream(&a, 0, 100).unwrap().len(), 2);
    }

    /// The default stream is never routable into the shared WAL (it is the engine's root log): declare
    /// and append both reject it, and an undeclared stream fails closed rather than silently minting.
    #[test]
    fn default_stream_rejected_and_undeclared_fails_closed() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        assert!(wal.declare(&StreamId::default_stream()).is_err());
        assert!(wal
            .append_to(&StreamId::default_stream(), &rec(b"x"))
            .is_err());
        // An undeclared named stream is a typed error on append and read (no silent new stream).
        let ghost = named("ghost");
        assert!(wal.append_to(&ghost, &rec(b"x")).is_err());
        assert!(wal.read_stream(&ghost, 0, 1).is_err());
    }

    /// The GLOBAL reap respects the consumer-safe floor: with a SLOW stream's first record still
    /// un-consumed (the floor maps to its shared offset), a tripped retention bound reaps NOTHING
    /// below it — the slow stream's data survives — and once the floor advances past it, the sealed
    /// prefix is physically reclaimed (segment count drops, logical earliest advances).
    #[test]
    fn global_reap_floors_at_the_slow_streams_offset_then_reclaims() {
        let fs = InMemoryFs::new();
        // Tiny segments so appends roll quickly and a sealed prefix exists to reap.
        let config = LogConfig::new(256).unwrap();
        let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
        let fast = named("fast");
        let slow = named("slow");
        wal.declare(&fast).unwrap();
        wal.declare(&slow).unwrap();
        // slow0 lands FIRST (shared offset 0), then a burst of fast records rolls segments.
        wal.append_to(&slow, &rec(b"slow0")).unwrap();
        for i in 0..40u8 {
            wal.append_to(&fast, &rec(format!("fast{i:02}").as_bytes()))
                .unwrap();
        }
        wal.sync().unwrap();
        assert!(wal.segment_count() > 2, "the burst rolled segments");
        let before = wal.segment_count();
        let bounds = RetentionBounds {
            max_messages: 5,
            ..RetentionBounds::default()
        };
        // The slow stream's consumer sits at position 0: the floor is slow0's shared offset (0), so
        // NOTHING is reapable even though the count bound is tripped.
        let floor = wal.first_offset_at_or_after(&slow, 0).unwrap();
        assert_eq!(floor.get(), 0, "slow0 is the first shared record");
        let outcome = wal.housekeep(bounds, floor).reaped;
        assert_eq!(outcome.segments_reaped, 0, "the floor protects everything");
        assert_eq!(wal.segment_count(), before);
        assert_eq!(wal.stream_earliest(&slow), 0);
        assert_eq!(
            wal.read_at(&slow, 0).unwrap().unwrap().payload.as_ref(),
            b"slow0",
            "the slow stream's un-consumed record survives"
        );
        // The slow consumer commits past its record: the floor advances to the durable head, and the
        // same bound now physically reclaims the sealed prefix.
        let head = wal.synced_offset();
        let outcome = wal.housekeep(bounds, head).reaped;
        assert!(
            outcome.segments_reaped > 0,
            "the sealed prefix is reclaimed"
        );
        assert!(wal.segment_count() < before);
        assert!(wal.logical_earliest() > 0);
    }

    /// A consumer that comes later can still read all messages that the bounds keep.
    #[test]
    fn a_reap_gives_up_no_more_than_the_bounds_say() {
        let a = named("alpha");
        let config = LogConfig::new(256).unwrap();
        for bounds in [
            RetentionBounds {
                max_messages: 20,
                ..RetentionBounds::default()
            },
            RetentionBounds {
                max_bytes: 1_300,
                ..RetentionBounds::default()
            },
            RetentionBounds {
                max_age_ms: 19,
                ..RetentionBounds::default()
            },
        ] {
            let clock = std::sync::Arc::new(ManualClock::new());
            clock.advance_millis(40);
            let (mut wal, _) = SharedWal::open(&InMemoryFs::new(), clock, config).unwrap();
            wal.declare(&a).unwrap();
            for i in 0..40u8 {
                let payload = [i];
                let message = Append {
                    timestamp_ms: i.into(),
                    ..rec(&payload)
                };
                wal.append_to(&a, &message).unwrap();
            }
            wal.sync().unwrap();
            let done = wal.housekeep(bounds, wal.synced_offset());
            assert!(done.failed.is_none(), "{done:?}");
            let earliest = wal.stream_earliest(&a);
            assert!((18..=22).contains(&earliest), "{bounds:?}: {earliest}");
            assert_eq!(wal.shared_log().earliest_offset().get(), earliest);
            assert_eq!(
                wal.read_stream(&a, earliest, 40).unwrap().len() as u64,
                40 - earliest
            );
        }
    }

    /// Each byte of the log belongs to one stream, whatever is deleted, and also after a restart.
    #[test]
    fn the_streams_share_the_bytes_of_the_log() {
        check_shares(&AtRestCrypto::default());
        #[cfg(feature = "encryption")]
        {
            let key = crate::crypto::AeadKey::from_bytes([3; 32]);
            check_shares(&AtRestCrypto::with_key(7, key));
        }
    }

    fn check_shares(at_rest: &AtRestCrypto) {
        let fs = InMemoryFs::new();
        let config = LogConfig::new(256).unwrap();
        let streams = [named("a"), named("orders"), named("unused")];
        let open = || {
            let (clock, at_rest) = (ManualClock::new(), at_rest.clone());
            let opened = SharedWal::open_with_at_rest(&fs, clock, config, at_rest);
            let (mut wal, _) = opened.unwrap();
            for id in &streams {
                wal.declare(id).unwrap();
            }
            wal
        };
        let check = |wal: &SharedWal<InMemoryFs, ManualClock>| {
            let bytes = streams.each_ref().map(|id| wal.stored_bytes(id));
            let log = wal.shared_log().durable_record_bytes();
            assert_eq!(bytes.iter().sum::<u64>(), log, "{bytes:?}");
            for (id, bytes) in streams.iter().zip(bytes) {
                let records = wal.read_stream(id, wal.stream_earliest(id), 100).unwrap();
                let stored_len = |r: &OwnedRecord| wal.log.stored_len(r.body_len(), &r.name);
                let expected = records.iter().map(stored_len).sum::<usize>();
                assert_eq!(bytes, expected as u64, "{id:?}");
            }
            bytes
        };
        let at_most = |max_messages| RetentionBounds {
            max_messages,
            ..RetentionBounds::default()
        };
        let mut wal = open();
        assert_eq!(wal.stored_bytes(&named("other")), 0);
        for round in 0..30_usize {
            let id = &streams[usize::from(round % 3 == 0)];
            wal.append_to(id, &rec(&[7; 20][..round % 20])).unwrap();
            wal.sync().unwrap();
            check(&wal);
        }
        assert!(wal.segment_count() > 5);
        let all = check(&wal);
        assert!(all[0] > all[1] && all[1] > 0 && all[2] == 0, "{all:?}");
        wal = open();
        assert_eq!(check(&wal), all);

        // Nobody needs more than the last ten.
        let done = wal.housekeep(at_most(10), wal.synced_offset());
        assert!(done.failed.is_none() && done.reaped.segments_reaped > 2);
        let some = check(&wal);
        assert!(some[0] < all[0] && some[1] < all[1], "{some:?}");
        wal = open();
        assert_eq!(check(&wal), some);

        // One message is enough here, and it is in the active segment, as are others.
        let done = wal.housekeep(at_most(1), wal.synced_offset());
        assert!(done.failed.is_none());
        assert_ne!(check(&wal), [0; 3]);
        // A consumer still needs the last one.
        let last = Offset::new(wal.synced_offset().get() - 1);
        let done = wal.reap_with_active(at_most(1), last);
        assert!(done.failed.is_none());
        assert_ne!(check(&wal), [0; 3]);
        let bounds = RetentionBounds {
            max_bytes: 1,
            ..RetentionBounds::default()
        };
        let done = wal.reap_with_active(bounds, wal.synced_offset());
        assert!(done.failed.is_none());
        assert_eq!(check(&wal), [0; 3]);
        let head = wal.synced_offset();
        wal = open();
        assert_eq!(check(&wal), [0; 3]);
        assert_eq!(wal.synced_offset(), head);
        wal.append_to(&streams[2], &rec(b"new")).unwrap();
        wal.sync().unwrap();
        assert!(check(&wal)[2] > 0);
    }

    /// Per-stream POSITIONS are exact across reap + restart (the demux-floor checkpoint): after a
    /// global reap retires each stream's early records, a REOPEN reconstructs every surviving
    /// record at exactly the position it was assigned at append time — no loss, no duplication, no
    /// renumbering — and a read below the reaped earliest fails closed.
    #[test]
    fn positions_survive_a_reap_and_a_restart_exactly() {
        let fs = InMemoryFs::new();
        let config = LogConfig::new(256).unwrap();
        let a = named("alpha");
        let b = named("beta");
        // Interleave appends; remember each record's (stream, position, payload).
        let mut positions: Vec<(StreamId, u64, Vec<u8>)> = Vec::new();
        {
            let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
            wal.declare(&a).unwrap();
            wal.declare(&b).unwrap();
            for i in 0..30u8 {
                let (id, payload) = if i % 3 == 0 {
                    (&b, format!("b{i:02}"))
                } else {
                    (&a, format!("a{i:02}"))
                };
                let pos = wal.append_to(id, &rec(payload.as_bytes())).unwrap();
                positions.push((id.clone(), pos, payload.into_bytes()));
            }
            wal.sync().unwrap();
            // Reap with the floor at the durable head (every group committed everything).
            let bounds = RetentionBounds {
                max_messages: 4,
                ..RetentionBounds::default()
            };
            let outcome = wal.housekeep(bounds, wal.synced_offset()).reaped;
            assert!(outcome.segments_reaped > 0, "the reap physically reclaimed");
            assert!(wal.stream_earliest(&a) > 0, "alpha's early records retired");
        }
        // REOPEN over the reaped image: every SURVIVING record reads back at its ORIGINAL position.
        let (wal, recovery) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
        assert_eq!(recovery.undecodable_tag_records, 0);
        let mut surviving = 0;
        for (id, pos, payload) in &positions {
            if *pos < wal.stream_earliest(id) {
                // Retired by the reap: a read below the earliest fails CLOSED, never a wrong record.
                assert!(wal.read_at(id, *pos).is_err());
                continue;
            }
            let got = wal.read_at(id, *pos).unwrap().unwrap();
            assert_eq!(got.payload.as_ref(), payload.as_slice(), "position {pos}");
            assert_eq!(got.offset.get(), *pos, "offset field = position");
            surviving += 1;
        }
        assert!(surviving > 0, "some records survived the reap");
        // The NEXT append continues each stream's position space, never renumbering from 0.
        let mut wal = wal;
        let next_a = wal.append_to(&a, &rec(b"a-next")).unwrap();
        let expected_a = positions
            .iter()
            .filter(|(id, _, _)| id == &a)
            .map(|(_, p, _)| p + 1)
            .max()
            .unwrap();
        assert_eq!(next_a, expected_a, "positions continue after restart");
    }

    /// The CRASH WINDOW between the demux-floor checkpoint fsync and the segment unlink is safe
    /// (the write-then-unlink discipline): the unlink is made to FAIL after the checkpoint is
    /// durable, and a reopen still reconstructs every stream's positions exactly — the checkpointed
    /// logical earliest simply runs ahead of the physical log, whose orphaned prefix is invisible.
    #[test]
    fn a_crash_between_checkpoint_and_unlink_keeps_positions_exact() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let config = LogConfig::new(256).unwrap();
        let a = named("alpha");
        let survivors: Vec<(u64, Vec<u8>)>;
        {
            let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
            wal.declare(&a).unwrap();
            for i in 0..30u8 {
                wal.append_to(&a, &rec(format!("a{i:02}").as_bytes()))
                    .unwrap();
            }
            wal.sync().unwrap();
            assert!(wal.segment_count() > 2);
            // Fail the FIRST unlink: the checkpoint (already fsynced) records the advanced floor,
            // the physical log keeps its prefix — exactly the crash window.
            control.fail_remove_on(1);
            let bounds = RetentionBounds {
                max_messages: 4,
                ..RetentionBounds::default()
            };
            let done = wal.housekeep(bounds, wal.synced_offset());
            assert!(
                done.failed.is_some(),
                "the injected unlink failure surfaces"
            );
            assert!(
                wal.logical_earliest() > 0,
                "the floor advanced before the unlink"
            );
            survivors = (wal.stream_earliest(&a)..wal.stream_durable_len(&a))
                .map(|p| {
                    let r = wal.read_at(&a, p).unwrap().unwrap();
                    (p, r.payload.to_vec())
                })
                .collect();
            assert!(!survivors.is_empty());
        }
        // Reopen: logical earliest (checkpoint) > physical earliest (unlink failed). Recovery scans
        // from the checkpoint and numbers from the checkpointed bases — positions exact, the
        // orphaned physical prefix invisible.
        let (wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
        for (pos, payload) in &survivors {
            let got = wal.read_at(&a, *pos).unwrap().unwrap();
            assert_eq!(got.payload.as_ref(), payload.as_slice(), "position {pos}");
        }
        assert!(wal.read_at(&a, 0).is_err(), "below-earliest fails closed");
    }

    /// The commands for a stopped broker find the same messages in each stream as the broker does.
    #[test]
    fn the_messages_of_the_streams_are_those_of_the_open_log() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let config = LogConfig::new(256).unwrap();
        let open = || SharedWal::open(&fs, ManualClock::new(), config).unwrap().0;
        let compare = |wal: &SharedWal<_, _>| {
            let range = |id: StreamId| {
                let (first, end) = (wal.stream_earliest(&id), wal.stream_durable_len(&id));
                let range = LogRange {
                    earliest_retained: first,
                    durable_head: end,
                    records: end - first,
                    has_loss: false,
                };
                (id.name().to_string(), range)
            };
            let expected: BTreeMap<_, _> = wal.stream_ids().into_iter().map(range).collect();
            let at_rest = AtRestCrypto::default();
            assert_eq!(ranges_of_streams(&fs, &at_rest).unwrap(), expected);
            // Each message is where consumers find it. Nobody knows the last stream.
            for id in wal.stream_ids().into_iter().chain([named("other")]) {
                let messages = StreamLog::Named(id.name().to_string());
                let messages = messages.messages(&fs, &at_rest).unwrap();
                let messages = messages.iter().map(|message| {
                    let message = message.unwrap();
                    (message.offset.get(), message.payload)
                });
                let range = expected.get(id.name()).copied().unwrap_or_default();
                let numbers = range.earliest_retained..range.durable_head;
                let stored = numbers.map(|n| (n, wal.read_at(&id, n).unwrap().unwrap().payload));
                assert!(messages.eq(stored), "{}", id.name());
            }
            expected
        };
        let mut wal = open();
        assert!(compare(&wal).is_empty());
        for round in 0..6u8 {
            // The first stream gets nothing more after a while, and the last one only then.
            let streams = if round < 3 { ["a", "b"] } else { ["b", "c"] };
            for number in 0..12 {
                let id = named(streams[usize::from(number % 3 == 0)]);
                wal.declare(&id).unwrap();
                wal.append_to(&id, &rec(&[round, number])).unwrap();
            }
            wal.sync().unwrap();
            compare(&wal);
            // Some of the messages that are given up are still there after every other round.
            control.fail_remove_on(u64::from(round % 2 * 2));
            let bounds = RetentionBounds {
                max_messages: 5,
                ..RetentionBounds::default()
            };
            let done = wal.housekeep(bounds, wal.synced_offset());
            assert_eq!(done.failed.is_some(), round % 2 == 1);
            control.fail_remove_on(0);
            compare(&wal);
            wal = open();
            compare(&wal);
        }
        let ranges = compare(&wal);
        assert_eq!(ranges["a"].records, 0);
        assert!(ranges["a"].durable_head > 0 && ranges["c"].records > 0);
    }

    /// The broker would not open the log either, or it would cut it off at the damage.
    #[test]
    fn the_ranges_of_the_streams_end_at_damage_in_the_newest_segment() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        wal.declare(&named("alpha")).unwrap();
        for number in 0..8 {
            wal.append_to(&named("alpha"), &rec(&[number])).unwrap();
            if number == 3 {
                wal.log.seal_active_segment().unwrap();
            }
        }
        wal.sync().unwrap();
        drop(wal);
        let dir = fs.subdir(SHARED_WAL_SUBDIR).unwrap();
        let first_payload = 64 + 36 + 2 + 5 + 4;
        let damage = |segment| {
            let file = dir.open(&segment_file_name(segment)).unwrap();
            file.write_all_at(&[0xFF], first_payload).unwrap();
        };
        damage(1);
        let range = ranges_of_streams(&fs, &AtRestCrypto::default()).unwrap()["alpha"];
        assert_eq!((range.records, range.durable_head), (4, 4));
        assert!(range.has_loss);
        assert_eq!(open(&fs).0.stream_durable_len(&named("alpha")), 4);

        damage(0);
        assert!(
            ranges_of_streams(&fs, &AtRestCrypto::default()).is_err_and(|error| error.is_damage())
        );
        assert!(SharedWal::open(&fs, ManualClock::new(), cfg()).is_err_and(|e| e.is_damage()));
    }

    /// If nobody knows which offsets the messages have, neither the broker nor the commands for a stopped one guess.
    #[test]
    fn a_log_with_unknown_offsets_is_refused() {
        let config = LogConfig::new(256).unwrap();
        for case in ["another version", "no stream name", "no checkpoint"] {
            let (fs, control) = FaultFs::new(InMemoryFs::new());
            let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
            wal.declare(&named("alpha")).unwrap();
            for number in 0..30 {
                wal.append_to(&named("alpha"), &rec(&[number])).unwrap();
            }
            wal.sync().unwrap();
            let bounds = RetentionBounds {
                max_messages: 4,
                ..RetentionBounds::default()
            };
            // If the messages that were given up are still there, only the checkpoint says that they do not count.
            let are_deleted = case == "no checkpoint";
            control.fail_remove_on(u64::from(!are_deleted));
            let done = wal.housekeep(bounds, wal.synced_offset());
            assert_eq!(done.reaped.segments_reaped > 0, are_deleted);
            drop(wal);
            let ranges = ranges_of_streams(&fs, &AtRestCrypto::default()).unwrap();
            assert!(ranges["alpha"].earliest_retained > 0, "{case}");

            let dir = fs.subdir(SHARED_WAL_SUBDIR).unwrap();
            let snapshot = match case {
                "another version" => vec![REAP_SNAPSHOT_VERSION + 1],
                "no stream name" => encode_reap_snapshot(100, &BTreeMap::from([("a b", 1)])),
                _ => Vec::new(),
            };
            if snapshot.is_empty() {
                for name in REAP_FILES {
                    dir.remove(name).unwrap();
                }
            } else {
                let (mut saves, _, _) = Saves::open(&dir, REAP_FILES).unwrap();
                saves.save(&dir, &snapshot).unwrap();
            }
            let opened = SharedWal::open(&fs, ManualClock::new(), config);
            let is_refused = |error| matches!(error, StorageError::SharedLogCorrupt(_));
            assert!(opened.is_err_and(is_refused), "{case}");
            assert!(
                ranges_of_streams(&fs, &AtRestCrypto::default()).is_err_and(is_refused),
                "{case}"
            );
        }
    }

    /// What was given up stays given up, even if the messages are still there because a deletion has failed,
    /// and the bounds now keep more. Every position would be wrong otherwise.
    #[test]
    fn positions_do_not_shift_when_the_bounds_keep_more_than_before() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let config = LogConfig::new(256).unwrap();
        let clock = Arc::new(ManualClock::new());
        let a = named("alpha");
        let (mut wal, _) = SharedWal::open(&fs, Arc::clone(&clock), config).unwrap();
        wal.declare(&a).unwrap();
        for i in 0..30u8 {
            wal.append_to(&a, &rec(&[i])).unwrap();
        }
        wal.sync().unwrap();
        let keep = |max_messages| RetentionBounds {
            max_messages,
            ..RetentionBounds::default()
        };
        control.fail_remove_on(1);
        assert!(wal.housekeep(keep(4), wal.synced_offset()).failed.is_some());
        let earliest = wal.stream_earliest(&a);
        assert!(earliest > 20, "{earliest}");

        clock.advance_monotonic_nanos(crate::log::HOUSEKEEPING_PAUSE_NANOS);
        let done = wal.housekeep(keep(20), wal.synced_offset());
        assert!(done.reaped.segments_reaped > 0, "{done:?}");
        assert!(wal.shared_log().durable_record_count() > 15);
        drop(wal);
        let (wal, _) = SharedWal::open(&fs, clock, config).unwrap();
        assert_eq!(wal.stream_earliest(&a), earliest);
        for pos in earliest..30 {
            let record = wal.read_at(&a, pos).unwrap().unwrap();
            assert_eq!(u64::from(record.payload[0]), pos);
        }
    }

    /// Messages may only be given up once it is durable where every stream starts from then on.
    #[test]
    fn a_checkpoint_that_fails_is_made_up_for_before_anything_is_deleted() {
        let config = LogConfig::new(256).unwrap();
        let bounds = RetentionBounds {
            max_messages: 4,
            ..RetentionBounds::default()
        };
        let a = named("alpha");
        // The files are created when the log is opened. If that fails, the first deletion does it.
        for (is_there, ordinal) in [(true, 1..=4), (false, 1..=5)]
            .into_iter()
            .flat_map(|(is_there, ordinals)| ordinals.map(move |ordinal| (is_there, ordinal)))
        {
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            let clock = Arc::new(ManualClock::new());
            let (mut wal, _) = SharedWal::open(&fs, Arc::clone(&clock), config).unwrap();
            wal.declare(&a).unwrap();
            for name in REAP_FILES.iter().filter(|_| !is_there) {
                wal.shared_fs.remove(name).unwrap();
            }
            for i in 0..30 {
                wal.append_to(&a, &rec(&[i])).unwrap();
            }
            wal.sync().unwrap();
            let head = wal.synced_offset();
            let segments = wal.segment_count();

            control.fail_change_on(ordinal);
            let done = wal.housekeep(bounds, head);
            assert!(done.failed.is_some(), "{ordinal}");
            if ordinal == if is_there { 4 } else { 5 } {
                // It was written, and the first deletion has failed.
                assert!(wal.stream_earliest(&a) > 0, "{is_there}");
                continue;
            }
            assert_eq!(wal.segment_count(), segments, "{ordinal}");
            assert!(wal.read_at(&a, 0).unwrap().is_some(), "{ordinal}");

            let changes = control.change_count();
            assert!(wal.housekeep(bounds, head).failed.is_none(), "{ordinal}");
            assert_eq!(control.change_count(), changes, "{ordinal}: no pause");

            clock.advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
            control.fail_remove_on(1);
            assert!(wal.housekeep(bounds, head).failed.is_some(), "{ordinal}");
            let earliest = wal.stream_earliest(&a);
            assert!(earliest > 0, "{ordinal}");
            disk.simulate_power_loss();
            let (wal, _) = SharedWal::open(&disk, ManualClock::new(), config).unwrap();
            assert_eq!(wal.stream_earliest(&a), earliest, "{ordinal}");
        }
    }

    /// Both streams lose their oldest messages, whether or not they were read, and the others keep their positions.
    /// Without space for that, nothing is lost.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_oldest_messages_can_make_room() {
        for is_told in [true, false] {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 200_000);
            disk.set_told(is_told);
            let config = LogConfig::new(256).unwrap();
            let open = || SharedWal::open(&fs, ManualClock::new(), config).unwrap().0;
            let mut wal = open();
            let streams = [named("alpha"), named("beta")];
            for id in &streams {
                wal.declare(id).unwrap();
            }
            disk.set_free(3_000);
            let mut ends = [0, 0];
            let mut dropped = 0;
            // The position in its stream is all that a message says.
            let mut publish = |wal: &mut SharedWal<_, _>, i: usize| {
                let stream = usize::from(i % 3 == 0);
                let payload = [u8::try_from(ends[stream]).unwrap()];
                let message = rec(&payload);
                for _ in 0..10 {
                    match wal.append_to(&streams[stream], &message) {
                        Ok(position) => {
                            assert_eq!(position, ends[stream]);
                            ends[stream] += 1;
                            wal.sync().unwrap();
                            return (ends, dropped);
                        }
                        Err(StorageError::DiskFull(_)) => {}
                        Err(e) => panic!("{e:?}"),
                    }
                    dropped += wal.drop_oldest(&message).unwrap().unwrap().segments_reaped;
                }
                panic!("there is no space");
            };
            let check = |wal: &SharedWal<LimitedFs<InMemoryFs>, ManualClock>, ends: [u64; 2]| {
                for (id, end) in streams.iter().zip(ends) {
                    let first = wal.stream_earliest(id);
                    assert!(first > end / 2, "{first} {end}");
                    let messages = wal.read_stream(id, first, 1_000).unwrap();
                    let positions = messages.iter().map(|r| u64::from(r.payload[0]));
                    assert!(positions.eq(first..end));
                }
            };
            let mut last = ([0, 0], 0);
            for i in 0..200 {
                last = publish(&mut wal, i);
            }
            assert!(last.1 > 20, "{last:?}");
            check(&wal, last.0);
            drop(wal);
            let mut wal = open();
            check(&wal, last.0);
            for i in 200..300 {
                last = publish(&mut wal, i);
            }
            check(&wal, last.0);
        }
    }

    /// If the position of every stream cannot be stored, nothing may be deleted.
    #[test]
    fn nothing_is_dropped_without_a_checkpoint() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 200_000);
        let config = LogConfig::new(256).unwrap();
        let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
        assert!(disk.free() < 170_000, "it has its space from the start");
        let a = named("alpha");
        wal.declare(&a).unwrap();
        for name in REAP_FILES {
            wal.shared_fs.remove(name).unwrap();
        }
        disk.set_free(3_000);
        let refused = (0..200).find_map(|i| wal.append_to(&a, &rec(&[i])).err());
        assert!(refused.unwrap().is_at_capacity());
        wal.sync().unwrap();
        disk.set_free(0);
        let segments = wal.segment_count();
        for free in [0, 10] {
            disk.set_free(free);
            assert!(wal.drop_oldest(&rec(b"next")).unwrap().is_none());
            assert_eq!(
                (wal.segment_count(), wal.stream_earliest(&a)),
                (segments, 0)
            );
        }
    }

    /// The checkpoint has every stream that has lost messages. Its space is there before the disk is full.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn thousands_of_streams_can_share_the_log() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 10_000_000);
        let config = LogConfig::new(32_000).unwrap();
        let open = || SharedWal::open(&fs, ManualClock::new(), config).unwrap().0;
        let mut wal = open();
        let ids: Vec<StreamId> = (0..2_000).map(|i| named(&format!("{i:0>127}"))).collect();
        for id in &ids {
            wal.declare(id).unwrap();
            wal.append_to(id, &rec(b"first")).unwrap();
        }
        wal.sync().unwrap();
        disk.set_free(0);
        let mut dropped = 0;
        while wal.segment_count() > 1 {
            let done = wal.drop_oldest_segment().unwrap().unwrap();
            dropped += usize::try_from(done.segments_reaped).unwrap();
        }
        assert!(dropped > 10, "{dropped}");
        let check = |wal: &mut SharedWal<_, _>| {
            let lost = ids.iter().filter(|id| wal.stream_earliest(id) == 1);
            assert!((1_900..2_000).contains(&lost.count()));
            for id in &ids {
                assert_eq!(wal.stream_durable_len(id), 1);
            }
        };
        check(&mut wal);
        wal = open();
        check(&mut wal);
        // Now most of them are in the checkpoint from the start, and the disk is still full.
        for id in &ids {
            let message = rec(b"second");
            let position = match wal.append_to(id, &message) {
                Err(StorageError::DiskFull(_)) => {
                    wal.sync().unwrap();
                    wal.drop_oldest(&message).unwrap().unwrap();
                    wal.append_to(id, &message)
                }
                position => position,
            };
            assert_eq!(position.unwrap(), 1);
        }
    }

    /// What an older version of the broker has saved counts until the next deletion, and also if it was used once more after that.
    #[test]
    fn the_file_of_an_older_version_is_taken_over() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let config = LogConfig::new(256).unwrap();
        let open = || SharedWal::open(&fs, ManualClock::new(), config).unwrap().0;
        let a = named("alpha");
        let reap = |wal: &mut SharedWal<_, _>, max_messages| {
            let bounds = RetentionBounds {
                max_messages,
                ..RetentionBounds::default()
            };
            let done = wal.housekeep(bounds, wal.synced_offset());
            assert_eq!(done.failed.is_none(), done.reaped.segments_reaped > 0);
            wal.stream_earliest(&a)
        };
        let mut wal = open();
        wal.declare(&a).unwrap();
        for number in 0..60 {
            wal.append_to(&a, &rec(&[number])).unwrap();
        }
        wal.sync().unwrap();
        let dir = fs.subdir(SHARED_WAL_SUBDIR).unwrap();
        // The messages before that are still there, so nothing else has to go in the first round.
        control.fail_remove_on(1);
        let mut earliest = reap(&mut wal, 40);
        assert!(earliest > 0);
        for (max_messages, is_used_again) in [(40, false), (20, false), (5, true)] {
            // The older version has saved this, and it has not touched the new files.
            let (_, found, _) = Saves::open(&dir, REAP_FILES).unwrap();
            let Found::Save(snapshot) = found else {
                panic!("nothing was saved");
            };
            let file = dir.create_new(OLD_REAP_FILE).unwrap();
            let (mut old, _) = SharedWalReapCheckpoint::open(file).unwrap();
            old.write(&snapshot).unwrap();
            if is_used_again {
                let (mut saves, _, _) = Saves::open(&dir, REAP_FILES).unwrap();
                let before = encode_reap_snapshot(1, &BTreeMap::from([("alpha", 1)]));
                saves.save(&dir, &before).unwrap();
            } else {
                for name in REAP_FILES {
                    dir.remove(name).unwrap();
                }
            }

            wal = open();
            assert_eq!(wal.stream_earliest(&a), earliest);
            assert!(dir.exists(OLD_REAP_FILE).unwrap());
            let before = std::mem::replace(&mut earliest, reap(&mut wal, max_messages));
            assert_eq!(earliest == before, max_messages == 40);
            assert!(!dir.exists(OLD_REAP_FILE).unwrap());
            wal = open();
            assert_eq!(wal.stream_earliest(&a), earliest);
            let first = wal.read_at(&a, earliest).unwrap().unwrap();
            assert_eq!(u64::from(first.payload[0]), earliest);
        }
        assert!(earliest > 50, "{earliest}");
    }

    /// The broker is killed after any change to the disk, starts again, and then the power fails after any later one. If something in the files
    /// of the checkpoint is not on the disk yet, there is nonsense in its place then.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_crash_at_any_moment_moves_no_position() {
        let config = LogConfig::new(256).unwrap();
        let streams = [named("alpha"), named("beta")];
        let reap = |wal: &mut SharedWal<_, _>| {
            let bounds = RetentionBounds {
                max_messages: 4,
                ..RetentionBounds::default()
            };
            let done = wal.housekeep(bounds, wal.synced_offset());
            done.failed.map_or(Ok(()), |(_, e)| Err(e))
        };
        // The position in its stream is all that a message says.
        let run = |wal: &mut SharedWal<_, _>| -> Result<(), StorageError> {
            reap(wal)?;
            for _ in 0..3 {
                for number in 0..10 {
                    let id = &streams[usize::from(number % 3 == 0)];
                    let position = u8::try_from(wal.stream_len(id)).unwrap();
                    wal.append_to(id, &rec(&[position]))?;
                }
                wal.sync()?;
                reap(wal)?;
            }
            Ok(())
        };
        let (mut nonsense, mut is_done) = (0, false);
        for stops in (0..200).map(|first| (0..14).map(move |second| [first, second])) {
            for stops in stops {
                let mut disk = InMemoryFs::new();
                let mut synced = [0; 2];
                for stop in stops {
                    let (fs, control) = FaultFs::new(disk);
                    let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), config).unwrap();
                    for id in &streams {
                        wal.declare(id).unwrap();
                    }
                    control.stop_after(control.change_count() + stop);
                    is_done = run(&mut wal).is_ok();
                    synced = [0, 1].map(|at| wal.stream_durable_len(&streams[at]));
                    drop(wal);
                    disk = fs.into_inner();
                    if is_done {
                        break;
                    }
                }
                let dir = disk.subdir(SHARED_WAL_SUBDIR).unwrap();
                let content = |name| dir.open(name).ok().map(|file: Arc<_>| file.snapshot());
                let before = REAP_FILES.map(content);
                disk.simulate_power_loss();
                for (name, before) in REAP_FILES.into_iter().zip(before) {
                    if content(name) != before && dir.exists(name).unwrap() {
                        let file = dir.open(name).unwrap();
                        file.write_all_at(&[0xff; 20], 0).unwrap();
                        nonsense += 1;
                    }
                }
                let opened = SharedWal::open(&disk, ManualClock::new(), config);
                let (wal, _) = opened.unwrap_or_else(|e| panic!("{stops:?}: {e}"));
                for (id, synced) in streams.iter().zip(synced) {
                    if !wal.is_declared(id) {
                        assert_eq!(synced, 0, "{stops:?}");
                        continue;
                    }
                    let (first, end) = (wal.stream_earliest(id), wal.stream_durable_len(id));
                    assert!(end >= synced, "{stops:?}: {end} of {synced}");
                    let messages = wal.read_stream(id, first, 1_000).unwrap();
                    let positions = messages.iter().map(|r| u64::from(r.payload[0]));
                    assert!(positions.eq(first..end), "{stops:?}");
                }
                if is_done {
                    break;
                }
            }
            if is_done {
                break;
            }
        }
        assert!(is_done && nonsense > 40, "{nonsense}");
    }

    /// All messages are in the segment that is being written, which cannot be deleted before it is finished.
    #[test]
    fn a_single_pass_makes_room_in_a_full_log() {
        let config = LogConfig::default().with_max_total_bytes(2_000);
        let (mut wal, _) = SharedWal::open(&InMemoryFs::new(), ManualClock::new(), config).unwrap();
        let a = named("alpha");
        wal.declare(&a).unwrap();
        let refused = (0..100).find_map(|i| wal.append_to(&a, &rec(&[i])).err());
        assert!(refused.unwrap().is_at_capacity());
        wal.sync().unwrap();
        let bounds = RetentionBounds {
            max_messages: 1,
            ..RetentionBounds::default()
        };

        let next = wal.stream_durable_len(&a);
        assert!(wal.housekeep(bounds, wal.synced_offset()).failed.is_none());
        assert_eq!(wal.append_to(&a, &rec(b"next")).unwrap(), next);
    }

    /// The demuxed record CLEARS the storage-internal `HAS_STREAM_TAG` bit and carries the stored
    /// tag as its `name`, so `encoded_len` accounts the tag field's STORED bytes exactly (#1123
    /// item 2) while a downstream re-encode never claims a tag field it does not carry.
    #[test]
    fn demuxed_record_accounts_the_tag_field_and_clears_the_flag() {
        let fs = InMemoryFs::new();
        let (mut wal, _) = open(&fs);
        let a = named("alpha");
        wal.declare(&a).unwrap();
        wal.append_to(&a, &rec(b"payload")).unwrap();
        wal.sync().unwrap();
        let got = wal.read_at(&a, 0).unwrap().unwrap();
        assert!(!got.flags.contains(RecordFlags::HAS_STREAM_TAG));
        assert_eq!(got.name.as_ref(), b"alpha");
        assert_eq!(got.subject(), b"", "that is no subject");
        // The frame on disk is exactly one record: the accounted length must equal the durable
        // record bytes the log measured for it (the single source of truth for stored size).
        assert_eq!(
            got.encoded_len() as u64,
            wal.shared_log().durable_record_bytes(),
            "encoded_len accounts the stored tag field exactly"
        );
    }

    /// The shared WAL syncs ALL streams with ONE fdatasync (the density win on commits): dirtying many
    /// streams and committing costs a single barrier, not one per stream.
    #[test]
    fn one_fdatasync_commits_every_stream() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let (mut wal, _) = SharedWal::open(&fs, ManualClock::new(), cfg()).unwrap();
        let ids: Vec<StreamId> = (0..8).map(|i| named(&format!("s{i}"))).collect();
        for id in &ids {
            wal.declare(id).unwrap();
        }
        for id in &ids {
            wal.append_to(id, &rec(b"r")).unwrap();
        }
        let before = control.sync_count();
        wal.sync().unwrap();
        assert_eq!(
            control.sync_count() - before,
            1,
            "one fdatasync commits all {} streams",
            ids.len()
        );
    }
}
