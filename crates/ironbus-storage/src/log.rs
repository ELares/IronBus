// SPDX-License-Identifier: MIT OR Apache-2.0
//! The single durable, ordered log: open or recover a data directory, append records,
//! roll to new segments by size, and survive a crash with a consistent prefix.
//!
//! [`Log::open`] recovers the active segment (truncating any torn or unsynced tail) or
//! starts a fresh one, treating a crash that left the highest segment sealed as a roll
//! to continue past. [`Log::append`] assigns each record its monotonic log offset and
//! sequence number, rolling to the next segment once the active one reaches the
//! configured size; [`Log::sync`] makes the appended records durable. The read path is
//! separate later work.

use crate::cold::{
    cold_object_name, parse_cold_object_name, ColdEntry, ColdManifest, ColdStorageConfig,
    ColdStore, COLD_MANIFEST_DAMAGED_FILE, COLD_MANIFEST_FILE, COLD_ORPHANS_SUBDIR,
};
use crate::damage::DamagedRange;
use crate::fs::Filesystem;
use crate::io::{cut_off, is_no_space, RandomAccessFile};
use crate::loss::{LossEvent, LossReport, ReasonCode};
use crate::naming::{segment_file_name, segment_ids, segment_tindex_name};
use crate::open_segments::Permit;
use crate::producers::Producers;
use crate::read_plane::{ReadPlane, SealedSegment};
use crate::segment::{
    add_anchor, len_between, window_end, write_footer, Limits, OwnedRecord, Position, RawByteRun,
    RecoveryScan, Reserving, SegmentReader, SegmentWriter, StorageError,
};
use ironbus_core::clock::Clock;
use ironbus_core::codec::{self, BodyChecksums, RecordView};
use ironbus_core::format::{
    COMPACTION_META_LEN, RECORD_HEADER_LEN, RECORD_TRAILER_LEN, SEGMENT_FLAG_ENCRYPTED,
    SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN,
};
use ironbus_core::producer_mark::{self, ProducerMark};
use ironbus_core::producer_seq::SeqConfig;
use ironbus_core::producer_table::limit_producers;
use ironbus_core::segment::SegmentHeader;
use ironbus_core::types::{Offset, RecordFlags, Seq};
use std::sync::{Arc, Mutex, PoisonError};

/// The id of the first segment in a fresh log.
const FIRST_SEGMENT_ID: u64 = 0;

/// Tunables for a [`Log`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogConfig {
    /// Soft cap on a segment's TOTAL byte size, the 64-byte header included (it is compared
    /// against the write position, which starts at the header). The active segment is sealed
    /// and a new one started before the first append that would begin at or beyond this size,
    /// so a segment may exceed it by at most the last record. An empty segment is never
    /// rolled, so a record larger than the cap still gets written (to its own segment).
    /// If the log has a size limit ([`LogConfig::max_total_bytes`]), a segment takes no more
    /// than about a quarter of that.
    ///
    /// Prefer [`LogConfig::new`], which rejects a cap below
    /// [`LogConfig::MIN_MAX_SEGMENT_BYTES`]. Setting this field directly to `0` or any value
    /// below that floor is a footgun: a segment could not hold more than one record, so the
    /// log fragments into one-record segments with no diagnostic.
    pub max_segment_bytes: u64,

    /// Hard cap on the log's TOTAL durable RECORD bytes across every segment: the same
    /// quantity recovery sums as `durable_bytes` (per segment, `valid_end - SEGMENT_HEADER_LEN`,
    /// so the segment headers and footers are excluded). This is the shed backstop of the
    /// overflow policy: when the log is at or over this cap, [`Log::append`] rejects a produce
    /// with [`StorageError::AtCapacity`] and writes nothing, so a produce never silently drops
    /// and never hangs indefinitely. The check is at-or-over BEFORE the append (like
    /// `max_segment_bytes`), so the log may exceed the cap by at most the last record. A record
    /// on an EMPTY log is always written, so an oversized first record is not wedged out.
    ///
    /// HONEST-ACCOUNTING NOTE (#493): this cap counts ONLY the framed record region. It does NOT
    /// count the per-segment headers (64 B) and footers (32 B), the per-segment index cache, the
    /// in-memory image, or the space that the active segment reserves in advance (up to as much as the log has
    /// already). So the log's true RESIDENT/disk footprint runs ABOVE this cap: up to
    /// ~`1.85x` on small records (where the fixed 44-byte record framing dominates) and higher
    /// still with preallocation. The basis is INTENTIONALLY left at the record region: it is the
    /// only term that retention/reap decrements in O(1), and the parallel resident terms (the
    /// in-memory 2x image is dropping to 1x in #492; disk preallocation is backend-specific) would
    /// poison a single basis. To size a real memory or disk budget, read the HONEST live resident
    /// estimate [`Log::resident_bytes_estimate`] and the per-backend multiplier table in
    /// `docs/CONFIG.md`; do NOT assume `bytes_on_disk == max_total_bytes`.
    ///
    /// `0` means UNLIMITED (the cap is off), which is the default and preserves the historical
    /// spill-by-default behavior: an operator opts in to the cap. The rejection is non-fatal
    /// and does not freeze the writer (see [`StorageError::AtCapacity`]); once retention frees
    /// space (#13), a later produce succeeds. Retention can only delete finished segments, so
    /// [`Log::housekeep`] makes sure that a full log does not consist of the active one alone.
    pub max_total_bytes: u64,

    /// Total byte budget for the forensic QUARANTINE store (#134): the capped, copy-not-move
    /// capture of the corrupt bytes a recovery corruption skip dropped, kept under `quarantine/`
    /// for offline analysis. When a capture would push the store over this, it evicts OLDEST blobs
    /// first (FIFO) to make room; a single corrupt span larger than the whole budget is skipped, so
    /// the forensic copy can never exhaust a small edge disk.
    ///
    /// `0` means UNLIMITED (the budget is off), matching the `0`-as-off convention of the other
    /// byte caps; [`LogConfig::DEFAULT_MAX_QUARANTINE_BYTES`] (256 MiB) is the finite default. The
    /// store is purely best-effort and forensic: this never affects what recovery recovers, and a
    /// quarantine failure never fails [`Log::open`]. The percentage-aware ceiling the issue
    /// describes (`min(256 MiB, 5% of the data-directory filesystem)`) is computed by the server at
    /// config time, since the IO-free storage core cannot stat the host filesystem (refs #134).
    pub max_quarantine_bytes: u64,

    /// OPT-IN daily PHYSICAL write budget in bytes (#118): a flash-wear governor. When set and the
    /// physical bytes actually written to segments SO FAR TODAY (the encoded record frames plus the
    /// segment headers and footers, the same volume [`Log::physical_bytes_written`] charges, measured
    /// against the clock seam's UTC day) reach this budget, [`Log::append`] sheds the next produce
    /// with the DISTINCT, FINAL [`StorageError::DailyWriteBudgetExceeded`] error. The shed is a clean
    /// PRE-WRITE drop-new reject (the engine counts it as `produce_rejected`, like the byte-cap drop)
    /// AND it is FINAL: it is a SEPARATE variant from the byte-cap [`StorageError::AtCapacity`] so a
    /// `DropOldest` reap can never relieve it (no reap lowers today's physical-write meter), so it
    /// NEVER triggers the force-reap loop under any overflow policy. The over-budget event is surfaced
    /// by [`Log::daily_budget_sheds`]. It NEVER weakens durability: an over-budget produce is DROPPED,
    /// never written unsynced. The today-counter resets at the UTC day boundary
    /// (`now_unix_millis / 86_400_000`), so the budget refreshes each day with no background timer.
    ///
    /// `0` means UNSET (the governor is OFF), the default, so existing behavior is byte-for-byte
    /// unchanged: an operator opts in. A budget smaller than a single record still admits the FIRST
    /// write of the day (the append-on-empty rule that keeps an oversized first record from wedging
    /// the log applies here too), so the broker always makes some daily progress.
    pub daily_physical_write_budget_bytes: u64,

    /// The density of the per-sealed-segment `.tindex` timestamp -> offset index (#772): one sparse
    /// `(offset, prefix-max timestamp)` anchor is written per this many records. A seek-by-time
    /// binary-searches the anchors then forward-scans at most this many records to the exact offset,
    /// so this is a pure memory/latency trade: SMALLER anchors more records (a shorter forward scan,
    /// a larger sidecar), LARGER fewer (a longer scan, a tinier sidecar). It never affects
    /// correctness (a seek matches a full scan for any value) or durability (the `.tindex` is a
    /// derived, rebuildable accelerator, never a durability dependency), and it does NOT change the
    /// segment `.log` bytes, so a default consume is byte-identical regardless of this value.
    /// Clamped up to 1 (a `0` cannot anchor every record). Changing it takes effect for segments
    /// sealed AFTER the change; older sidecars keep their built-in density until rebuilt or reaped.
    /// [`LogConfig::DEFAULT_TINDEX_STRIDE_RECORDS`] (1024) is the safe default.
    pub tindex_stride_records: u32,

    /// What opening the log does if records in its finished segments are damaged.
    pub damaged_segments: DamagedSegments,

    /// Whether the newest segment is cut off at its first damaged record when the log is opened, together with
    /// all intact records behind it.
    ///
    /// The default is `false`: only the damaged records are given up. Set it for a log in which a record means
    /// nothing without all those before it, and for one that gets what is missing at its end again from
    /// somewhere else, as a follower does from its leader.
    pub cut_at_damage: bool,

    /// How many bytes of the disk stay free. A record that needs some of them is refused with
    /// [`StorageError::DiskFull`]. So there is always space for the rest that has to be stored, such as the
    /// positions of the consumers, and for the other programs on the machine.
    ///
    /// `None`, the default, keeps a twentieth of the disk free, but at most 64 MiB. `0` uses all of it. This has
    /// no effect if the free space is not known, as in memory.
    pub min_free_bytes: Option<u64>,
}

/// What opening a log does if it finds damaged records in a finished segment, which only happens if the disk
/// has lost or changed something: a crash can only cut off the end of the newest one.
///
/// Damage in the newest segment is not asked about: its damaged records are always given up, unless this is more
/// than the loss caps allow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DamagedSegments {
    /// It fails with [`StorageError::Damaged`] and leaves the files as they are.
    #[default]
    Refuse,
    /// It gives the damaged records up: it reports them in [`Log::loss_report`], copies them to `quarantine/`,
    /// and writes into the footer of their segment how many there are. The records around them stay readable,
    /// and from then on the log opens in any case, until more is damaged.
    ///
    /// It still fails if this is more than the loss caps allow.
    Accept,
}

impl DamagedSegments {
    /// The setting called `name`, as [`DamagedSegments::as_str`] spells it.
    #[must_use]
    pub fn parse(name: &str) -> Option<DamagedSegments> {
        [DamagedSegments::Refuse, DamagedSegments::Accept]
            .into_iter()
            .find(|setting| setting.as_str() == name)
    }

    /// The name used by `--damaged-segments`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            DamagedSegments::Refuse => "refuse",
            DamagedSegments::Accept => "accept",
        }
    }
}

impl LogConfig {
    /// The frozen v1 default segment size, 64 MiB.
    pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

    /// The default total byte budget for the forensic quarantine store (#134), 256 MiB: the upper
    /// half of the issue's `min(256 MiB, 5% of FS)` ceiling. A finite default so a forensic copy
    /// is bounded out of the box; an operator can lower it (for a tiny edge disk) or set `0` to
    /// disable the cap entirely.
    pub const DEFAULT_MAX_QUARANTINE_BYTES: u64 = 256 * 1024 * 1024;

    /// The default `.tindex` density (#772): one sparse timestamp anchor per 1024 records. A
    /// seek-by-time forward-scans at most ~1024 records past the anchor (microseconds), and the
    /// sidecar holds `ceil(record_count / 1024)` 16-byte anchors — e.g. a densely packed segment of
    /// ~233k small records needs ~228 anchors (~3.6 KiB), negligible next to the segment. Mirrors
    /// the offset index's sparse `SEGMENT_INDEX_STRIDE_BYTES` philosophy (a bounded accelerator,
    /// rebuilt from the durable frames), keyed by record count rather than bytes so the forward
    /// scan is bounded in RECORDS.
    pub const DEFAULT_TINDEX_STRIDE_RECORDS: u32 = 1024;

    /// The smallest sane `max_segment_bytes`: the segment header and footer plus room for at
    /// least two minimum-size records, so a segment can always hold more than one record. A
    /// cap below this fragments the log into one-record segments and is rejected by
    /// [`LogConfig::new`].
    pub const MIN_MAX_SEGMENT_BYTES: u64 =
        (SEGMENT_HEADER_LEN + SEGMENT_FOOTER_LEN + 2 * (RECORD_HEADER_LEN + RECORD_TRAILER_LEN))
            as u64;

    /// Builds a [`LogConfig`], rejecting a `max_segment_bytes` below
    /// [`LogConfig::MIN_MAX_SEGMENT_BYTES`]. This is the validating path that keeps a
    /// degenerate cap (`0`, or a sub-header value) from silently fragmenting the log. The
    /// durable-log byte cap (`max_total_bytes`) is left UNLIMITED (`0`); set it with
    /// [`LogConfig::with_max_total_bytes`].
    ///
    /// # Errors
    /// Returns [`LogConfigError::MaxSegmentBytesTooSmall`] if `max_segment_bytes` is below the
    /// floor.
    pub fn new(max_segment_bytes: u64) -> Result<LogConfig, LogConfigError> {
        if max_segment_bytes < LogConfig::MIN_MAX_SEGMENT_BYTES {
            return Err(LogConfigError::MaxSegmentBytesTooSmall {
                value: max_segment_bytes,
                floor: LogConfig::MIN_MAX_SEGMENT_BYTES,
            });
        }
        Ok(LogConfig {
            max_segment_bytes,
            max_total_bytes: 0,
            max_quarantine_bytes: LogConfig::DEFAULT_MAX_QUARANTINE_BYTES,
            // The daily physical write budget is OFF by default; an operator opts in (#118).
            daily_physical_write_budget_bytes: 0,
            tindex_stride_records: LogConfig::DEFAULT_TINDEX_STRIDE_RECORDS,
            damaged_segments: DamagedSegments::default(),
            cut_at_damage: false,
            min_free_bytes: None,
        })
    }

    /// No limit makes segments smaller than this, because they would be mostly overhead.
    const MIN_ROLL_BYTES: u64 = 4096;

    /// The size at which the active segment is finished: `max_segment_bytes`, or a quarter of
    /// `max_total_bytes` if that is less.
    fn roll_bytes(&self) -> u64 {
        match self.max_total_bytes {
            0 => self.max_segment_bytes,
            limit => self
                .max_segment_bytes
                .min((limit / 4).max(LogConfig::MIN_ROLL_BYTES)),
        }
    }

    /// Sets the forensic quarantine byte budget ([`LogConfig::max_quarantine_bytes`]) and returns
    /// the updated config. `0` disables the cap (unlimited). Most callers keep the default; this is
    /// for an operator who wants a smaller forensic budget on a tiny edge disk, or none at all.
    #[must_use]
    pub fn with_max_quarantine_bytes(mut self, max_quarantine_bytes: u64) -> LogConfig {
        self.max_quarantine_bytes = max_quarantine_bytes;
        self
    }

    /// Sets the hard durable-log byte cap (`max_total_bytes`) and returns the updated config.
    /// `0` is accepted and means UNLIMITED (the cap is off). Any non-zero value opts in to the
    /// drop-new shed: an at-or-over-cap produce is rejected with [`StorageError::AtCapacity`].
    /// See [`LogConfig::max_total_bytes`] for the exact accounting and at-or-over semantics, and
    /// note (#493) that the cap counts only the framed record region — to size a real disk/RAM
    /// budget use [`Log::resident_bytes_estimate`] and the `docs/CONFIG.md` multiplier.
    #[must_use]
    pub fn with_max_total_bytes(mut self, max_total_bytes: u64) -> LogConfig {
        self.max_total_bytes = max_total_bytes;
        self
    }

    /// Sets the OPT-IN daily physical write budget ([`LogConfig::daily_physical_write_budget_bytes`])
    /// and returns the updated config. `0` (the default) disables the governor; any non-zero value
    /// opts in: once today's physical write volume reaches the budget, an append is shed with the
    /// distinct, FINAL [`StorageError::DailyWriteBudgetExceeded`] (a clean pre-write drop-new reject
    /// that no reap can relieve) rather than weakening durability, and the over-budget shed is counted
    /// by [`Log::daily_budget_sheds`].
    #[must_use]
    pub fn with_daily_physical_write_budget_bytes(mut self, budget: u64) -> LogConfig {
        self.daily_physical_write_budget_bytes = budget;
        self
    }

    /// Sets the `.tindex` density ([`LogConfig::tindex_stride_records`]) and returns the updated
    /// config. Clamped up to 1. A pure memory/latency trade over the seek-by-time accelerator; it
    /// never affects correctness, durability, or the segment `.log` bytes. Most callers keep the
    /// [`LogConfig::DEFAULT_TINDEX_STRIDE_RECORDS`] default.
    #[must_use]
    pub fn with_tindex_stride_records(mut self, stride: u32) -> LogConfig {
        self.tindex_stride_records = stride.max(1);
        self
    }

    /// Sets how much of the disk stays free ([`LogConfig::min_free_bytes`]).
    #[must_use]
    pub fn with_min_free_bytes(mut self, min_free_bytes: Option<u64>) -> LogConfig {
        self.min_free_bytes = min_free_bytes;
        self
    }

    /// Sets what opening the log does if records in its finished segments are damaged. The default is to refuse.
    #[must_use]
    pub fn with_damaged_segments(mut self, damaged_segments: DamagedSegments) -> LogConfig {
        self.damaged_segments = damaged_segments;
        self
    }
}

/// An invalid [`LogConfig`] rejected by [`LogConfig::new`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogConfigError {
    /// `max_segment_bytes` is below [`LogConfig::MIN_MAX_SEGMENT_BYTES`]: a cap so small a
    /// segment could not hold more than one record.
    MaxSegmentBytesTooSmall {
        /// The rejected value.
        value: u64,
        /// The smallest accepted value.
        floor: u64,
    },
}

impl std::fmt::Display for LogConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogConfigError::MaxSegmentBytesTooSmall { value, floor } => write!(
                f,
                "max_segment_bytes {value} is below the minimum {floor} (smaller caps make \
                 one-record segments)"
            ),
        }
    }
}

impl std::error::Error for LogConfigError {}

impl Default for LogConfig {
    fn default() -> LogConfig {
        LogConfig {
            max_segment_bytes: LogConfig::DEFAULT_MAX_SEGMENT_BYTES,
            // Unlimited durable-log byte cap by default: spill-by-default behavior is
            // unchanged, an operator opts in to the shed.
            max_total_bytes: 0,
            // A finite forensic quarantine budget by default, so a corrupt-byte copy is bounded
            // out of the box (#134).
            max_quarantine_bytes: LogConfig::DEFAULT_MAX_QUARANTINE_BYTES,
            // The daily physical write budget is OFF by default (#118): existing behavior is
            // unchanged unless an operator opts in to the flash-wear governor.
            daily_physical_write_budget_bytes: 0,
            // The safe default seek-by-time index density (#772): one anchor per 1024 records.
            tindex_stride_records: LogConfig::DEFAULT_TINDEX_STRIDE_RECORDS,
            damaged_segments: DamagedSegments::default(),
            cut_at_damage: false,
            min_free_bytes: None,
        }
    }
}

/// A record to append: the producer-supplied content. The log assigns the sequence
/// number and the log offset, and the codec derives the `HAS_KEY` flag from `key`.
#[derive(Clone, Copy, Debug)]
pub struct Append<'a> {
    /// Producer timestamp, milliseconds since the Unix epoch.
    pub timestamp_ms: u64,
    /// Record flags, excluding `HAS_KEY` (the codec derives that from `key`).
    pub flags: RecordFlags,
    /// The routing or ordering key (empty if none).
    pub key: &'a [u8],
    /// The record headers blob (empty if none).
    pub headers: &'a [u8],
    /// The record payload.
    pub payload: &'a [u8],
}

/// How [`Log::append_inner`] lays one record into the active segment: RE-ENCODE a producer-supplied
/// [`Append`] into a fresh canonical frame (the produce path), or copy a PRE-VALIDATED verbatim frame
/// the follower already CRC-checked on ingest (#820). Both share the identical cap / daily-budget /
/// roll prologue, id reservation, seek-index maintenance, and write-amplification accounting — only
/// the per-record write into the segment writer differs, so the on-disk bytes are identical either way.
#[derive(Clone, Copy)]
enum AppendSource<'a> {
    /// Re-frame the record through the codec (via [`SegmentWriter::append`] /
    /// [`SegmentWriter::append_precomputed`]). `precomputed` carries the body checksums computed OFF
    /// the single-writer actor on the producing connection thread (issue #830) when present, so the
    /// actor skips the serialized body CRC32C/xxh3 pass; `None` computes them on the append path
    /// exactly as before. Either way the on-disk frame is byte-identical.
    Encode {
        record: &'a Append<'a>,
        precomputed: Option<BodyChecksums>,
        /// The stored SUBJECT for this record (#594), or EMPTY for a plain publish. Carried
        /// alongside the record (rather than on [`Append`]) so every existing produce path is
        /// byte-for-byte unchanged and only the by-subject produce threads a non-empty value; it
        /// routes to the subject-storing codec path in `write_source`.
        subject: &'a [u8],
        /// The stored STREAM TAG for this record (#597, the shared-WAL demux key), or EMPTY for a
        /// per-stream-log / default produce. Carried like `subject` so every existing produce path is
        /// byte-for-byte unchanged and only the shared-WAL append threads a non-empty value; it routes
        /// to the tag-storing codec path in `write_source`. Mutually exclusive with `subject`.
        stream_tag: &'a [u8],
    },
    /// Copy an already-sealed, already-validated frame verbatim (via
    /// [`SegmentWriter::append_verbatim`]), skipping the redundant re-encode + re-checksum. `frame`
    /// is one complete on-disk record frame the caller decoded in place; `view` is that decode's
    /// result. The caller GUARANTEES `view.seq` equals the log's positional `next_seq`, so the copied
    /// bytes are byte-identical to what the `Encode` path would have produced (a debug assert checks it).
    Verbatim {
        frame: &'a [u8],
        view: &'a RecordView<'a>,
    },
}

impl<'a> AppendSource<'a> {
    /// Who has published the record, and as which message, if the producer numbers its messages.
    fn mark(self) -> Option<ProducerMark<'a>> {
        let (flags, headers) = match self {
            AppendSource::Encode { record, .. } => (record.flags, record.headers),
            AppendSource::Verbatim { view, .. } => (view.flags, view.headers),
        };
        let (_, _, mark) = producer_mark::split(flags, headers);
        ProducerMark::decode(mark)
    }
}

/// The three composable retention bounds the segment reaper enforces (refs #13, #80). A sealed
/// segment is eligible to delete when ANY ENABLED bound says it should be (the log is over the
/// byte bound, OR over the count bound, OR the segment is older than the age bound); each bound is
/// independently disabled by setting it to `0`, and all three at `0` is the default (retention
/// OFF, nothing reaped). Eligibility never overrides consumer-safety: the reaper still deletes
/// only whole sealed segments entirely below the protect floor, oldest first, never the active
/// segment (see [`Log::reap`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionBounds {
    /// Delete oldest sealed segments while the log's total durable RECORD bytes exceed this. `0`
    /// means UNLIMITED (the byte bound is off). This is the bound [`Log::reap_to_size`] enforces.
    pub max_bytes: u64,
    /// Delete a sealed segment whose MAXIMUM record timestamp is older than `now - max_age_ms`,
    /// i.e. EVERY record in it is older than this many milliseconds. The max (not the min) is used
    /// so a segment is deleted only once ALL its records have aged out. `0` means DISABLED. `now`
    /// comes from the log's clock seam, so the deterministic simulation drives it.
    pub max_age_ms: u64,
    /// Delete oldest sealed segments while the log's total durable RECORD COUNT exceeds this. `0`
    /// means DISABLED.
    pub max_messages: u64,
}

/// What a reap pass ([`Log::reap`] or [`Log::reap_to_size`]) reclaimed: how many whole sealed
/// segments it unlinked and the total durable RECORD bytes those segments held (the same quantity
/// [`Log::durable_record_bytes`] dropped by). Both are zero when nothing was reaped (every bound
/// is off, the log is already under them, or the oldest sealed segment is still needed by a
/// consumer).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReapOutcome {
    /// The number of whole sealed segments unlinked this pass.
    pub segments_reaped: u64,
    /// The total durable RECORD bytes those reaped segments held (each segment's
    /// `valid_end - SEGMENT_HEADER_LEN`, the same per-segment term the sealed-bytes total
    /// accumulates), so the caller can confirm `durable_record_bytes()` dropped by exactly this.
    pub bytes_reaped: u64,
}

/// What [`Log::housekeep`] has done.
#[derive(Debug, Default)]
pub struct Housekeeping {
    /// What retention has deleted, also if something failed after that.
    pub reaped: ReapOutcome,
    /// The step that failed, if one did, and why.
    pub failed: Option<(HousekeepingStep, StorageError)>,
}

/// A step of [`Log::housekeep`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HousekeepingStep {
    /// Deleting segments that are no longer needed.
    Retention,
    /// Compacting segments.
    Compaction,
}

/// How long [`Log::housekeep`] does nothing after a failure. It is called after every commit, so without a
/// pause a disk in trouble would get no rest.
pub const HOUSEKEEPING_PAUSE_NANOS: u64 = 10_000_000_000;

/// How many bytes of records a search by time takes into memory at a time. It can have to look at many.
const SEARCH_WINDOW_BYTES: usize = 256 * 1024;

/// What is left to do about segment files that are not, or no longer, part of the log.
///
/// Such a file does no harm as long as the segments are there whose messages it has too: [`Log::open`] knows
/// which ones count. Without them, it would leave a hole in the log or bring back deleted messages. So the
/// log deletes, cuts off or offloads nothing else until all of these files are gone for good.
#[derive(Debug, Default)]
struct Leftovers {
    /// The ids of these files.
    ids: Vec<u64>,
    /// Whether a crash could still undo the last deletions, because the folder has not been synced since.
    sync_owed: bool,
}

impl Leftovers {
    /// What there is to do after a start, if the files `ids` are not part of the log.
    fn from_last_run(ids: Vec<u64>) -> Leftovers {
        // The broker can have been killed right after a deletion.
        let sync_owed = true;
        Leftovers { ids, sync_owed }
    }
}

/// What a [`Log::truncate_to`] dropped: the typed, REPORTED result of a leader-epoch divergence
/// truncation (C2-I4, #599). A divergence truncation is NEVER silent — the caller surfaces this as a
/// divergence event / metric (the beat over NATS #5576, where a divergent replica returns with no
/// data and never reconciles). Distinct from a [`crate::loss::LossReport`] event (which records
/// CORRUPTION / torn-tail loss): this is an INTENTIONAL, correct reconciliation of a divergent
/// suffix against the new leader's lineage, not data corruption — so it is reported separately and
/// does not count against the I3 corruption-loss caps.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TruncateOutcome {
    /// The offset the log was truncated TO: records `[truncated_to, next_offset_before)` were
    /// dropped, records `[earliest, truncated_to)` (the common prefix) were kept untouched.
    pub truncated_to: u64,
    /// The log's `next_offset` BEFORE the truncation (so the dropped offset range is
    /// `[truncated_to, next_offset_before)`).
    pub next_offset_before: u64,
    /// How many records were dropped (`next_offset_before - truncated_to`). Zero when the target was
    /// already at the durable head (a clean no-op — the follower simply fetches forward).
    pub records_dropped: u64,
    /// The durable RECORD bytes the truncation reclaimed (the on-disk record bytes of the dropped
    /// suffix, the same per-segment term [`Log::durable_record_bytes`] is defined over).
    pub bytes_dropped: u64,
    /// How many whole segment FILES were unlinked (the dropped suffix may span several sealed
    /// segments above the truncation point).
    pub segments_dropped: u64,
}

/// An in-memory directory entry: a segment id, the log offset of its first record, and the
/// per-segment retention metadata the reaper consults without rescanning the file. Held sorted
/// by `base_offset` (which is monotonic with the id) so a read can binary search for the segment
/// that holds a given offset.
///
/// `record_count` and `max_timestamp_ms` are populated when a segment is SEALED on a roll (from
/// the active writer's running totals) and recomputed at recovery from the streaming scan, so the
/// count- and time-retention bounds are O(1) to evaluate per sealed segment.
#[derive(Clone, Copy, Debug)]
struct SegmentSlot {
    id: u64,
    base_offset: u64,
    /// How many records this segment holds. Meaningful for a SEALED segment (set on its roll or
    /// at recovery); the active segment's live count is read from the writer, so the slot's value
    /// for the active segment is `0` until it is sealed. For a COMPACTED segment this is the
    /// SURVIVOR count (sparse), NOT the covered count.
    record_count: u64,
    /// The maximum producer timestamp (milliseconds since the Unix epoch) across this segment's
    /// records, or `0` if it is empty. Tracked as the MAX (producer timestamps are not monotonic)
    /// so the age-retention reaper deletes a segment only when ALL its records are older than the
    /// bound. Meaningful for a SEALED segment, like `record_count`.
    max_timestamp_ms: u64,
    /// How many bytes the records take up in the file, which is this segment's share of
    /// `Log::sealed_record_bytes`. Meaningful for a SEALED segment, like `record_count`.
    record_bytes: u64,
    /// For a COMPACTED (v2) segment (#337): the covered range `[covered_base_offset,
    /// covered_end_offset)` of the ORIGINAL source set this segment supersedes (the SPARSE survivor
    /// offsets within are a subset of `[base_offset, covered_end_offset)`). `None` for an ordinary
    /// segment, whose actual range is the dense `[base_offset, base_offset + record_count)`. A read
    /// against a compacted slot routes through the v2 scan and skips absent offsets.
    compacted_covered: Option<CompactedCover>,
}

/// The covered offset/sequence span a COMPACTED segment declares in its v2 metadata block (#337):
/// the source set's true range, used by recovery to abut the chain and to identify a superseded
/// original. A compacted segment's records are sparse WITHIN this range.
// The `covered_` prefix mirrors the on-disk v2 block field names (CONTRACTS.md) on purpose, so the
// struct reads 1:1 against the byte layout; the shared prefix is intentional, not noise.
#[allow(clippy::struct_field_names)]
#[derive(Clone, Copy, Debug)]
struct CompactedCover {
    covered_base_offset: u64,
    covered_end_offset: u64,
    covered_base_seq: u64,
    covered_end_seq: u64,
}

impl SegmentSlot {
    /// The lowest covered offset of this segment: for a COMPACTED segment its true
    /// `covered_base_offset` (which may be BELOW the lowest survivor's `base_offset`), for an
    /// ordinary segment `base_offset`. Used by the read path and the reaper so a compacted hole's
    /// offsets resolve to the segment that supersedes them.
    fn covered_base_offset(&self) -> u64 {
        match self.compacted_covered {
            Some(c) => c.covered_base_offset,
            None => self.base_offset,
        }
    }
}

/// What compaction-aware recovery (#337) has made of the segment files in a directory.
struct ReconciledSegments {
    /// The ordinary segments that are part of the log.
    ordinaries: Vec<OrdinaryCandidate>,
    /// The compacted segments that are part of the log.
    compacteds: Vec<CompactedCandidate>,
    /// What compacted segments would have contributed that are damaged (#836).
    corrupt_losses: Vec<LossEvent>,
    /// All other files.
    leftovers: Leftovers,
}

/// One ORDINARY (v1) segment discovered during compaction-aware recovery (#337), used to reconcile against
/// the compacted segments and then build the chain.
struct OrdinaryCandidate {
    id: u64,
    scan: RecoveryScan,
}

impl OrdinaryCandidate {
    fn base_offset(&self) -> u64 {
        self.scan.header.base_offset.get()
    }

    fn end_offset(&self) -> u64 {
        self.base_offset().saturating_add(self.scan.record_count)
    }
}

/// One COMPACTED (v2) segment discovered during compaction-aware recovery (#337): its survivor
/// facts plus the covered source range from its v2 metadata block, used to supersede the originals
/// it replaced and to abut the chain by covered range.
struct CompactedCandidate {
    id: u64,
    record_count: u64,
    max_timestamp_ms: u64,
    cover: CompactedCover,
    valid_end: u64,
}

/// The validated segment chain `Log::recover` rebuilds from a streaming scan of every segment:
/// the in-memory slots (with their per-segment retention metadata), the running totals the live
/// log tracks (durable record bytes and count), the next base offset and sequence past the prefix,
/// and the highest segment's scan (the active segment, unless a seal-only crash rolls it forward).
pub(crate) struct RecoveredChain {
    slots: Vec<SegmentSlot>,
    pub(crate) next_base_offset: u64,
    next_base_seq: u64,
    /// Total durable record-region bytes across the recovered prefix, for the I3 global loss cap.
    durable_bytes: u64,
    /// Total durable record COUNT across the recovered prefix: the running count-retention total.
    total_record_count: u64,
    /// The segments before the highest one that have damaged records or a damaged footer.
    pub(crate) flawed: Vec<RecoveryScan>,
    /// The highest segment's recovery scan (always present: `recover` is only called non-empty).
    pub(crate) highest: RecoveryScan,
}

impl RecoveredChain {
    /// The offset at which the oldest segment starts.
    pub(crate) fn earliest_offset(&self) -> u64 {
        self.slots.first().map_or(0, |slot| slot.base_offset)
    }
}

/// The RESIDENT, in-memory `offset -> byte position` seek index for ONE open DENSE (v1) segment
/// (#483, sparsified by #537). It lets [`Log::read_from`] SEEK to a record's frame in near-O(1)
/// (an anchor lookup plus a bounded forward scan) instead of rescanning the segment from its base on
/// every delivery (the consume hot path reads `read_from(off, 1)` per record, so the old scan made
/// each delivery O(records-per-segment)).
///
/// `anchors[i] = (offset_i, byte_pos_i)` is a SPARSE anchor: the frame START byte position of the
/// record at log offset `offset_i`, ascending by offset. The index is SPARSE — Kafka's `.index`
/// design (#537) — holding ONE anchor per [`SEGMENT_INDEX_STRIDE_BYTES`] bytes of frame data rather
/// than one per record, so its RAM is `O(region_bytes / stride)` REGARDLESS of how many small
/// records the segment packs. The pre-#537 DENSE index held one `u64` per record: a fully-packed
/// 8 MiB edge segment of 36-byte frames is ~233k records = ~1.86 MiB of index, UNACCOUNTED in the
/// RAM budget and scaling with the record count and the read working set (replay/follower reads pin
/// many sealed segments resident). The sparse index is a small bounded constant (~32 KiB for that
/// same 8 MiB segment at a 4 KiB stride), so a slow/replaying consumer's resident footprint stays
/// inside the tiny-profile budget (see `docs/RAM_BUDGET.md`).
///
/// A read SEEKS to [`SegmentIndex::seek_anchor`]'s anchor at or before the target offset and scans
/// FORWARD at most `stride` bytes (a bounded frame count) to reach the exact record, so the consume
/// locate is O(stride) — a small constant — instead of the pre-#483 O(records-per-segment) full
/// rescan. `base_offset` is the segment's lowest offset (always anchored, so any in-range offset has
/// an anchor at or before it). `valid_end` is the byte offset at which the durable record region
/// ends (a sealed segment's footer start, or the active segment's torn-free prefix end), so a
/// seek-and-read-forward never reads past the valid prefix into a torn tail.
///
/// RESIDENT-ONLY by design: built once when a segment is first consulted on the read path (or seeded
/// from the active segment as it appends), kept while the segment is open, and DROPPED the instant
/// the segment is retired (reaped, force-reaped, or superseded by compaction) so a recycled slot can
/// never seek with a stale index, and so RAM is bounded to the working set of segments actually
/// being read. It is NEVER persisted: a reopen rebuilds it from the durable frames.
///
/// COMPACTED (v2, sparse) segments are NOT indexed here: their survivors are sparse and the read
/// path already routes them through the v2 scan, which this change leaves untouched.
#[derive(Clone, Debug)]
struct SegmentIndex {
    /// The lowest log offset this segment holds (the segment's `base_offset`): always the first
    /// anchor's offset, so any in-range offset resolves to an anchor at or before it.
    base_offset: u64,
    /// The SPARSE `(offset, frame START byte position)` anchors, ascending by offset: one per
    /// `stride` bytes of frame data, NOT one per record (#537), and one for each record that is as long.
    anchors: Vec<(u64, u64)>,
    /// How many records this index covers: the covered offset range is `[base_offset, base_offset +
    /// record_count)`. Tracked separately from `anchors.len()` because the index is SPARSE (far
    /// fewer anchors than records).
    record_count: u64,
    /// The byte offset at which the valid record region ends: the read-forward upper bound, so a
    /// seek never materializes a frame from beyond the durable prefix (a torn tail or a footer). For
    /// the active segment this tracks the appended prefix (`write_pos`), which may include the
    /// writer's not-yet-flushed PENDING bytes; reads are bounded by `flushed_end` (below), never this.
    valid_end: u64,
    /// The byte offset at which the FLUSHED (in-file) prefix ends: the safe read-forward upper bound
    /// for the ACTIVE segment, since appended-but-pending bytes are not yet in the file (#452, #537).
    /// Set to `valid_end` whenever the log raises the visible head (`sync`/`flush_no_sync`, which
    /// flush pending to the file first), so every record below `flushed_offset` is guaranteed in the
    /// file up to here. For a SEALED segment this equals `valid_end` (the whole region is durable).
    flushed_end: u64,
    /// The damaged records found in this segment so far, in offset order. No anchor lies inside such a
    /// range, but there is one at the record behind it.
    damaged: Vec<DamagedRange>,
}

impl SegmentIndex {
    /// The index of a segment whose records are all in the file, `record_count` of them up to `valid_end`.
    fn new(
        base_offset: u64,
        record_count: u64,
        valid_end: u64,
        anchors: Vec<Position>,
    ) -> SegmentIndex {
        SegmentIndex {
            base_offset,
            anchors,
            record_count,
            valid_end,
            flushed_end: valid_end,
            damaged: Vec::new(),
        }
    }

    /// The index of an unsealed segment that has just been scanned.
    fn from_scan(scan: &RecoveryScan) -> SegmentIndex {
        SegmentIndex::new(
            scan.header.base_offset.get(),
            scan.record_count,
            scan.valid_end,
            scan.anchors.clone(),
        )
    }

    /// Takes in the record appended at `offset`, whose frame starts at `pos` and is `len` bytes long.
    fn append(&mut self, offset: u64, pos: u64, len: u64) {
        debug_assert_eq!(self.covered_end(), offset, "the index covers every record");
        add_anchor(&mut self.anchors, (offset, pos), len);
        self.record_count = self.record_count.saturating_add(1);
        self.valid_end = pos.saturating_add(len);
    }

    /// The damaged range that `offset` lies in, or else the next one behind it.
    fn damage_from(&self, offset: u64) -> Option<DamagedRange> {
        let next = self.damaged.partition_point(|range| range.to <= offset);
        self.damaged.get(next).copied()
    }

    /// The SEEK target for log offset `offset`: the `(anchor offset, anchor byte position)` of the
    /// nearest anchor AT OR BEFORE `offset`, so the caller seeks to the anchor byte position, reads
    /// forward, and skips the (at most `stride`-bytes' worth of) records before `offset`. Without one, the
    /// segment's first record.
    fn seek_anchor(&self, offset: u64) -> Position {
        // The anchors ascend by offset; find the last one whose offset is <= `offset`.
        let idx = self
            .anchors
            .partition_point(|&(anchor_off, _)| anchor_off <= offset);
        idx.checked_sub(1)
            .and_then(|i| self.anchors.get(i))
            .copied()
            .unwrap_or((self.base_offset, SEGMENT_HEADER_LEN as u64))
    }

    /// The first log offset this index does NOT yet cover (`base_offset + record_count`): the offset
    /// the next appended record to the active segment will carry.
    fn covered_end(&self) -> u64 {
        self.base_offset.saturating_add(self.record_count)
    }
}

/// The RESIDENT, in-memory SPARSE seek index for ONE open COMPACTED (v2) segment (#481). It is the
/// compacted analogue of [`SegmentIndex`]: where the dense index keys a contiguous offset run by
/// array position, a compacted segment's survivors are SPARSE (compaction leaves holes: an offset
/// may be absent, #337), so this index holds an explicit `(offset, byte position)` entry per
/// survivor, sorted ascending by offset. It lets [`Log::read_from`] SEEK to the first survivor at or
/// above a requested `start` via a binary search and read forward up to `max` records, instead of
/// re-reading the WHOLE survivor region into a `Vec` and decoding EVERY survivor on every poll (the
/// pre-#481 behavior, which made a slow/replaying consumer — the one that reads compacted segments
/// most — pay O(survivors) + a whole-region alloc per delivery).
///
/// `entries[i] = (offset_i, byte_pos_i)` where `byte_pos_i` is the file byte offset of survivor
/// `offset_i`'s frame; `valid_end` is the byte offset at which the survivor region ends (the footer
/// start), the read-forward upper bound so a seek never decodes the trailing footer/compaction
/// block as a record. A requested offset that falls in a compaction HOLE resolves (by the binary
/// search) to the NEXT present survivor, so the read advances over the gap exactly as the full scan
/// did — absent offsets simply have no entry.
///
/// RESIDENT-ONLY, identical lifecycle to the dense index: built once when the compacted segment is
/// first consulted on the read path, kept while it is open, and DROPPED the instant the segment is
/// retired (reaped, force-reaped, or — never, for a compacted segment, since it is itself the
/// compaction product — superseded) by the SAME [`Log::evict_segment_index`] that drops a dense
/// index, so a recycled slot can never seek with a stale index and RAM stays bounded to the working
/// set. NEVER persisted: a reopen rebuilds it from the durable frames.
#[derive(Clone, Debug)]
struct CompactedIndex {
    /// Each survivor's `(original sparse log offset, frame START byte position)`, ascending by
    /// offset. Sparse: there is NO entry for a compacted-away (hole) offset.
    entries: Vec<(u64, u64)>,
    /// The byte offset at which the survivor record region ends (the footer start): the
    /// read-forward upper bound, so a seek never materializes the trailing footer/compaction block.
    valid_end: u64,
    /// The damaged survivors found so far.
    damaged: Vec<DamagedRange>,
}

/// A shared, resident sparse `.tindex` anchor list (#772): the ascending `(offset, exclusive
/// prefix-max timestamp)` anchors for ONE sealed segment, behind an `Arc` so a `&self` seek clones it
/// out of the resident cache and scans without holding the `RefCell` borrow.
type ResidentTimeIndex = std::sync::Arc<Vec<(u64, u64)>>;

/// The default number of opened SEALED-segment readers the through-actor `Log` keeps resident (#808).
/// Each entry is one fd + a validated header; the cache is FIFO-bounded so a retention-off cold full
/// scan opens-and-reuses a working set instead of leaking one fd per sealed segment. 256 sits well under
/// a typical 1024 `RLIMIT_NOFILE`, leaving room for the active writer fd plus sockets.
const DEFAULT_SEALED_READER_CACHE_CAP: usize = 256;

/// A small FIFO-bounded cache of opened [`SegmentReader`]s keyed by SEALED segment id (#808), used by the
/// through-actor `Log` read path so a repeated `read_from` over a hot sealed segment does ONE
/// open+fstat+header-CRC, not one per read. The active (growing) segment is NEVER cached. Interior
/// mutability (the read path is `&self`), single-writer / never aliased across threads — the same
/// rationale as `segment_indexes`. Holds only derived data: dropping or rebuilding an entry changes
/// nothing a reader observes (same bytes, same per-record CRC), it only re-pays the open. Entries are
/// evicted at segment retirement via [`Log::evict_segment_index`]; segment ids are never recycled
/// (ADR 0002), so a cached fd can never alias a different physical segment.
struct SealedReaderCache<F: Filesystem> {
    readers: std::cell::RefCell<std::collections::HashMap<u64, KeptReader<F::File>>>,
    /// Insertion order of the resident ids, so the cache sheds the OLDEST opened reader when it hits its
    /// cap, or when all logs together keep too many ([`crate::open_segments`]). This is a bound on resident
    /// fds, not a correctness device (any victim is safe to re-open).
    fifo: std::cell::RefCell<std::collections::VecDeque<u64>>,
    cap: usize,
}

/// A reader that stays open, and the permission for that. The only one of a log needs none.
type KeptReader<File> = (std::sync::Arc<SegmentReader<File>>, Option<Permit>);

impl<F: Filesystem> SealedReaderCache<F> {
    fn new(cap: usize) -> SealedReaderCache<F> {
        SealedReaderCache {
            readers: std::cell::RefCell::new(std::collections::HashMap::new()),
            fifo: std::cell::RefCell::new(std::collections::VecDeque::new()),
            cap,
        }
    }

    fn get(&self, id: u64) -> Option<std::sync::Arc<SegmentReader<F::File>>> {
        let readers = self.readers.borrow();
        readers.get(&id).map(|(reader, _)| reader.clone())
    }

    /// Keeps `reader` open, and closes the oldest ones if there are too many. If the other logs keep a lot open, this
    /// can be the only one, but there is always that one: a consumer reads the same segment many times.
    fn insert(&self, id: u64, reader: std::sync::Arc<SegmentReader<F::File>>) {
        let mut readers = self.readers.borrow_mut();
        if readers.contains_key(&id) {
            return;
        }
        let mut fifo = self.fifo.borrow_mut();
        let permit = loop {
            if fifo.is_empty() {
                break Permit::take();
            }
            if fifo.len() < self.cap {
                if let Some(permit) = Permit::take() {
                    break Some(permit);
                }
            }
            if let Some(oldest) = fifo.pop_front() {
                readers.remove(&oldest);
            }
        };
        fifo.push_back(id);
        readers.insert(id, (reader, permit));
    }

    fn evict(&self, id: u64) {
        if self.readers.borrow_mut().remove(&id).is_some() {
            self.fifo.borrow_mut().retain(|&x| x != id);
        }
    }
}

impl<F: Filesystem> std::fmt::Debug for SealedReaderCache<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedReaderCache")
            .field("resident", &self.readers.borrow().len())
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

/// A single durable, ordered log backed by one data directory of segment files.
///
/// The at-rest AEAD encryption context threaded LIVE through a [`Log`] (#780 phase 2). It bundles the
/// write-side [`SegmentCrypto`](crate::crypto::SegmentCrypto) — a configured key means NEW active
/// segments are created encrypted and every append (including after a crash/resume) AEAD-encrypts in
/// place — and the read-side [`KeyRing`](crate::crypto::KeyRing) for decrypt-on-read and recovery of an
/// encrypted broker.
///
/// It is ALWAYS a field of [`Log`] (a zero-sized, `None`-equivalent value in a build without the
/// `encryption` feature, and the DEFAULT everywhere no key is configured), so the plaintext behavior is
/// byte-for-byte unchanged: [`Log::open`] threads [`AtRestCrypto::default`], and only the opt-in
/// [`Log::open_encrypted`] populates it. Riding on the `Log` (rather than only on the `Copy`
/// `LogConfig`) is deliberate and safety-critical: every segment create / resume / read site inside the
/// log is a `self`-method, so once the log carries the context, no code path can construct a segment
/// that has the log's config but NOT its crypto — the structural guard against a resume-without-crypto
/// plaintext leak.
#[derive(Clone, Default, Debug)]
pub struct AtRestCrypto {
    /// The write-side context. When `Some`, a new active segment is created via
    /// [`SegmentWriter::create_encrypted`] and every append AEAD-encrypts under the deterministic
    /// `segment_id || record_ordinal` nonce; `None` is today's plaintext write path.
    #[cfg(feature = "encryption")]
    crypto: Option<Arc<crate::crypto::SegmentCrypto>>,
    /// The read-side key ring. When `Some`, an encrypted segment is read via
    /// [`SegmentReader::open_with_keyring`] + `scan_decrypted` (decrypt-on-read); a missing key / tag
    /// mismatch is the reported [`StorageError::Decrypt`] class, never a crash or garbage.
    #[cfg(feature = "encryption")]
    keyring: Option<Arc<crate::crypto::KeyRing>>,
}

impl AtRestCrypto {
    /// Builds the at-rest context from a write key (`crypto`, `Some` => new segments encrypt) and a
    /// read key ring (`keyring`, `Some` => encrypted segments decrypt on read). Behind the `encryption`
    /// feature; the plaintext path uses [`AtRestCrypto::default`].
    #[cfg(feature = "encryption")]
    #[must_use]
    pub fn new(
        crypto: Option<Arc<crate::crypto::SegmentCrypto>>,
        keyring: Option<Arc<crate::crypto::KeyRing>>,
    ) -> AtRestCrypto {
        AtRestCrypto { crypto, keyring }
    }

    /// What it takes to open the log in `fs` without its key, only to delete all messages. The next segment gets the
    /// name of the key that the newest one has, but nothing is ever encrypted with this one.
    #[cfg(feature = "encryption")]
    fn to_purge<F: Filesystem>(fs: &F) -> Result<AtRestCrypto, StorageError> {
        use crate::crypto::{AeadKey, AeadSuite, SegmentCrypto, KEY_LEN};

        for id in segment_ids(fs)?.into_iter().rev() {
            // A crash can have left the newest one without a header.
            let Ok(segment) = SegmentReader::open(fs.open(&segment_file_name(id))?) else {
                continue;
            };
            let crypto = segment.encrypted_with().and_then(|(suite, key_id)| {
                let key = AeadKey::from_bytes([0; KEY_LEN]);
                Some(SegmentCrypto::new(AeadSuite::from_id(suite)?, key_id, key))
            });
            return Ok(AtRestCrypto::new(crypto.map(Arc::new), None));
        }
        Ok(AtRestCrypto::default())
    }

    /// Whether an at-rest WRITE key is configured, so new segments are created encrypted and appends
    /// encrypt. Always `false` in a build without the `encryption` feature.
    #[must_use]
    #[allow(clippy::unused_self)] // uses `self` only under the `encryption` feature
    fn writes_encrypted(&self) -> bool {
        #[cfg(feature = "encryption")]
        {
            self.crypto.is_some()
        }
        #[cfg(not(feature = "encryption"))]
        {
            false
        }
    }

    /// Whether a read key ring is loaded (so an encrypted segment can be decrypted on read). Always
    /// `false` without the `encryption` feature.
    #[must_use]
    #[allow(clippy::unused_self)] // uses `self` only under the `encryption` feature
    fn reads_encrypted(&self) -> bool {
        #[cfg(feature = "encryption")]
        {
            self.keyring.is_some()
        }
        #[cfg(not(feature = "encryption"))]
        {
            false
        }
    }

    /// Whether this context participates in at-rest encryption at all (a write key and/or a read ring):
    /// its segments are ciphertext, so reads route through the decrypt path and the zero-copy raw plane
    /// is refused. Always `false` without the `encryption` feature. Public so the engine (#780 phase 3)
    /// can fail-closed the deferred paths (shared-WAL, dead-letter, txn) when a key is configured,
    /// without naming the feature-gated crypto types.
    #[must_use]
    pub fn is_encrypted(&self) -> bool {
        self.writes_encrypted() || self.reads_encrypted()
    }
}

/// One active segment receives appends; sealed predecessors hold the older records.
/// Offsets and sequence numbers are monotonic and never reused. The log is
/// single-writer: one owner appends. The concurrent append actor and lock-free readers
/// are layered on later.
#[derive(Debug)]
pub struct Log<F: Filesystem, C: Clock> {
    fs: F,
    clock: C,
    config: LogConfig,
    /// The LIVE at-rest AEAD encryption context (#780 phase 2): the write key that encrypts new/resumed
    /// active segments and the read ring that decrypts on read. [`AtRestCrypto::default`] (no key) is
    /// the plaintext default, byte-for-byte unchanged. Always present so every internal segment
    /// create/resume/read site consults it — the structural no-plaintext-leak guard.
    at_rest: AtRestCrypto,
    /// The producers that number their messages, if the log keeps track of them ([`Log::track_producers`]).
    producers: Option<Box<Producers>>,
    /// The active segment writer. `None` only after a fatal error froze the writer.
    active: Option<SegmentWriter<F::File>>,
    active_id: u64,
    next_offset: Offset,
    next_seq: Seq,
    /// The read-visibility (flushed) high-water mark: reads are bounded by this, so a reader
    /// never observes a record at or beyond it. Under the default `sync` level it equals
    /// `synced_offset` (every visible record is also durable, I2); under a relaxed level it may
    /// run AHEAD of `synced_offset` by the unsynced window (a `flush_no_sync` raises this without
    /// the covering fsync).
    flushed_offset: Offset,
    /// The DURABLE high-water mark: the first offset NOT yet covered by a returned `fdatasync`
    /// (#341, #379). Advanced only by a real durability barrier: [`Log::sync`], a roll's seal (which
    /// fsyncs every record in the sealed segment), and recovery (everything recovered is durable).
    /// A `flush_no_sync` does NOT advance it, so under a relaxed level the records in
    /// `[synced_offset, flushed_offset)` are exactly the acked-but-not-durable tail a power loss
    /// would revert. Equal to `flushed_offset` whenever the writer is fully synced. Exposed by
    /// [`Log::synced_offset`] for the engine's worst-case-loss accounting.
    synced_offset: Offset,
    /// Every segment in the log, sorted by base offset, for offset-to-segment lookup.
    segments: Vec<SegmentSlot>,
    /// Total durable RECORD bytes (per segment, `write_pos - SEGMENT_HEADER_LEN`) across every
    /// SEALED predecessor, the same quantity recovery sums as `durable_bytes`. The live total
    /// is this plus the active segment's record bytes; tracking it here keeps the durable-log
    /// byte cap check O(1) per append instead of an O(segments) scan. Updated on each roll.
    sealed_record_bytes: u64,
    /// Total durable RECORD COUNT across EVERY segment (sealed predecessors plus the active one),
    /// maintained the way `sealed_record_bytes` is but covering the active segment too:
    /// initialized at recovery, incremented on each append, and decremented by a reaped segment's
    /// count on a reap. Keeps the count-retention bound O(1) to check instead of an O(segments)
    /// scan. Exposed by [`Log::durable_record_count`].
    total_record_count: u64,
    /// Bytes dropped from a torn or unsynced active-segment tail at recovery: the silent
    /// loss that recovery truncates to reach the last intact record. Bounded at one past the
    /// tail's last NON-ZERO byte (`crate::io::last_nonzero_end`): the never-written zeros of a
    /// preallocated logical extension past that bound are truncated too but were never data, so
    /// they are not counted. Zero for a fresh log, a clean recovery, or an all-zero tail.
    recovered_truncated_bytes: u64,
    /// The structured, versioned report of what recovery dropped (#120): the same loss as
    /// `recovered_truncated_bytes`, but as per-segment events carrying the byte span and the
    /// reason. Empty for a fresh log or a clean recovery.
    loss_report: LossReport,
    /// Where the log goes on behind the last loss that recovery found. See [`Log::loss_end`].
    loss_end: Option<Offset>,
    /// Why the writer froze, once it has.
    freeze_reason: Option<String>,
    /// The PERSISTED on-disk footprint of the forensic quarantine store (#134, #315): the total
    /// bytes of the corruption-skip blobs `quarantine/` currently holds, seeded at open from a
    /// one-time read-only scan of the durable blobs (so it SURVIVES a restart and reflects real disk
    /// pressure even when this recovery had no new corruption skip) and advanced by any new capture
    /// this recovery makes. Zero only when the quarantine dir is absent, empty, or unreadable.
    /// Best-effort: the scan and any capture are read-only/forensic and never fail the open, so a
    /// quarantine error leaves this at most stale, never blocking recovery. Exposed for the
    /// `ironbus_quarantine_bytes` gauge.
    quarantined_bytes: u64,
    /// The total LOGICAL bytes this log instance has appended since it was opened (#118): the sum of
    /// each appended record's user payload (key + headers + payload), EXCLUDING all framing. The
    /// numerator-free denominator of the flash write-amplification ratio: "the bytes the application
    /// asked us to store". Process-lifetime monotonic (it counts every append this run, never
    /// decremented by a reap), so it pairs with [`Log::physical_bytes_written`] to give a stable
    /// write-amp ratio. Seeded to `0` on open (a fresh run starts the amplification window fresh);
    /// it is an observability rate signal, not a durable total. Saturating. Exposed for the
    /// `ironbus_logical_bytes_written` counter.
    logical_bytes_written: u64,
    /// The total PHYSICAL bytes this log instance has actually appended to segment files since it
    /// was opened (#118): every record FRAME (header + body + trailer, the encoded length the
    /// segment writer advanced its write position by), PLUS every segment HEADER stamped on a
    /// `start_segment` and every segment FOOTER written on a `seal`. This is the real on-disk write
    /// volume an SSD/eMMC wear model cares about, so `physical / logical` is the flash
    /// write-amplification ratio. Process-lifetime monotonic (a reap frees disk but does not un-write
    /// the bytes a wear counter already charged), so it never decreases even as retention reclaims
    /// segments. Seeded to `0` on open. Saturating. Exposed for the `ironbus_physical_bytes_written`
    /// counter and the derived `ironbus_write_amp_ratio` gauge.
    physical_bytes_written: u64,
    /// The physical bytes written SO FAR on the current UTC day (#118): the daily-write-budget
    /// accumulator. Charged the same encoded-frame / segment-header / segment-footer volume as
    /// `physical_bytes_written`, but RESET to zero at each UTC day boundary so the budget refreshes
    /// daily. Exposed for the `ironbus_physical_bytes_written_today` gauge. Always tracked (cheap),
    /// even when no budget is configured, so the accounting is visible without enabling the shed.
    physical_bytes_written_today: u64,
    /// The UTC day index (`now_unix_millis / 86_400_000`) the `physical_bytes_written_today` total
    /// belongs to (#118). When an append observes a different day on the clock seam, the today-total
    /// is rolled over to zero before the new write is charged, so the daily budget is measured per
    /// UTC day against the deterministic clock seam (no background timer).
    physical_write_today_day: u64,
    /// The count of appends SHED because the daily physical write budget was reached (#118): the
    /// over-budget signal an operator alerts on, distinct from the byte-cap `produce_rejected` (this
    /// is the flash-wear governor firing, not a disk-full shed). Process-lifetime monotonic, never
    /// reset on a day rollover. Exposed for the `ironbus_daily_write_budget_sheds_total` counter.
    daily_budget_sheds: u64,
    /// The UNSYNCED record-byte exposure (#341, #379): the logical record bytes (key + headers +
    /// payload, no framing) appended since the last real durability barrier (`sync` or a roll's seal).
    /// Accumulated on each [`Log::append`] and RESET to zero by [`Log::sync`] and [`Log::roll`] (the
    /// barriers that make the unsynced records durable). It is `0` whenever the writer is fully synced
    /// (so always `0` under the default `sync` level). Under a relaxed level it is the live
    /// bytes-at-risk a power cut would lose, the `interval` byte-trigger input and the engine's
    /// loss-exposure gauge. Saturating; a `flush_no_sync` does NOT reset it (those records are visible
    /// but not yet durable). Exposed by [`Log::unsynced_bytes`].
    unsynced_record_bytes: u64,
    /// The RESIDENT, per-OPEN-segment `offset -> byte position` seek index keyed by segment id
    /// (#483): the cache that turns [`Log::read_from`] from an O(records-per-segment) base rescan
    /// into an O(1) seek-and-read-forward on the consume hot path. A DENSE (v1) segment's entry is
    /// built lazily the first time the read path consults it (or seeded for the active segment),
    /// EXTENDED in lockstep as the active segment appends, and EVICTED the instant the segment is
    /// retired (reap, force-reap, compaction install) so a recycled segment id never seeks with a
    /// stale index. Resident-only: never persisted (a reopen rebuilds it) and bounded to the
    /// working set of open segments, not a permanent dense vector for every cold sealed segment.
    /// COMPACTED (v2, sparse) segments are absent here (they keep the v2 scan read path).
    ///
    /// Interior mutability: a `read_from(&self)` lazily builds and caches an entry, so the cache
    /// sits behind a `RefCell`. The log is single-writer with no shared reader yet (the doc on
    /// [`Log`] notes the lock-free readers are layered later), so the cell is never aliased across
    /// threads; when the concurrent read path lands it replaces this with the appropriate shared
    /// structure. The cell holds only derived data: dropping or rebuilding it changes nothing a
    /// reader observes (same records, same CRC validation), it only re-pays the build cost.
    segment_indexes: std::cell::RefCell<std::collections::HashMap<u64, SegmentIndex>>,
    /// The RESIDENT, per-OPEN-COMPACTED-segment SPARSE seek index keyed by segment id (#481): the
    /// compacted analogue of `segment_indexes`. It turns [`Log::read_from`]'s compacted branch from
    /// an O(survivors) whole-region re-read-and-decode on every poll into a binary-search SEEK to the
    /// first survivor at or above `start` plus an O(`max`) read-forward. Built lazily the first time
    /// the read path reads a compacted slot, and EVICTED by the SAME [`Log::evict_segment_index`]
    /// retirement path (reap, force-reap, compaction install) that drops a dense index, so a stale
    /// sparse index can never outlive its segment. Resident-only: never persisted (a reopen rebuilds
    /// it) and bounded to the working set of open compacted segments. DENSE (v1) segments are absent
    /// here (they use `segment_indexes`); the two maps never hold the same id.
    ///
    /// Same interior-mutability rationale as `segment_indexes`: a `read_from(&self)` lazily builds
    /// and caches an entry behind a `RefCell`, holding only derived data (dropping or rebuilding it
    /// changes nothing a reader observes — same survivors, same CRC validation).
    compacted_indexes: std::cell::RefCell<std::collections::HashMap<u64, CompactedIndex>>,
    /// The RESIDENT, per-OPEN-SEALED-segment SPARSE timestamp -> offset anchors keyed by segment id
    /// (#772): the parsed `.tindex` sidecar (or, when it is missing/torn/corrupt, the anchors
    /// rebuilt from a segment scan), cached so a repeated seek-by-time over a hot sealed segment
    /// loads once. Each value is the ascending `(offset, exclusive prefix-max timestamp)` anchor list
    /// (see [`crate::tindex`]). Built lazily the first time a time seek consults the segment, and
    /// EVICTED by the same [`Log::evict_segment_index`] retirement path that drops the offset index,
    /// so a stale time index can never outlive its segment. Resident-only, derived data: dropping or
    /// rebuilding it changes nothing a seek resolves (the on-disk `.tindex` and the segment frames
    /// are the source of truth). An `Arc` so a `&self` seek can clone it out from behind the cell and
    /// scan without holding the borrow.
    time_indexes: std::cell::RefCell<std::collections::HashMap<u64, ResidentTimeIndex>>,
    /// The ACTIVE (unsealed) segment's accumulating sparse time anchors (#772): the same
    /// `(offset, exclusive prefix-max timestamp)` anchors [`crate::tindex::build_anchors`] would
    /// produce, extended in lockstep as the active segment appends (like `segment_indexes`), so a
    /// seek-by-time into the ACTIVE segment bounds its forward scan without scanning from the base.
    /// In-memory ONLY (never written on seal — a sealed segment's `.tindex` is built lazily on the
    /// first seek); reset for each new active segment by `install_started_segment`.
    active_time_anchors: Vec<(u64, u64)>,
    /// The base offset of the active segment `active_time_anchors` covers (its first anchor's offset).
    active_time_anchor_base: u64,
    /// Whether `active_time_anchors` covers the active segment FROM ITS BASE. `false` after a
    /// recovery `resume` or a truncation (whose pre-existing prefix anchors were not reconstructed),
    /// so an active-segment seek scans the whole readable range rather than trusting a partial anchor
    /// set. `true` for a freshly started segment, the steady-state case.
    active_time_anchors_complete: bool,
    /// The resident, FIFO-bounded cache of OPENED sealed-segment readers (#808): the through-actor read
    /// path (e.g. the Tier-W per-record poll, which reads `read_from(off, 1)` per delivered message)
    /// reuses one opened `SegmentReader` per sealed segment instead of re-opening (open+fstat+header-CRC)
    /// on every read. The active segment is never cached (it grows); evicted in lockstep with the seek
    /// index by [`Log::evict_segment_index`] at retirement.
    sealed_readers: SealedReaderCache<F>,
    /// The lock-free, off-actor consume READ plane (#539): the shared atomic flushed frontier plus
    /// the arc-swapped immutable snapshot of the SEALED segments + their seek anchors, which any
    /// number of reader threads observe with NO lock and NO append-actor round-trip. The single
    /// writer (this `Log`, owned by the append actor) PUBLISHES to it: the new flushed frontier
    /// after every `sync`/`flush_no_sync`/`roll`, and a fresh sealed snapshot when a roll seals a
    /// segment or a reap retires one.
    ///
    /// Built LAZILY on the first [`Log::read_plane`] (which needs `F: Clone` to put the filesystem
    /// handle behind an `Arc` for cross-thread readers), and cached behind a `RefCell` so the
    /// `&self` build and the `&mut self` publish hooks can both reach it. `None` until a consumer
    /// first asks for the plane — a single-writer log that is never read off-actor (e.g. the
    /// `FaultFs`-backed durability tests, whose `F` is not `Clone`) never builds it and pays
    /// nothing. The cell holds only derived state: the snapshot is rebuilt from `self.segments`, so
    /// dropping or rebuilding it changes nothing a reader observes.
    read_plane: std::cell::RefCell<Option<ReadPlane<F>>>,
    /// A roll that SEALED the predecessor but could not yet CREATE the next active segment, because
    /// that hit a transient resource fault (EMFILE from fd exhaustion, a full disk, EINTR) at the roll
    /// boundary (#867), or when the log was opened. The seal is durable, so no data is lost;
    /// the next write retries the deferred creation via [`ensure_writable`](Log::ensure_writable), so
    /// a recoverable fault no longer permanently freezes the writer. `None` in steady state: the next
    /// successful create clears it. While it is `Some`, `active` is `None` but the writer is RESUMABLE,
    /// not frozen.
    pending_roll: Option<PendingRoll>,
    /// The durable per-log COLD-SEGMENT MANIFEST (#643, tiered storage): the record of which sealed
    /// segments have been offloaded to the [`ColdStore`] and are now REMOTE (their local file may be
    /// absent), plus the metadata a recovery/read needs. `None` until the first offload creates
    /// `cold-manifest.ckpt`, OR — after a restart of a log that DID offload — opened at [`Log::open`]
    /// from the existing file so recovery treats an offloaded segment as PRESENT, not a torn gap. A
    /// log that never offloads has this `None` and a byte-for-byte unchanged data directory.
    cold_manifest: Option<ColdManifest<F::File>>,
    /// The [`ColdStore`] backend used to upload (offload), fetch (restore-on-read), and delete
    /// (reap) remote segments (#643). Injected post-open via [`Log::set_cold_store`] (the engine
    /// constructs a per-log-rooted backend), mirroring how compaction config is applied post-open.
    /// `None` disables offload and makes a read of an already-offloaded segment fail closed with
    /// [`StorageError::ColdStoreUnavailable`] until the operator re-attaches the backend.
    cold_store: Option<Arc<dyn ColdStore>>,
    /// The tiered-storage policy (#643): disabled by default (the log never offloads and writes no
    /// new bytes). Set alongside the backend by [`Log::set_cold_store`].
    cold_config: ColdStorageConfig,
    /// The segment files that are still to be deleted.
    leftovers: Leftovers,
    /// Whether the last record was refused because the disk is full.
    is_disk_full: bool,
    /// Whether the record that is appended now is an urgent one ([`Log::append_urgent`]).
    is_urgent: bool,
    /// When [`Log::housekeep`] goes on after a failure, on the monotonic clock.
    housekeeping_resumes_at: u64,
    /// The last search of [`Log::maybe_compact`], if it found nothing.
    fruitless_search: Option<CompactionSearch>,
}

/// What determines whether a search for segments that are worth compacting finds any.
#[derive(Debug, PartialEq, Eq)]
struct CompactionSearch {
    config: crate::compaction::CompactionConfig,
    /// The segments that were read. They never change.
    ids: Vec<u64>,
    /// Counts up when tombstones may have expired since.
    period: u64,
}

/// A deferred active-segment creation: a [`Log::roll`] sealed the old segment but a transient fault
/// stopped it from creating the next one, so the create is retried on the next write (#867). The
/// fields are exactly the arguments [`Log::start_segment`] needs to finish the roll.
#[derive(Clone, Copy, Debug)]
struct PendingRoll {
    /// The id of the not-yet-created next active segment.
    id: u64,
    /// Its base sequence (continues the sealed predecessor's run).
    base_seq: Seq,
    /// Its base offset (continues the sealed predecessor's run).
    base_offset: Offset,
}

/// A STAGED, not-yet-covered durability barrier for the pipelined sync tier (#1040): the snapshot
/// [`Log::prepare_async_sync`] takes at the dirty-at-sync-start boundary, applied by
/// [`Log::complete_async_sync`] once the EXTERNAL `fdatasync` on the shared file handle has
/// RETURNED successfully. Everything appended AFTER the stage is deliberately outside this
/// ticket: it stays in the unsynced window and is covered by the NEXT barrier, which is what lets
/// the caller overlap one in-flight fdatasync with further appends on the same fd without ever
/// advertising an uncovered byte as durable. Opaque outside this module: the engine and the
/// append actor carry it between `prepare` and `complete` without reading it.
#[derive(Clone, Copy, Debug)]
pub struct SyncTicket {
    /// The offset the durable head advances TO when this barrier completes: `next_offset` at
    /// stage time. Bytes appended during the flight are never credited to this ticket.
    target: Offset,
    /// The active segment id at stage time: guards the resident seek-index raise across a roll
    /// (a completion must never touch a DIFFERENT segment's index; after a roll the seal already
    /// raised the sealed index to its full prefix).
    segment_id: u64,
    /// The resident active index `valid_end` at stage time, AFTER the stage's flush put every
    /// staged byte in the file (#537): the exact in-file prefix this barrier covers, so the
    /// completion raises the index's `flushed_end` to THIS snapshot — never the then-current
    /// `valid_end`, whose tail may still sit in the writer's pending buffer.
    staged_valid_end: u64,
    /// The unsynced record-byte exposure at stage time: exactly the bytes this barrier covers,
    /// subtracted (saturating) from the live meter on completion so records appended during the
    /// flight keep their at-risk accounting until their own barrier returns.
    covered_bytes: u64,
}

/// What [`Log::prepare_async_sync`] stages for a DIRTIED log (#1040): the SHARED active-segment
/// fd the external `fdatasync` runs on, paired with the [`SyncTicket`] to apply on completion.
/// `None` = the log is CLEAN (no barrier owed) — distinct by construction from a FROZEN writer,
/// which is an `Err`, never a clean `None`.
pub type StagedSync<F> = Option<(Arc<F>, SyncTicket)>;

/// The bounds of a single [`Log::read_range`] pass, threaded to the per-segment read helpers so
/// they share one definition of the start, the durable end, and the record/byte caps (#538).
struct ReadBounds {
    /// The requested start log offset.
    start_v: u64,
    /// The flushed (durable) end: no record at or past this is ever returned.
    flushed: u64,
    /// The maximum record COUNT to return across the whole read.
    max: usize,
    /// The optional cap on total ENCODED frame bytes across the whole read (`None` = uncapped).
    max_bytes: Option<usize>,
}

/// Where a read of a dense segment starts and ends, from [`Log::seek_in_segment`].
struct Seek {
    /// The record to start from, at or before the first wanted one.
    from: Position,
    /// The position in the file up to which to read.
    read_end: u64,
    /// How many records come before the first wanted one.
    gap: usize,
    /// How many records there are to read, those before the first wanted one included.
    want: usize,
    /// The offset after the last record of the segment that can be read.
    end: u64,
}

impl Seek {
    /// Where to go on after a raw run that ends with `next`. If that is not the end of the segment, the run has met a limit
    /// or a damaged record. So the read is complete, and the next one starts there.
    fn rest_after(&self, next: Offset) -> Option<Offset> {
        (next.get() >= self.end).then_some(next)
    }
}

/// The error for a record that a read finds damaged and a second look at it does not.
fn unstable_read(segment_id: u64) -> StorageError {
    StorageError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("segment {segment_id} returns different data each time it is read"),
    ))
}

/// The peak number of concurrent [`Log::open`] recoveries a multi-stream / multi-partition boot
/// runs across (#822): the OUTER, cross-subtree recovery width. Each inner `Log::open` SEPARATELY
/// bounds its own per-segment scan to [`Log::RECOVERY_SCAN_MAX_WORKERS`] (#817), so the peak live
/// thread count is at most `RECOVERY_OPEN_MAX_WORKERS * RECOVERY_SCAN_MAX_WORKERS` — a CONSTANT,
/// INDEPENDENT of the stream/partition/segment counts on disk. So `streams * partitions * segments`
/// recovery work never explodes into that many threads: both levels are bounded worker sets, never
/// one-thread-per-item.
pub(crate) const RECOVERY_OPEN_MAX_WORKERS: usize = 8;

/// Removes the directory `dir` in `parent` with a log that could not be created, so there are no messages in it. If
/// there is no such directory, nothing happens.
///
/// This works although no more files can be opened, which may be why the log could not be created.
pub(crate) fn remove_new_log<F: Filesystem>(parent: &F, dir: &str) -> std::io::Result<()> {
    if parent.subdir_exists(dir)? {
        let log = parent.subdir(dir)?;
        for file in [crate::layout::LAYOUT_MARKER_FILE, &segment_file_name(0)] {
            match log.remove(file) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        parent.remove_subdir(dir)?;
    }
    Ok(())
}

/// Lets several logs keep track of their producers ([`Log::track_producers`]), some of them at the same time. The results
/// come in the order of `logs`.
///
/// Together, they know at most `limit` producers after that ([`limit_producers`]). While this works, it can be as many more
/// as the logs have that are read at the same time.
pub fn track_producers<F: Filesystem, C: Clock>(
    logs: Vec<&mut Log<F, C>>,
    config: SeqConfig,
    limit: usize,
    is_active: impl Fn(&[u8]) -> bool + Send + Sync,
) -> Vec<Result<(), StorageError>> {
    let logs: Vec<_> = logs.into_iter().map(Mutex::new).collect();
    let known = Mutex::new(0);
    par_recover_open(&logs, RECOVERY_OPEN_MAX_WORKERS, |log| {
        let new = {
            let mut log = log.lock().unwrap_or_else(PoisonError::into_inner);
            log.track_producers(config, &is_active)?;
            log.producers().map_or(0, Producers::count)
        };
        // Only one thread at a time looks at all logs. So a log that is locked is still being read.
        let mut known = known.lock().unwrap_or_else(PoisonError::into_inner);
        *known += new;
        if *known > limit {
            let mut logs: Vec<_> = logs.iter().filter_map(|log| log.try_lock().ok()).collect();
            let known_by = logs.iter_mut().filter_map(|log| log.producers_mut());
            *known = limit_producers(known_by, limit);
        }
        Ok(())
    })
}

/// Runs `open` for every item across a bounded [`std::thread::scope`] worker set, returning one
/// result per item in the SAME order as `items` (index-aligned to it), regardless of the order the
/// workers finished. This is the OUTER, cross-subtree half of recovery (#822): each item is an
/// independent, byte-isolated stream/partition subtree, so opening them is embarrassingly parallel;
/// the caller then folds the index-aligned results into its `BTreeMap` / `Vec` in deterministic
/// key/index order, byte-for-byte identical to the strictly serial open (including WHICH item's
/// error surfaces first — the caller `?`-propagates in item order).
///
/// Mirrors [`Log::par_scan_segments`] (the INNER per-segment pattern): a fixed set of scoped workers
/// steals items off one shared atomic cursor, so a fast subtree's worker immediately picks up the
/// next item rather than blocking on a slow one. Helpers are spawned FALLIBLY via
/// `Builder::spawn_scoped` and the MAIN thread is itself the final participant, so a cold-boot OS
/// thread exhaustion degrades to fewer helpers (or fully serial) instead of panicking. No external
/// threadpool (no rayon). The effective width is `min(max_workers, cores, items)`; a single item
/// (or a single-worker cap) runs inline with no threads spawned — so the common single-log
/// deployment (one default stream, `count == 1`) opens on the calling thread exactly as before.
pub(crate) fn par_recover_open<W, T, S>(
    items: &[W],
    max_workers: usize,
    open: S,
) -> Vec<Result<T, StorageError>>
where
    W: Sync,
    T: Send,
    S: Fn(&W) -> Result<T, StorageError> + Send + Sync,
{
    let total = items.len();
    let workers = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(max_workers)
        .min(total);
    if workers <= 1 {
        // One subtree, one core, or a single-worker cap: run inline, no threads, no cursor.
        return items.iter().map(&open).collect();
    }
    let cursor = std::sync::atomic::AtomicUsize::new(0);
    // Each participant returns the (index, result) pairs it computed; we reassemble by index so the
    // returned order is item order no matter who won which item. Helpers are spawned FALLIBLY via
    // `Builder::spawn_scoped`: if a worker thread cannot be created (OS thread exhaustion on a cold
    // boot) we simply run with fewer helpers, and the main thread is itself the final participant —
    // so even if EVERY helper fails to spawn, every index is still opened inline. Recovery therefore
    // degrades to serial rather than panicking, matching the resilience this boot path demands.
    let collected: Vec<(usize, Result<T, StorageError>)> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..workers.saturating_sub(1))
            .filter_map(|k| {
                let cursor = &cursor;
                let open = &open;
                std::thread::Builder::new()
                    .name(format!("ib-recover-open-{k}"))
                    .spawn_scoped(s, move || {
                        let mut local: Vec<(usize, Result<T, StorageError>)> = Vec::new();
                        loop {
                            let i = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if i >= total {
                                break;
                            }
                            local.push((i, open(&items[i])));
                        }
                        local
                    })
                    .ok()
            })
            .collect();
        // The main thread is the final participant: drain whatever indices remain (this alone covers
        // 0..total if no helper spawned).
        let mut all: Vec<(usize, Result<T, StorageError>)> = Vec::with_capacity(total);
        loop {
            let i = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if i >= total {
                break;
            }
            all.push((i, open(&items[i])));
        }
        for h in handles {
            all.extend(h.join().expect("recovery open worker panicked"));
        }
        all
    });
    let mut slots: Vec<Option<Result<T, StorageError>>> = (0..total).map(|_| None).collect();
    for (i, r) in collected {
        slots[i] = Some(r);
    }
    // Every index in 0..total is assigned exactly once (the cursor hands each out once), so no slot
    // is None here.
    slots
        .into_iter()
        .map(|r| r.expect("every recovery open index was assigned"))
        .collect()
}

/// The upper bound on the number of covering `fdatasync` barriers ONE group-commit tick fans out
/// concurrently (#823). Same shape as [`RECOVERY_OPEN_MAX_WORKERS`]: a small fixed cap keeps the
/// barrier fan-out from ever spawning one-thread-per-dirtied-fd on a wide (K = hundreds) tick, while
/// still overlapping the blocking syscalls; the effective width is `min(this, cores, K)`.
pub(crate) const COMMIT_BARRIER_MAX_WORKERS: usize = 8;

/// Fans out the K per-fd covering `fdatasync` barriers of ONE group-commit tick
/// ([`crate::streamset::StreamSet::commit_tick`] / [`crate::partitioned::PartitionedStream::commit_tick`])
/// across a bounded [`std::thread::scope`] worker set, so the tick's barrier phase costs
/// `max(barrier)` instead of `sum(barrier)` (#823). Each dirtied partition/stream is its OWN [`Log`]
/// over its own segment set, so its covering `fdatasync` is on an INDEPENDENT fd and the K barriers
/// are embarrassingly parallel; the kernel cannot batch `fdatasync` across fds, but the barriers can
/// OVERLAP in wall time. Returns one `(tag, barrier result)` per input; the returned order is NOT
/// input order (results come back in completion order), so the caller reassembles by `tag`.
///
/// Mirrors [`par_recover_open`] / [`Log::par_scan_segments`]: a fixed set of scoped workers steals the
/// `(tag, &mut Log)` barriers off one shared queue, so a fast fd's worker immediately picks up the
/// next barrier rather than blocking behind a slow one; helpers are spawned FALLIBLY via
/// `Builder::spawn_scoped` and the MAIN thread is itself the final participant, so OS thread
/// exhaustion degrades to fewer helpers (or fully serial) instead of panicking. No external threadpool
/// (no rayon). The effective width is `min(COMMIT_BARRIER_MAX_WORKERS, cores, K)`; a single dirtied fd
/// (the common `P = 1` / default-stream tick) runs inline on the calling thread with NO threads
/// spawned — byte- and behaviour-identical to the old serial barrier loop.
///
/// ## Durability invariant (paramount)
/// This ONLY parallelizes the blocking `fdatasync` SYSCALLS. It does NOT touch any durable-head or
/// ack bookkeeping: each barrier is a disjoint `&mut Log` (no two barriers touch shared state, so the
/// ack/commit accounting cannot race), and this returns ONLY after EVERY barrier has completed (a full
/// JOIN). The caller MUST therefore run its durable-head advance / ack-release pass ONLY after this
/// returns, and advance a fd's durable head ONLY on that fd's `Ok(())` result — a fd whose barrier
/// returned `Err` (froze) must have its commits FAIL (durable head not advanced, acks stay parked),
/// never acked. No ack in the group is released until after this join, so I2 (ack-implies-durable) and
/// the per-fd freeze isolation are byte-identical to the serial loop.
pub(crate) fn par_sync_data_only<F: Filesystem, C: Clock>(
    barriers: Vec<(usize, &mut Log<F, C>)>,
) -> Vec<(usize, Result<(), StorageError>)> {
    let total = barriers.len();
    let workers = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(COMMIT_BARRIER_MAX_WORKERS)
        .min(total);
    if workers <= 1 {
        // One barrier, one core, or a single-worker cap: run the fdatasyncs inline (no threads, no
        // queue), byte-identical to the old serial barrier loop.
        return barriers
            .into_iter()
            .map(|(tag, log)| (tag, log.sync_data_only()))
            .collect();
    }
    // Shared work queue of the remaining `(tag, &mut Log)` barriers. Each participant locks the queue
    // just long enough to POP one barrier (O(1), not the blocking fsync) and then runs that fd's
    // `fdatasync` OUTSIDE the lock, so the barriers themselves overlap. The `&mut Log` handles are
    // disjoint (each names a different fd/writer), so no barrier can observe or mutate another's
    // writer state — the pop order does not matter because the caller reassembles by `tag`.
    // `&mut Log` is `Send` (`Log: Send`), so `Mutex<Vec<(usize, &mut Log)>>` is `Sync`.
    let queue: std::sync::Mutex<Vec<(usize, &mut Log<F, C>)>> = std::sync::Mutex::new(barriers);
    std::thread::scope(|s| {
        // Helpers are spawned FALLIBLY: a worker that cannot be created (OS thread exhaustion) is
        // simply skipped, and the main thread below is the final participant that drains whatever is
        // left — so even if EVERY helper fails to spawn, every barrier still runs (serially, inline).
        let handles: Vec<_> = (0..workers.saturating_sub(1))
            .filter_map(|k| {
                let queue = &queue;
                std::thread::Builder::new()
                    .name(format!("ib-commit-fsync-{k}"))
                    .spawn_scoped(s, move || {
                        let mut local: Vec<(usize, Result<(), StorageError>)> = Vec::new();
                        loop {
                            // Drop the queue `MutexGuard` right after the O(1) `pop` — BEFORE the
                            // blocking `fdatasync` below — so the K barriers actually overlap. Under
                            // edition-2021 temporary scoping, a guard created in a `while let`
                            // SCRUTINEE lives until the END of the loop body, which would hold the
                            // shared queue lock across `sync_data_only` and force every barrier
                            // strictly SERIAL (the #823 regression: tick latency becomes sum, not
                            // max). The explicit block scopes the guard to the pop alone, so the
                            // fdatasync runs with the lock released and the participants run
                            // concurrently.
                            let Some((tag, log)) =
                                ({ queue.lock().expect("commit barrier queue poisoned").pop() })
                            else {
                                break;
                            };
                            local.push((tag, log.sync_data_only()));
                        }
                        local
                    })
                    .ok()
            })
            .collect();
        // The main thread is the final participant: drain whatever barriers remain (this alone covers
        // the whole set if no helper spawned).
        let mut all: Vec<(usize, Result<(), StorageError>)> = Vec::with_capacity(total);
        loop {
            // Same guard-scoping as the helpers above: drop the queue lock right after the `pop` so
            // this final participant's `fdatasync` overlaps the helpers' rather than running under a
            // held lock (which would serialize the whole fan-out — the #823 regression).
            let Some((tag, log)) = ({ queue.lock().expect("commit barrier queue poisoned").pop() })
            else {
                break;
            };
            all.push((tag, log.sync_data_only()));
        }
        // JOIN every helper before returning: no barrier result — and so no ack — is released until
        // every fd's fdatasync has completed.
        for h in handles {
            all.extend(h.join().expect("commit-tick fsync worker panicked"));
        }
        all
    })
}

impl<F: Filesystem, C: Clock> Log<F, C> {
    /// Opens the log in `fs`, recovering the active segment or creating a fresh one.
    ///
    /// Recovery scans the highest-numbered segment: an unsealed one is recovered as the
    /// active segment, truncating any torn or unsynced tail to the last intact record; a
    /// sealed one means a crash after sealing but before the next segment was created, so
    /// recovery rolls forward and creates that next segment. A fresh log creates segment
    /// 0. New segment headers are stamped from the clock seam and dir-synced.
    ///
    /// # Errors
    /// Returns [`StorageError`] on an IO error or a structurally invalid segment.
    pub fn open(fs: F, clock: C, config: LogConfig) -> Result<Log<F, C>, StorageError> {
        // The plaintext path: no at-rest crypto. Byte-for-byte the historical open.
        Self::open_inner(fs, clock, config, AtRestCrypto::default())
    }

    /// Opens the log with LIVE at-rest AEAD encryption (#780 phase 2): a configured `crypto` means NEW
    /// active segments are created encrypted and every append (including after a crash/resume)
    /// AEAD-encrypts in place; a configured `keyring` decrypts encrypted segments on read and recovery.
    /// Passing `AtRestCrypto::default()` is byte-for-byte [`Log::open`].
    ///
    /// FAIL-CLOSED cross-checks at open guard the catastrophic misconfigurations: if the recovered
    /// active segment is encrypted but no write key is configured, or is plaintext but a key IS
    /// configured, the open is refused with a typed [`StorageError`] rather than silently leaking
    /// plaintext into ciphertext or producing a mixed segment.
    ///
    /// # Errors
    /// As [`Log::open`], plus [`StorageError::EncryptedSegmentNoKey`] /
    /// [`StorageError::PlaintextSegmentWithKey`] on an at-rest config that does not match the recovered
    /// active segment.
    #[cfg(feature = "encryption")]
    pub fn open_encrypted(
        fs: F,
        clock: C,
        config: LogConfig,
        crypto: Option<Arc<crate::crypto::SegmentCrypto>>,
        keyring: Option<Arc<crate::crypto::KeyRing>>,
    ) -> Result<Log<F, C>, StorageError> {
        Self::open_inner(fs, clock, config, AtRestCrypto::new(crypto, keyring))
    }

    /// Opens a log with a pre-built [`AtRestCrypto`] context — the seam [`crate::streamset::StreamSet`]
    /// uses to open EVERY stream's log with the SAME at-rest crypto (#780 phase 2), so a named stream
    /// is encrypted exactly like the default stream, AND the seam the ENGINE (#780 phase 3, the serve
    /// hookup) uses to open the ROOT log with the SAME opaque, always-compiled context it threads to
    /// [`crate::streamset::StreamSet::open_with_at_rest`]. `AtRestCrypto::default()` is the plaintext
    /// path, byte-for-byte [`Log::open`]. Public (not `pub(crate)`) so the engine crate can pass the
    /// same context to the root log and the stream set without naming the feature-gated crypto types.
    ///
    /// # Errors
    /// As [`Log::open`], plus the fail-closed at-rest guards ([`StorageError::EncryptedSegmentNoKey`] /
    /// [`StorageError::PlaintextSegmentWithKey`]) on an at-rest config that does not match the recovered
    /// active segment.
    pub fn open_with_at_rest(
        fs: F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
    ) -> Result<Log<F, C>, StorageError> {
        Self::open_inner(fs, clock, config, at_rest)
    }

    /// Opens the log in `fs` only to delete all of its messages ([`Log::purge`]). This needs no key, even if the log
    /// is encrypted, so nothing must be written to it.
    ///
    /// # Errors
    /// As [`Log::open`].
    pub(crate) fn open_to_purge(fs: F, clock: C) -> Result<Log<F, C>, StorageError> {
        let config = LogConfig {
            damaged_segments: DamagedSegments::Accept,
            // Too little for a record, so that nothing is copied. `0` would mean that there is no limit.
            max_quarantine_bytes: 1,
            ..LogConfig::default()
        };
        #[cfg(feature = "encryption")]
        let at_rest = AtRestCrypto::to_purge(&fs)?;
        #[cfg(not(feature = "encryption"))]
        let at_rest = AtRestCrypto::default();
        Self::open_inner(fs, clock, config, at_rest)
    }

    /// Opens the log with the given at-rest context (`AtRestCrypto::default()` for the plaintext path).
    /// The shared body behind [`Log::open`] and [`Log::open_encrypted`].
    fn open_inner(
        fs: F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
    ) -> Result<Log<F, C>, StorageError> {
        let location = fs.location();
        let opened = Self::recover_or_create(fs, clock, config, at_rest);
        match &opened {
            // Damaged records have been logged one by one.
            Ok(_) | Err(StorageError::Damaged(_)) => {}
            // A broker has many logs, and the error does not say which one it is about.
            Err(e) => tracing::error!(log = location, error = %e, "cannot open a log"),
        }
        opened
    }

    fn recover_or_create(
        fs: F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
    ) -> Result<Log<F, C>, StorageError> {
        // Check (and, on a pre-marker dir, durably write) the data-directory LAYOUT version marker
        // BEFORE any recovery, so a FUTURE layout is refused fail-closed before its unknown-shaped
        // contents are interpreted (#562). An absent or torn/corrupt marker recovers as layout v1
        // and is (re)written idempotently; an existing single-log deployment is byte-for-byte layout
        // v1, so this records a fact and reinterprets no segment, cursor, or DLQ byte. Recovery below
        // is unchanged. Reserves the `streams/` subtree for per-stream logs (M2-I2); does not create it.
        crate::layout::open_or_upgrade(&fs)?;
        // #643 tiered storage: read the cold manifest BEFORE the chain scan so recovery is
        // manifest-AWARE. A local `seg-<id>.log` for a REMOTE (offloaded) id is a restore-on-access
        // CACHE — "absent until verified against the manifest", NOT a chain anchor. Excluding every
        // REMOTE id from the enumeration is the load-bearing fix: without it, a lagging consumer that
        // restored only a NON-adjacent subset of the offloaded prefix (e.g. seg-0 via a low-offset
        // read) leaves the still-remote segments between that restored file and the local tail as a
        // phantom gap, and the strict contiguity scan hard-fails `SegmentChainBroken` before the
        // manifest is ever consulted. The manifest's spliced prefix (below) provides the
        // authoritative, contiguous chain for those ids; the on-disk cache copy is reconciled on
        // read (`ensure_segment_local` verifies it against the manifest before trusting it).
        let cold_manifest = Self::open_cold_manifest(&fs)?;
        // #1153: BEFORE any chain reasoning, sweep local `seg-<id>.log` files ORPHANED by a crash
        // mid-reap. The reap's crash-safe ordering (durable manifest-entry removal FIRST, then
        // best-effort object + cache-file deletes) can leave a surviving restore-cache file for a
        // now-reaped id sitting BELOW the still-remote prefix; the strict chain-continuity scan
        // would hard-fail `SegmentChainBroken` on the gap and the broker would not boot. The sweep
        // classifies against the freshly-recovered DURABLE manifest (never in-memory state) and is
        // idempotent, so a crash mid-sweep re-runs cleanly at the next open. Absent manifest =>
        // no-op (the default-OFF, byte-identical path).
        if let Some(manifest) = cold_manifest.as_ref() {
            Self::sweep_reaped_orphan_caches(&fs, manifest)?;
        }
        let remote_ids: std::collections::BTreeSet<u64> = cold_manifest
            .as_ref()
            .map_or_else(std::collections::BTreeSet::new, |m| {
                m.entries().keys().copied().collect()
            });
        // PURGE any restore-on-access CACHE file for a REMOTE id BEFORE recovery. A cache file is a
        // process-lifetime, re-fetchable copy of an offloaded segment — deleting it here means NO
        // recovery scan (the compaction-segment probe, `bad_trailing_segment`, the chain scan)
        // can trip over a partial restore (a phantom gap) or a torn cache (a crash mid-restore, since
        // the fs seam has no atomic rename). The authoritative copy is the object store + the manifest
        // splice below; a later read re-fetches the segment cleanly. This is what makes a restart
        // after a routine tiered read robust.
        for &id in &remote_ids {
            let name = segment_file_name(id);
            match fs.remove(&name) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(StorageError::Io(e)),
            }
        }
        if !remote_ids.is_empty() {
            fs.sync_dir().map_err(StorageError::Io)?;
        }
        // The remaining segment files are all genuine LOCAL segments (every REMOTE id's cache was
        // purged above); the filter is defense-in-depth on the id list.
        let mut ids: Vec<u64> = segment_ids(&fs)?
            .into_iter()
            .filter(|id| !remote_ids.contains(id))
            .collect();
        // #868: a crash during `start_segment` (or bit-rot of the trailing header) can leave the
        // HIGHEST-id segment as a zero-length or undecodable-header file: an empty unsealed tail
        // that holds nothing durable, because the prior segment was sealed before this one was
        // created. The strict chain scan would abort the whole boot on it, so a supervisor restart
        // loops forever and the node stays down until an operator deletes the file by hand. Reap it
        // here so recovery rolls forward and recreates it; the abandonment is recorded in the loss
        // report below. Strictly the trailing id, strictly an undecodable/too-short HEADER — see
        // `bad_trailing_segment` for the cases this deliberately leaves to hard-fail.
        let recreated_bad_tail = Self::remove_bad_tail(&fs, &mut ids, &config)?;
        let mut log = match ids.last().copied() {
            None => {
                // Even with no live segments, a prior recovery's quarantine blobs may still occupy
                // disk (the reaper can delete every segment while the forensic copies are retained),
                // so seed the gauge from the persisted footprint here too (#315). Read-only and
                // best-effort, scanned before `fs` moves into the log.
                let persisted_quarantine_bytes = crate::quarantine::persisted_bytes(&fs);
                let mut log = Log {
                    fs,
                    clock,
                    config,
                    // Set the at-rest context BEFORE `start_segment` below, so a FRESH encrypted log's
                    // segment 0 is created encrypted (`start_segment` reads `self.at_rest`).
                    at_rest,
                    active: None,
                    active_id: FIRST_SEGMENT_ID,
                    next_offset: Offset::ZERO,
                    next_seq: Seq::new(0),
                    flushed_offset: Offset::ZERO,
                    // A fresh log has no records, so the durable head is also the origin (#341).
                    synced_offset: Offset::ZERO,
                    segments: Vec::new(),
                    sealed_record_bytes: 0,
                    total_record_count: 0,
                    recovered_truncated_bytes: 0,
                    loss_report: LossReport::new(),
                    loss_end: None,
                    freeze_reason: None,
                    quarantined_bytes: persisted_quarantine_bytes,
                    // The write-amplification counters (#118) measure THIS run's append volume, so
                    // both start at zero; `start_segment` below charges the first segment header.
                    logical_bytes_written: 0,
                    physical_bytes_written: 0,
                    // A fresh log has no unsynced records (#341).
                    unsynced_record_bytes: 0,
                    physical_bytes_written_today: 0,
                    physical_write_today_day: 0,
                    daily_budget_sheds: 0,
                    // A fresh log has no segment to index yet; `start_segment` below seeds the
                    // active segment's (empty) entry.
                    segment_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
                    // A fresh log has no compacted segment, so the sparse index map (#481) starts
                    // empty; it is filled lazily the first time a compacted slot is read.
                    compacted_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
                    time_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
                    active_time_anchors: Vec::new(),
                    active_time_anchor_base: 0,
                    // Safe default: a segment reset by `install_started_segment` flips this to
                    // `true`; a resumed (post-recovery) active segment leaves it `false` so its seal
                    // skips a would-be-incomplete `.tindex` and a later seek rebuilds from frames.
                    active_time_anchors_complete: false,
                    sealed_readers: SealedReaderCache::new(DEFAULT_SEALED_READER_CACHE_CAP),
                    // The off-actor read plane (#539) is built lazily on the first consumer
                    // `read_plane()` call; a never-read log pays nothing.
                    read_plane: std::cell::RefCell::new(None),
                    pending_roll: None,
                    // Tiered storage (#643): a fresh (empty) log has no manifest and never
                    // offloads until a backend + policy are attached post-open.
                    cold_manifest: None,
                    cold_store: None,
                    cold_config: ColdStorageConfig::default(),
                    leftovers: Leftovers::default(),
                    is_disk_full: false,
                    is_urgent: false,
                    producers: None,
                    housekeeping_resumes_at: 0,
                    fruitless_search: None,
                };
                log.start_segment(FIRST_SEGMENT_ID, Seq::new(0), Offset::ZERO)?;
                log
            }
            Some(last_id) => {
                // Compaction reconciliation (#337): if ANY segment is COMPACTED (v2), recovery must
                // resolve a possibly-overlapping offset range from the self-describing v2 metadata,
                // because a compacted segment has a high id but covers a LOW range, and a crash may
                // have left both it and the originals it replaced. The reconciliation runs FIRST,
                // physically retiring superseded originals and redundant orphan compacted segments,
                // then the surviving set is recovered as a v2-aware chain. When NO compacted segment
                // is present (the overwhelmingly common case) the directory is all-ordinary and the
                // existing v1 recovery runs UNCHANGED, so a non-compacted log's recovery is
                // byte-for-byte the same code path it always was.
                if crate::compaction::directory_has_compacted_segment(&fs)? {
                    Self::recover_with_compaction(fs, clock, config, at_rest, &ids)?
                } else {
                    Self::recover(fs, clock, config, at_rest, &ids, last_id)?
                }
            }
        };
        // #868: record the abandoned + recreated empty trailing tail (if any) in the loss report.
        // It held nothing durable, so it is a ZERO-byte `CorruptSegmentHeader` event: visible to an
        // operator and the offline inspector as "segment N had an unreadable header and was rebuilt",
        // but it contributes no skipped or data-loss bytes. That zero is deliberate: recording the
        // full (possibly `max_segment_bytes` of preallocated zeros) span would itself trip the I3
        // global loss cap and re-block the very boot this fix unblocks, and those zero bytes were
        // never acked durable records to begin with.
        if let Some(seg_id) = recreated_bad_tail {
            log.loss_report.push(LossEvent::span(
                seg_id,
                0,
                0,
                0,
                ReasonCode::CorruptSegmentHeader,
            ));
        }
        // #643 tiered storage: attach the (already-read) cold manifest and SPLICE the offloaded
        // (oldest) prefix back into the recovered chain so an offloaded segment recovers as PRESENT,
        // never as a torn gap. The recovered local chain already EXCLUDES every REMOTE id (a restored
        // cache file never anchored the scan), so the splice provides the sole, contiguous chain for
        // those ids. Absent manifest => nothing happens (the default-OFF, byte-identical path).
        log.cold_manifest = cold_manifest;
        log.splice_cold_prefix()?;
        // At-rest encryption (#780 phase 2): re-attach the write-side crypto to a RESUMED encrypted
        // active segment (THE critical fix — else post-recovery appends land PLAINTEXT into an
        // encrypted segment), and fail CLOSED on an at-rest config that does not match the recovered
        // active segment. This single call covers EVERY open/recover path (fresh, resume, roll-forward,
        // compaction-aware), so no reopen path can leave the active writer without its crypto.
        log.finalize_at_rest()?;
        log.log_recovered_losses();
        Ok(log)
    }

    /// Logs what recovery had to drop, with one line per segment. The newest one has a second line if it also
    /// ends in an unfinished write.
    fn log_recovered_losses(&self) {
        let events = &self.loss_report.events;
        let kind = |loss: &LossEvent| (loss.segment_id, loss.is_data_loss());
        for losses in events.chunk_by(|a, b| kind(a) == kind(b)) {
            let first = losses[0];
            let reason = first.reason_code.metric_label();
            let bytes = losses.iter().map(|loss| loss.bytes_skipped).sum::<u64>();
            if first.is_data_loss() {
                let records = losses.iter().map(|loss| loss.records_lost_estimate);
                tracing::error!(
                    log = self.fs.location(),
                    segment = first.segment_id,
                    reason,
                    records = records.sum::<u64>(),
                    bytes,
                    "recovery dropped damaged records"
                );
            } else if bytes > 0 {
                // Normal after a crash or a power loss, which cuts off the write in progress. Without any
                // bytes, it is a segment that had nothing in it, which has been logged already.
                tracing::info!(
                    log = self.fs.location(),
                    segment = first.segment_id,
                    reason,
                    bytes,
                    "recovery dropped an unfinished write"
                );
            }
        }
    }

    /// Whether this log is at-rest AEAD encrypted (#780 phase 2): a write key and/or a read ring is
    /// configured, so its segments are ciphertext, reads route through the decrypt-on-read path, and the
    /// zero-copy raw plane is refused (it must never ship ciphertext to a plaintext consumer). Always
    /// `false` in a build without the `encryption` feature or when no key is configured.
    #[must_use]
    pub fn is_at_rest_encrypted(&self) -> bool {
        self.at_rest.is_encrypted()
    }

    /// Re-attaches the write-side crypto to a RESUMED encrypted active segment, and fail-closes on an
    /// at-rest config that does not match the recovered active segment (#780 phase 2). Called ONCE at
    /// the end of every open/recover path (fresh, resume, roll-forward, compaction-aware), so it is the
    /// single auditable guard that no reopen path leaves the active writer without its crypto.
    ///
    /// The (encrypted-on-disk, key-configured) matrix:
    /// - `(true, true)`: re-attach the write crypto if the resumed writer does not already carry it —
    ///   THE critical fix (a resumed writer starts with no crypto, so the first post-recovery append
    ///   would otherwise land PLAINTEXT into the encrypted segment). A freshly-created encrypted segment
    ///   already carries its crypto, so this is a no-op there.
    /// - `(true, false)`: encrypted on disk but NO write key — refuse (`EncryptedSegmentNoKey`). This is
    ///   the ALWAYS-COMPILED guard, so a default (no-`encryption`) build refuses to open an encrypted
    ///   log rather than corrupt it.
    /// - `(false, true)`: plaintext on disk but a write key IS configured — refuse
    ///   (`PlaintextSegmentWithKey`); re-encrypting a plaintext log is a phase-3 migration.
    /// - `(false, false)`: the plaintext default, unchanged.
    ///
    /// The two refusals are [`Log::check_at_rest`], which recovery also calls before it changes a file.
    fn finalize_at_rest(&mut self) -> Result<(), StorageError> {
        let Some(active) = self.active.as_ref() else {
            return Ok(());
        };
        self.check_at_rest(active.header())?;
        #[cfg(feature = "encryption")]
        if active.header().is_encrypted() && !active.has_crypto() {
            if let Some(crypto) = self.at_rest.crypto.clone() {
                let writer = self
                    .active
                    .take()
                    .expect("active is Some (checked above)")
                    .with_crypto(crypto);
                self.active = Some(writer);
            }
        }
        Ok(())
    }

    /// Fails if the newest segment, which has this `header`, does not go with the configured encryption.
    fn check_at_rest(&self, header: &SegmentHeader) -> Result<(), StorageError> {
        let segment_id = header.segment_id;
        match (header.is_encrypted(), self.at_rest.writes_encrypted()) {
            (true, false) => Err(StorageError::EncryptedSegmentNoKey { segment_id }),
            (false, true) => Err(StorageError::PlaintextSegmentWithKey { segment_id }),
            (true, true) | (false, false) => Ok(()),
        }
    }

    /// Removes the segment that [`Log::bad_trailing_segment`] finds, and returns its id.
    fn remove_bad_tail(
        fs: &F,
        ids: &mut Vec<u64>,
        config: &LogConfig,
    ) -> Result<Option<u64>, StorageError> {
        let is_accepted = config.damaged_segments == DamagedSegments::Accept;
        let found = Self::bad_trailing_segment(fs, ids, is_accepted)?;
        if let Some(segment) = found {
            let log = fs.location();
            if ids.len() > 1 {
                tracing::info!(
                    log,
                    segment,
                    "a segment has nothing in it, as after a crash while it was created; it is created again"
                );
            } else {
                tracing::warn!(
                    log,
                    "a log has nothing in it, as after a crash while it was created; it starts anew"
                );
            }
            fs.remove(&segment_file_name(segment))?;
            ids.pop();
        }
        Ok(found)
    }

    /// #868: returns the HIGHEST-id segment if it is an EMPTY unsealed tail left by a crash during
    /// `start_segment` (a 0-length or header-only file, or a header followed by an all-zero
    /// preallocated body, as earlier versions could leave one). [`Log::open`] removes it, then rolls
    /// forward and recreates it instead of aborting the whole boot. The reaped tail holds nothing
    /// durable: the prior segment was sealed before this one was created.
    ///
    /// Deliberately narrow, because for a durable log a WRONG reap is silent data loss. ALL hold:
    /// - There is at least one PREDECESSOR (`ids.len() >= 2`), or this is the very first segment of the log
    ///   and not longer than a header, which goes to a new file before anything else
    ///   ([`Log::create_segment`]). Any other sole bad-header segment is left to
    ///   the strict scan, which fails closed: an unreadable header gives no way to reconstruct the
    ///   offset/seq space, and an empty-looking sole segment is byte-indistinguishable from a wholly
    ///   corrupt one (the corruption-corpus `*_fails_closed` contract, e.g. `all_zeros_whole_*`).
    ///   Only the operator can know that, so a first segment of any length is replaced if the loss
    ///   `is_accepted` ([`DamagedSegments::Accept`]), and [`StorageError::BlankLog`] otherwise.
    /// - The trailing HEADER is undecodable or too short. A header that DECODES (even to a
    ///   conflicting id, the [`StorageError::SegmentIdMismatch`] case) is a normal tail for the scan.
    /// - The trailing BODY is provably EMPTY (see
    ///   [`segment_body_is_all_zero`](Log::segment_body_is_all_zero)): if ANY non-zero record byte
    ///   follows the bad header, the segment may hold acked records (for example a bit-rotted
    ///   ACTIVE-segment header over real frames), so it must NOT be deleted. It is left for the
    ///   scan, which restores the header or fails. This body proof is the line
    ///   between an availability recovery and data loss.
    /// - A bad header on any NON-final segment is left for the scan, too.
    /// - A real IO error (not a structural header error) is propagated, never masked into a reap.
    pub(crate) fn bad_trailing_segment(
        fs: &F,
        ids: &[u64],
        is_accepted: bool,
    ) -> Result<Option<u64>, StorageError> {
        let Some(&last) = ids.last() else {
            return Ok(None);
        };
        let name = segment_file_name(last);
        // A decodable header is a normal tail (recovered / rolled / id-rejected by the strict scan);
        // only an undecodable/too-short header is a reap candidate. A real IO error is surfaced.
        match SegmentReader::open(fs.open(&name)?) {
            Ok(_) => return Ok(None),
            Err(StorageError::Segment(_)) => {}
            Err(e) => return Err(e),
        }
        // The header is undecodable. Reap ONLY if the body carries no record bytes — a genuinely
        // empty preallocated tail, not a populated segment whose header rotted. The re-open is
        // because `SegmentReader::open` consumed the first handle.
        let file = fs.open(&name)?;
        let is_first = match ids {
            [FIRST_SEGMENT_ID] => true,
            [_, _, ..] => false,
            // It has no predecessor to roll forward from: fail closed.
            _ => return Ok(None),
        };
        if !Self::segment_body_is_all_zero(&file)? {
            return Ok(None);
        }
        if is_first && !is_accepted && file.len()? > SEGMENT_HEADER_LEN as u64 {
            return Err(StorageError::BlankLog);
        }
        Ok(Some(last))
    }

    /// `true` if `file` has no record bytes past the 64-byte segment header: it is at most a header
    /// long, or every byte in `[SEGMENT_HEADER_LEN, len)` is zero. Used by #868's reap to prove a
    /// bad-header trailing segment is a genuinely-empty preallocated tail (safe to recreate) rather
    /// than a populated segment whose header rotted (whose acked records must never be silently
    /// deleted). Reads in bounded chunks so a `max_segment_bytes`-preallocated file costs no large
    /// allocation.
    fn segment_body_is_all_zero(file: &F::File) -> Result<bool, StorageError> {
        let file_len = file.len()?;
        let header = SEGMENT_HEADER_LEN as u64;
        if file_len <= header {
            return Ok(true);
        }
        Self::region_is_all_zero(file, header, file_len)
    }

    /// `true` if every byte of `file` in `[start, end)` is zero. Reads in bounded 4 KiB chunks so
    /// a `max_segment_bytes`-long region costs no large allocation (and, on a filesystem with
    /// unwritten-extent tracking, no device IO at all: a preallocated hole reads back as zeros
    /// straight from the kernel). The #868 reap uses it via
    /// [`segment_body_is_all_zero`](Log::segment_body_is_all_zero) to prove a bad-header trailing
    /// segment is a genuinely-empty preallocated tail. (Recovery's zero-tail REPORTING rule uses
    /// the sibling [`crate::io::last_nonzero_end`], which additionally bounds a non-zero tail at
    /// one past its last written byte.)
    fn region_is_all_zero(file: &F::File, start: u64, end: u64) -> Result<bool, StorageError> {
        let mut pos = start;
        let mut buf = [0u8; 4096];
        while pos < end {
            let want = buf
                .len()
                .min(usize::try_from(end - pos).unwrap_or(usize::MAX));
            let chunk = &mut buf[..want];
            file.read_exact_at(chunk, pos)?;
            if chunk.iter().any(|&b| b != 0) {
                return Ok(false);
            }
            pos += want as u64;
        }
        Ok(true)
    }

    /// The upper bound on how many segment scans run concurrently during recovery (#817, #821).
    /// Recovery is a cold path, so the pool is capped to a small fixed width regardless of core
    /// count: it recovers most of the linear-in-cores speedup on a big box while keeping Edge RAM
    /// (one streamed record per in-flight worker) and IO-device pressure (concurrent positioned
    /// reads on one spinning disk) bounded. The effective width is `min(this, cores, segments)`.
    const RECOVERY_SCAN_MAX_WORKERS: usize = 8;

    /// Runs `scan` for every id across a bounded [`std::thread::scope`] worker set, returning one
    /// result per id in the SAME order as `ids` (index-aligned to it), regardless of the order the
    /// workers finished (#817, #821). Each id's scan is fully independent — it opens and CRC-walks
    /// only its own file — so this is the embarrassingly-parallel MAP half of recovery; the
    /// deterministic serial FOLD over the returned vector (chain-continuity, sealed-predecessor,
    /// running totals) is the caller's job and is byte-for-byte the serial-path computation.
    ///
    /// No external threadpool (no rayon): a fixed set of scoped workers steals ids off one shared
    /// atomic cursor, so a fast segment's worker immediately picks up the next id rather than
    /// blocking on a slow one, and every worker borrows `fs` (`Filesystem: Send + Sync`) and reads
    /// its own file with no shared mutable state. The width is bounded by
    /// [`Self::RECOVERY_SCAN_MAX_WORKERS`]; a single-segment log (or a single worker) runs the
    /// scans inline with no threads spawned.
    fn par_scan_segments<T, S>(fs: &F, ids: &[u64], scan: S) -> Vec<Result<T, StorageError>>
    where
        T: Send,
        S: Fn(&F, u64) -> Result<T, StorageError> + Send + Sync,
    {
        let total = ids.len();
        let workers = std::thread::available_parallelism()
            .map_or(1, std::num::NonZeroUsize::get)
            .min(Self::RECOVERY_SCAN_MAX_WORKERS)
            .min(total);
        if workers <= 1 {
            // One segment, one core, or a single-worker cap: run inline, no threads, no cursor.
            return ids.iter().map(|&id| scan(fs, id)).collect();
        }
        let cursor = std::sync::atomic::AtomicUsize::new(0);
        // Each participant returns the (index, result) pairs it computed; we reassemble by index so
        // the returned order is id order no matter who won which id. Helpers are spawned FALLIBLY via
        // `Builder::spawn_scoped`: if a worker thread cannot be created (OS thread exhaustion on a
        // cold boot) we simply run with fewer helpers, and the main thread is itself the final
        // participant — so even if EVERY helper fails to spawn, every index is still scanned inline.
        // Recovery therefore degrades to serial rather than panicking, matching the resilience this
        // boot path demands (and consistent with #870).
        let collected: Vec<(usize, Result<T, StorageError>)> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..workers.saturating_sub(1))
                .filter_map(|k| {
                    let cursor = &cursor;
                    let scan = &scan;
                    std::thread::Builder::new()
                        .name(format!("ib-recover-scan-{k}"))
                        .spawn_scoped(s, move || {
                            let mut local: Vec<(usize, Result<T, StorageError>)> = Vec::new();
                            loop {
                                let i = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                if i >= total {
                                    break;
                                }
                                local.push((i, scan(fs, ids[i])));
                            }
                            local
                        })
                        .ok()
                })
                .collect();
            // The main thread is the final participant: drain whatever indices remain (this alone
            // covers 0..total if no helper spawned).
            let mut all: Vec<(usize, Result<T, StorageError>)> = Vec::with_capacity(total);
            loop {
                let i = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= total {
                    break;
                }
                all.push((i, scan(fs, ids[i])));
            }
            for h in handles {
                all.extend(h.join().expect("recovery scan worker panicked"));
            }
            all
        });
        let mut slots: Vec<Option<Result<T, StorageError>>> = (0..total).map(|_| None).collect();
        for (i, r) in collected {
            slots[i] = Some(r);
        }
        // Every index in 0..total is assigned exactly once (the cursor hands each out once), so no
        // slot is None here.
        slots
            .into_iter()
            .map(|r| r.expect("every recovery scan index was assigned"))
            .collect()
    }

    /// Walks every segment in ascending order from a streaming recovery scan, validating the
    /// chain (each segment's stored id matches its file name, its base continues from its
    /// predecessor, its records are a contiguous sequence run, and every NON-final segment is
    /// sealed) and accumulating the in-memory slots plus the running byte and record-count totals.
    /// A corrupt or unreadable segment fails its scan here, not silently at read time. The
    /// per-segment retention metadata (record count, max timestamp) is recomputed from the scan so
    /// the reaper behaves identically after a reopen.
    ///
    /// The per-segment scan+CRC MAP runs across a bounded worker set ([`Self::par_scan_segments`],
    /// #817/#821), then this deterministic serial FOLD assembles the chain in id order: the
    /// recovered result (slots, offsets, sequence run, running totals, and every error decision) is
    /// byte-for-byte identical to a strictly serial scan, since the fold consumes the scans in the
    /// same id order and returns the first failing id's error exactly as the serial loop did.
    ///
    /// `cut_at_damage` is [`LogConfig::cut_at_damage`].
    pub(crate) fn scan_recover_chain(
        fs: &F,
        ids: &[u64],
        cut_at_damage: bool,
    ) -> Result<RecoveredChain, StorageError> {
        let mut next_base_offset = 0u64;
        let mut next_base_seq = 0u64;
        let mut durable_bytes = 0u64;
        let mut total_record_count = 0u64;
        let mut flawed = Vec::new();
        let mut highest: Option<RecoveryScan> = None;
        let mut slots: Vec<SegmentSlot> = Vec::with_capacity(ids.len());
        let total = ids.len();
        let scans = Self::par_scan_segments(fs, ids, |fs, id| match Self::open_segment(fs, id) {
            Ok(reader) => Self::scan_ordinary(fs, ids, id, &reader, cut_at_damage),
            Err(error) => Self::scan_without_header(fs, ids, id, cut_at_damage, error),
        });
        for (i, (&id, scan)) in ids.iter().zip(scans).enumerate() {
            let scan = scan?;
            let header = scan.header;
            if header.segment_id != id {
                return Err(StorageError::SegmentIdMismatch {
                    file_id: id,
                    header_id: header.segment_id,
                });
            }
            let base_offset = header.base_offset.get();
            let base_seq = header.base_seq.get();
            // The highest (active unless rolled forward) segment's slot is corrected when it is
            // installed as the writer or sealed; the rest are sealed predecessors.
            let record_bytes = scan.valid_end.saturating_sub(SEGMENT_HEADER_LEN as u64);
            slots.push(SegmentSlot {
                id,
                base_offset,
                record_count: scan.record_count,
                max_timestamp_ms: scan.max_timestamp_ms,
                record_bytes,
                // This v1 path is only reached for an all-ordinary directory (the compaction
                // reconciliation in `open` routes a directory containing a compacted segment
                // elsewhere), so every slot here is ordinary.
                compacted_covered: None,
            });
            if i > 0 && (base_offset != next_base_offset || base_seq != next_base_seq) {
                return Err(StorageError::SegmentChainBroken {
                    segment_id: id,
                    expected_base_offset: next_base_offset,
                    found_base_offset: base_offset,
                    expected_base_seq: next_base_seq,
                    found_base_seq: base_seq,
                });
            }
            let is_last = i + 1 == total;
            if !is_last && scan.footer.is_none() {
                return Err(StorageError::UnsealedPredecessor { segment_id: id });
            }
            let count = scan.record_count;
            next_base_offset = base_offset
                .checked_add(count)
                .ok_or(StorageError::SegmentFull)?;
            next_base_seq = base_seq
                .checked_add(count)
                .ok_or(StorageError::SegmentFull)?;
            durable_bytes = durable_bytes.saturating_add(record_bytes);
            total_record_count = total_record_count.saturating_add(count);
            if is_last {
                highest = Some(scan);
            } else if scan.is_flawed() {
                flawed.push(scan);
            }
        }
        // `highest` is Some because `open` only calls `recover` (hence this) with a non-empty list.
        let highest = highest.ok_or(StorageError::WriterFrozen)?;
        Ok(RecoveredChain {
            slots,
            next_base_offset,
            next_base_seq,
            durable_bytes,
            total_record_count,
            flawed,
            highest,
        })
    }

    /// Opens the segment `id`. If its header cannot be read, the error says which segment it is.
    fn open_segment(fs: &F, id: u64) -> Result<SegmentReader<F::File>, StorageError> {
        SegmentReader::open(fs.open(&segment_file_name(id))?).map_err(|e| match e {
            StorageError::Segment(error) => StorageError::SegmentHeader {
                segment_id: id,
                error,
            },
            other => other,
        })
    }

    /// Scans the ordinary segment `id`, one of `ids`, which could not be opened because of `error`. If its header
    /// is damaged, that costs nothing, because all that was in it is also known from the name of the file and
    /// from [`start_without_header`](Log::start_without_header).
    ///
    /// Fails with `error` if that is not certain. It is if a record in the segment has the sequence that it must
    /// have then. This excludes encrypted segments, which say more in their header.
    fn scan_without_header(
        fs: &F,
        ids: &[u64],
        id: u64,
        cut_at_damage: bool,
        error: StorageError,
    ) -> Result<RecoveryScan, StorageError> {
        if !matches!(error, StorageError::SegmentHeader { .. }) || !error.is_damage() {
            return Err(error);
        }
        let Some(start) = Self::start_without_header(fs, ids, id)? else {
            return Err(error);
        };
        let reader =
            SegmentReader::open_without_header(fs.open(&segment_file_name(id))?, id, start)?;
        let mut scan = match Self::scan_ordinary(fs, ids, id, &reader, cut_at_damage) {
            Ok(scan) => scan,
            Err(e @ StorageError::Io(_)) => return Err(e),
            Err(_) => return Err(error),
        };
        let damaged = scan.damaged.iter().map(DamagedRange::records).sum::<u64>();
        if scan.record_count <= damaged {
            return Err(error);
        }
        scan.stale_header = true;
        Ok(scan)
    }

    /// The offset and sequence of the first record in the segment `id`, one of `ids`, whose header is damaged. The
    /// footer of the segment tells, or the end of the one before it. If neither is there, its first record does,
    /// unless that is damaged as well.
    ///
    /// Returns `None` if it is a compacted segment, which does not have all records.
    fn start_without_header(fs: &F, ids: &[u64], id: u64) -> Result<Option<u64>, StorageError> {
        let Some(previous) = id.checked_sub(1) else {
            return Ok(Some(0));
        };
        let reader = SegmentReader::open_without_header(fs.open(&segment_file_name(id))?, id, 0)?;
        if reader.ends_like_compacted()? {
            return Ok(None);
        }
        if let Some(footer) = reader.stored_footer()? {
            let end = footer.last_seq.get().checked_add(1);
            return Ok(end.and_then(|end| end.checked_sub(u64::from(footer.record_count))));
        }
        if ids.binary_search(&previous).is_ok() {
            match SegmentReader::open(fs.open(&segment_file_name(previous))?) {
                // A compacted segment has something else at its end.
                Ok(before) => {
                    if let Some(footer) = before.stored_footer()? {
                        let start = before.header().base_seq.get();
                        return Ok(start.checked_add(u64::from(footer.record_count)));
                    }
                }
                Err(StorageError::Segment(_)) => {} // It is damaged as well.
                Err(e) => return Err(e),
            }
        }
        reader.first_sequence()
    }

    /// Scans the ordinary segment `id`, one of `ids`. If its records cannot be read up to its footer, there are
    /// two reasons: it is the newest segment, and ends where writing stopped, or some of it is damaged. It is
    /// damaged if there is a later ordinary segment, because one is only started when the one before it is
    /// finished. The newest one can be both.
    fn scan_ordinary(
        fs: &F,
        ids: &[u64],
        id: u64,
        reader: &SegmentReader<F::File>,
        cut_at_damage: bool,
    ) -> Result<RecoveryScan, StorageError> {
        let scan = reader.scan_recovery();
        let incomplete = match &scan {
            Ok(scan) => scan.footer.is_none(),
            Err(e) => matches!(e, StorageError::RecoveredSequenceMismatch { .. }),
        };
        if !incomplete {
            return scan;
        }
        for &later in &ids[ids.partition_point(|&other| other <= id)..] {
            let next = match SegmentReader::open(fs.open(&segment_file_name(later))?) {
                Ok(next) if next.header().is_compacted() => continue,
                Ok(next) if later == id + 1 => Some(next.header().base_offset.get()),
                Err(e @ StorageError::Io(_)) => return Err(e),
                _ => None,
            };
            return match reader.scan_finished(next)? {
                Some(finished) => Ok(finished),
                None => scan,
            };
        }
        reader.scan_newest(scan, cut_at_damage)
    }

    fn recover(
        fs: F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
        ids: &[u64],
        last_id: u64,
    ) -> Result<Log<F, C>, StorageError> {
        let RecoveredChain {
            slots,
            next_base_offset,
            next_base_seq,
            durable_bytes,
            total_record_count,
            flawed,
            highest: scan,
        } = Self::scan_recover_chain(&fs, ids, config.cut_at_damage)?;
        let next_offset = Offset::new(next_base_offset);
        let next_seq = Seq::new(next_base_seq);
        // The highest segment's durable record bytes (the same term the loop added for it). It
        // is the active segment unless we roll forward below, so the sealed total starts as the
        // sum over every predecessor and the highest's bytes are added back if it gets sealed.
        let highest_record_bytes = scan.valid_end.saturating_sub(SEGMENT_HEADER_LEN as u64);
        let sealed_record_bytes = durable_bytes.saturating_sub(highest_record_bytes);

        // Seed the gauge from the PERSISTED on-disk footprint of prior recoveries (#315) BEFORE `fs`
        // moves into the log, so a clean reopen with no new corruption skip still surfaces the real
        // disk pressure the forensic copies create.
        let persisted_quarantine_bytes = crate::quarantine::persisted_bytes(&fs);

        let mut log = Log {
            fs,
            clock,
            config,
            at_rest,
            active: None,
            active_id: last_id,
            next_offset,
            next_seq,
            // Everything recovered is durable once `settle_losses` is done, so both the visible and the
            // durable head are the recovered head (#341).
            flushed_offset: next_offset,
            synced_offset: next_offset,
            segments: slots,
            sealed_record_bytes,
            total_record_count,
            recovered_truncated_bytes: 0,
            loss_report: LossReport::new(),
            loss_end: None,
            freeze_reason: None,
            // The persisted footprint (#315). This scan is best-effort and strictly read-only (a
            // missing or unreadable quarantine dir degrades to 0), so it preserves the #134 never-
            // blocks-recovery and copy-not-move properties. A new corruption skip below ADDS its
            // capture on top, so the total stays the true persisted on-disk footprint.
            quarantined_bytes: persisted_quarantine_bytes,
            // The write-amplification counters (#118) measure THIS run's append volume: a recovered
            // log starts the amplification window fresh (recovery itself writes nothing here; a
            // roll-forward below charges the new segment's header).
            logical_bytes_written: 0,
            physical_bytes_written: 0,
            // Everything recovered is durable, so there is no unsynced exposure right after recovery (#341).
            unsynced_record_bytes: 0,
            physical_bytes_written_today: 0,
            physical_write_today_day: 0,
            daily_budget_sheds: 0,
            // Resident seek indexes (#483) are never persisted: that of the active segment is taken
            // from the recovery scan below and EXTENDED as the segment appends, the others are built
            // from the durable frames when they are first read.
            segment_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
            // The compacted (sparse) seek index map (#481) is likewise resident-only: a reopen
            // rebuilds it lazily from the durable frames the first time a compacted slot is read.
            compacted_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
            time_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
            active_time_anchors: Vec::new(),
            active_time_anchor_base: 0,
            active_time_anchors_complete: false,
            sealed_readers: SealedReaderCache::new(DEFAULT_SEALED_READER_CACHE_CAP),
            // The off-actor read plane (#539) is built lazily on the first consumer `read_plane()`.
            read_plane: std::cell::RefCell::new(None),
            pending_roll: None,
            // Tiered storage (#643): the cold manifest is ATTACHED after construction by
            // `open` (which reads `cold-manifest.ckpt` if present); the backend + policy are
            // injected post-open. A never-offloaded log leaves all three at their off defaults.
            cold_manifest: None,
            cold_store: None,
            cold_config: ColdStorageConfig::default(),
            leftovers: Leftovers::from_last_run(Vec::new()),
            is_disk_full: false,
            is_urgent: false,
            producers: None,
            housekeeping_resumes_at: 0,
            fruitless_search: None,
        };

        log.settle_losses(&flawed, Some(&scan), durable_bytes)?;
        if scan.footer.is_some() {
            // Crash after sealing the highest segment but before the next was created, or a highest
            // segment that has just been finished because of its damaged records:
            // roll forward and create it, continuing the offset and sequence space. The
            // highest segment is sealed, so its record bytes join the sealed total; the new
            // active segment is empty.
            let next_id = last_id.checked_add(1).ok_or(StorageError::SegmentFull)?;
            log.sealed_record_bytes = log.sealed_record_bytes.saturating_add(highest_record_bytes);
            log.start_segment(next_id, next_seq, next_offset)?;
        } else {
            log.resume_active(last_id, &scan)?;
        }
        Ok(log)
    }

    /// Goes on writing the unsealed segment `id` where its valid records end.
    fn resume_active(&mut self, id: u64, scan: &RecoveryScan) -> Result<(), StorageError> {
        self.segment_indexes
            .get_mut()
            .insert(id, SegmentIndex::from_scan(scan));
        // The writer takes over the recovered maximum timestamp, so that the slot is still exact when this
        // segment is sealed.
        let writer = SegmentWriter::resume(
            self.fs.open(&segment_file_name(id))?,
            scan.header,
            scan.valid_end,
            u32::try_from(scan.record_count).map_err(|_| StorageError::SegmentFull)?,
            scan.last_seq,
            scan.max_timestamp_ms,
        );
        self.active = Some(self.configured(writer));
        Ok(())
    }

    /// Gives the writer of a segment the settings of this log.
    fn configured(&self, writer: SegmentWriter<F::File>) -> SegmentWriter<F::File> {
        writer.reserving(Reserving {
            full: self.config.roll_bytes(),
            others: self.sealed_record_bytes,
            min_free_bytes: self.config.min_free_bytes,
            is_urgent: self.is_urgent,
        })
    }

    /// Settles what recovery has found to be lost: the damaged records in the segments `flawed` and in the
    /// `newest` one, and what that one has behind its last record, which a crash cut off or which is damaged.
    ///
    /// Each loss is reported (#120), and damaged bytes are copied to quarantine (#134). If the log is not to be
    /// opened with new damage, or if the loss exceeds the caps (I3), this fails before it has changed a segment
    /// file: the evidence must still be there for the operator and at the next start.
    fn settle_losses(
        &mut self,
        flawed: &[RecoveryScan],
        newest: Option<&RecoveryScan>,
        durable_bytes: u64,
    ) -> Result<(), StorageError> {
        if let Some(scan) = newest {
            self.check_at_rest(&scan.header)?;
        }
        let is_new = |scan: &&RecoveryScan| scan.has_new_damage();
        for scan in flawed.iter().chain(newest).filter(is_new) {
            self.log_damage(&scan.damaged);
        }
        if self.config.damaged_segments == DamagedSegments::Refuse {
            if let Some(range) = flawed.iter().filter(is_new).flat_map(|s| &s.damaged).next() {
                return Err(StorageError::Damaged(*range));
            }
        }
        let mut losses = Vec::new();
        let new_damage = flawed.iter().chain(newest).filter(is_new);
        for range in new_damage.flat_map(|scan| &scan.damaged) {
            self.loss_end = Some(Offset::new(range.to));
            losses.push(range.loss());
        }
        if let Some(loss) = newest.and_then(RecoveryScan::tail_loss) {
            self.recovered_truncated_bytes = loss.bytes_skipped;
            self.loss_end = Some(self.next_offset);
            losses.push(loss);
        }
        let captured = crate::quarantine::quarantine_recovery_losses(
            &self.fs,
            &losses,
            self.config.max_quarantine_bytes,
        );
        if captured > 0 {
            // Not a sum, because a capture may push older ones out (#315).
            self.quarantined_bytes = crate::quarantine::persisted_bytes(&self.fs);
        }
        self.loss_report.events.append(&mut losses);
        // This comes before a segment is changed, so that the next start and the offline tools still see the damage.
        self.loss_report
            .check_recovery(durable_bytes)
            .map_err(StorageError::ExcessiveRecoveryLoss)?;

        for scan in flawed {
            if let Err(e) = self.settle_segment(scan) {
                tracing::warn!(
                    log = self.fs.location(),
                    segment = scan.header.segment_id,
                    error = %e,
                    "cannot repair the header or footer of a segment; the next start tries it again"
                );
            }
        }
        let Some(scan) = newest else {
            return Ok(());
        };
        if scan.is_flawed() {
            // Unlike above, this must not fail: without a footer, the next segment cannot be started.
            self.settle_segment(scan)?;
        }
        self.finish_newest(scan)
    }

    /// Cuts off what the newest segment has after its last record, and makes durable what it has up to there.
    ///
    /// From now on, everything that recovery has read counts as durable. After a power loss, it is. But if only the
    /// broker was killed, the system may still have to write it, and a power loss after this start would take away
    /// messages that consumers have got in the meantime, or whose repetition was confirmed to a numbered producer.
    fn finish_newest(&self, scan: &RecoveryScan) -> Result<(), StorageError> {
        let id = scan.header.segment_id;
        let file = self.fs.open(&segment_file_name(id))?;
        let synced = if scan.footer.is_none() && scan.valid_end < file.len()? {
            cut_off(&file, scan.valid_end)?;
            file.sync_all()
        } else if scan.record_count > 0 {
            file.sync_data()
        } else {
            // It can have been created right before that. The first commit syncs only the file. And once the older
            // segments are deleted, nothing but its header says where the log goes on.
            file.sync_all().and_then(|()| self.fs.sync_dir())
        };
        match synced {
            Err(e) if is_no_space(&e) => {
                tracing::warn!(
                    log = self.fs.location(),
                    segment = id,
                    error = %e,
                    "the disk is full, so the newest messages may not be durable before the next one is"
                );
                Ok(())
            }
            synced => Ok(synced?),
        }
    }

    /// Makes the header and the footer of a segment match what was found in it, and enters its damaged records
    /// into the seek index, which spares the first read from looking for them again.
    fn settle_segment(&mut self, scan: &RecoveryScan) -> Result<(), StorageError> {
        let id = scan.header.segment_id;
        if scan.stale_header {
            let file = self.fs.open(&segment_file_name(id))?;
            file.write_all_at(&scan.header.encode(), 0)?;
            file.sync_all()?;
            tracing::warn!(
                log = self.fs.location(),
                segment = id,
                "the header of a segment was damaged and has been restored"
            );
        }
        let lost = scan.damaged.iter().map(DamagedRange::records).sum::<u64>();
        if lost > 0 {
            let mut idx = SegmentIndex::from_scan(scan);
            idx.damaged.clone_from(&scan.damaged);
            self.segment_indexes.get_mut().insert(id, idx);
        }
        if let Some(footer) = scan.footer.filter(|_| scan.stale_footer) {
            let file = self.fs.open(&segment_file_name(id))?;
            write_footer(&file, &footer, scan.valid_end)?;
            if lost == 0 {
                tracing::warn!(
                    log = self.fs.location(),
                    segment = id,
                    "the footer of a segment was damaged and has been restored; no message is lost"
                );
            }
        } else if lost > 0 {
            tracing::info!(
                log = self.fs.location(),
                segment = id,
                records = lost,
                "a segment has damaged records that were given up earlier"
            );
        }
        Ok(())
    }

    /// Recovers a data directory that contains at least one COMPACTED (v2) segment (#337),
    /// resolving a possibly-overlapping offset range deterministically from the self-describing v2
    /// metadata, with NO compaction-specific repair beyond two generic file-set reconciliations and
    /// NO manifest. It is reached only when [`compaction::directory_has_compacted_segment`] is true;
    /// an all-ordinary directory takes the unchanged v1 [`Log::recover`] path.
    ///
    /// The reconciliation, in order:
    /// 1. Classify each segment as ordinary or compacted. A compacted-flagged segment whose
    ///    trailing footer/block is torn or CRC-mismatched did NOT reach its commit point: it is an
    ///    orphan from a crash before the directory fsync, discarded (unlinked).
    /// 2. A committed compacted segment is AUTHORITATIVE over every original whose offset range is
    ///    fully inside its covered range (the crash-after-commit-during-retire case): those
    ///    superseded originals are unlinked.
    /// 3. Two compacted segments never partially overlap by construction; if a crash somehow left
    ///    two with overlapping covered ranges, the HIGHER segment id (the later clean, by ADR 0002
    ///    monotonicity) wins and the lower is unlinked.
    /// 4. The surviving set (compacted segments plus uncompacted originals) is sorted by
    ///    covered/actual offset range (NOT by id, since a compacted id no longer tracks its range)
    ///    and must stitch into one offset-contiguous-at-the-segment-boundary chain; the sequence
    ///    half advances by the covered SPAN across a compacted segment, not the survivor count.
    ///
    /// The orphan-discard and superseded-original reconciliations emit NO `LossReport` event: a
    /// discarded orphan's data is fully present in the originals, and an unlinked superseded
    /// original's surviving records are present in the compacted segment, so no durable record is
    /// actually lost (the I1 to I4 invariants hold). The ONE exception (#836) is a COMMITTED
    /// compacted segment (footer + meta CRC-valid) whose BODY is corrupt: it is the sole durable
    /// copy of the survivors it covers, so it is NOT silently unlinked like a crash-before-commit
    /// orphan — it is quarantined (a forensic copy) and its covered survivor loss IS accounted in
    /// the `LossReport` (fail-closed + reported, never a silent drop).
    ///
    /// Long for the same reason [`Log::build_compacted_chain`] is: the classify MAP, the serial
    /// side-effecting FOLD (orphan unlink, #836 committed-but-corrupt quarantine + loss accounting),
    /// and the three overlap/supersede reconciliations are one cohesive procedure that does not
    /// factor below the line limit without obscuring the ordering the on-disk image depends on.
    #[allow(clippy::too_many_lines)]
    fn recover_with_compaction(
        fs: F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
        ids: &[u64],
    ) -> Result<Log<F, C>, StorageError> {
        // Step 1: classify every segment. The per-segment scan+CRC MAP runs across the same bounded
        // worker set as the v1 path (#817/#821): each id opens and CRC-walks only its own file, so
        // the classification is independent. The deterministic serial FOLD below then performs the
        // order-sensitive side effects (unlinking a crash-before-commit orphan) and pushes each
        // candidate in id order, so the surviving set and the resulting on-disk image are identical
        // to a strictly serial classification.
        enum Classified {
            /// An ordinary (v1) segment recovered to a chain candidate.
            Ordinary(OrdinaryCandidate),
            /// A committed compacted (v2) segment recovered to a chain candidate.
            Compacted(CompactedCandidate),
            /// A compacted-flagged segment with a torn/CRC-bad trailing footer or block: it did NOT
            /// reach its commit point, so the serial fold unlinks it as a crash-before-commit orphan.
            CompactedOrphan { id: u64 },
            /// #836: a COMMITTED compacted segment (its footer AND meta block both decoded
            /// CRC-VALID, proving it reached its commit point) whose BODY is corrupt (a survivor
            /// frame failed its CRC, or the footer count / body length disagrees). It is the SOLE
            /// durable copy of the survivors it covers, so it must NEVER be silently unlinked like a
            /// crash-before-commit orphan: the serial fold QUARANTINES it (a forensic copy) and
            /// accounts the covered survivor loss in the `LossReport`, then removes the poisoned live
            /// copy. Carries the survivor byte region + count estimate needed to quarantine + account
            /// the loss (the covered offset range travels on the typed error for its diagnostics).
            CompactedCorrupt {
                id: u64,
                record_region_start: u64,
                record_region_end: u64,
                record_count_estimate: u64,
            },
        }
        let classified = Self::par_scan_segments(&fs, ids, |fs, id| {
            let reader = match Self::open_segment(fs, id) {
                Ok(reader) => reader,
                Err(error) => {
                    let cut_at_damage = config.cut_at_damage;
                    let scan = Self::scan_without_header(fs, ids, id, cut_at_damage, error)?;
                    return Ok(Classified::Ordinary(OrdinaryCandidate { id, scan }));
                }
            };
            if reader.header().is_compacted() {
                // Three distinct outcomes (#836): a valid committed compacted segment (`Ok(Some)`),
                // a crash-before-commit orphan with no valid trailer (`Ok(None)`, silently unlinked
                // below because nothing was committed), and a COMMITTED-but-body-corrupt segment
                // (`Err(CorruptCompacted)`: footer+meta CRC-valid but the body is bit-rotted / count
                // -inconsistent). The last is the sole durable copy of acked survivors, so it must be
                // QUARANTINED + reported, never conflated with the orphan unlink.
                match reader.scan_compacted() {
                    Ok(Some(scan)) => Ok(Classified::Compacted(CompactedCandidate {
                        id,
                        record_count: scan.records.len() as u64,
                        max_timestamp_ms: scan.max_timestamp_ms,
                        cover: CompactedCover {
                            covered_base_offset: scan.meta.covered_base_offset,
                            covered_end_offset: scan.meta.covered_end_offset,
                            covered_base_seq: scan.meta.covered_base_seq,
                            covered_end_seq: scan.meta.covered_end_seq,
                        },
                        valid_end: scan.valid_end,
                    })),
                    Ok(None) => Ok(Classified::CompactedOrphan { id }),
                    Err(StorageError::CorruptCompacted {
                        segment_id: _,
                        covered_base_offset: _,
                        covered_end_offset: _,
                        record_region_start,
                        record_region_end,
                        record_count_estimate,
                    }) => Ok(Classified::CompactedCorrupt {
                        id,
                        record_region_start,
                        record_region_end,
                        record_count_estimate,
                    }),
                    Err(e) => Err(e),
                }
            } else {
                let scan = Self::scan_ordinary(fs, ids, id, &reader, config.cut_at_damage)?;
                Ok(Classified::Ordinary(OrdinaryCandidate { id, scan }))
            }
        });
        let mut ordinaries: Vec<OrdinaryCandidate> = Vec::new();
        let mut compacteds: Vec<CompactedCandidate> = Vec::new();
        // #836: loss events for any COMMITTED-but-body-corrupt compacted segment quarantined below,
        // carried into `build_compacted_chain` so they land in the recovered log's `LossReport` and
        // are subject to the I3 bounded-loss caps alongside any active-segment torn tail.
        let mut corrupt_losses: Vec<LossEvent> = Vec::new();
        // The segments that turn out not to be needed. They are deleted once it is certain that the log can
        // be opened without them.
        let mut leftovers = Vec::new();
        for c in classified {
            match c? {
                Classified::Ordinary(o) => ordinaries.push(o),
                Classified::Compacted(cc) => compacteds.push(cc),
                // A compacted-flagged segment with a torn/CRC-bad trailing footer or block did NOT reach
                // its commit point: discard it as a crash-before-commit orphan. Nothing was committed, so
                // the originals remain authoritative and this is not a loss.
                Classified::CompactedOrphan { id } => leftovers.push(id),
                Classified::CompactedCorrupt {
                    id,
                    record_region_start,
                    record_region_end,
                    record_count_estimate,
                } => {
                    // #836: a COMMITTED compacted segment (footer+meta CRC-valid) whose body is
                    // corrupt is the SOLE durable copy of the survivors it covers, so it must NEVER
                    // be silently unlinked like a crash-before-commit orphan. Fail closed exactly as
                    // the active-segment corruption path does: COPY the poisoned survivor region into
                    // the forensic quarantine store, account the covered survivor loss in the
                    // `LossReport`, THEN remove the poisoned live copy so it is neither re-triggered
                    // every boot nor served as truth. The reason is `CorruptRecordBody` (a survivor
                    // record can no longer be trusted): it counts as data loss and is quarantined,
                    // the same boundary the active-segment skip uses.
                    let event = LossEvent::span(
                        id,
                        record_region_start,
                        record_region_end,
                        record_count_estimate.max(1),
                        ReasonCode::CorruptRecordBody,
                    );
                    // Forensic COPY (never a silent drop), best-effort: a quarantine IO failure never
                    // blocks recovery, exactly like the active-segment corruption skip.
                    if let Ok(source) = fs.open(&segment_file_name(id)) {
                        let _ = crate::quarantine::quarantine_corrupt_span(
                            &fs,
                            &source,
                            &event,
                            config.max_quarantine_bytes,
                        );
                    }
                    corrupt_losses.push(event);
                    // The poisoned live copy goes like an orphan, but only once the loss is preserved
                    // (quarantine) and reported (LossReport), so it is never a SILENT drop.
                    leftovers.push(id);
                }
            }
        }

        // Step 3: two compacted segments with overlapping covered ranges => higher id wins.
        compacteds.sort_by(|a, b| {
            a.cover
                .covered_base_offset
                .cmp(&b.cover.covered_base_offset)
        });
        let mut keep_compacted: Vec<CompactedCandidate> = Vec::new();
        for cand in compacteds {
            if let Some(prev) = keep_compacted.last() {
                let overlaps = cand.cover.covered_base_offset < prev.cover.covered_end_offset;
                if overlaps {
                    // The higher id is the later clean (ADR 0002 monotonicity): keep it, drop the
                    // lower. Because we iterate in covered-base order, `prev` is the lower base; the
                    // overlap tie-break is by id.
                    if cand.id > prev.id {
                        leftovers.extend(keep_compacted.pop().map(|dropped| dropped.id));
                        keep_compacted.push(cand);
                    } else {
                        leftovers.push(cand.id);
                    }
                    continue;
                }
            }
            keep_compacted.push(cand);
        }

        // Step 2: drop any ordinary segment fully inside some surviving compacted segment's covered
        // range (a superseded original from a crash mid-retire). Its surviving records are present in
        // the compacted segment, so this is not a loss.
        let mut keep_ordinary: Vec<OrdinaryCandidate> = Vec::new();
        for ord in ordinaries {
            let superseded = keep_compacted.iter().any(|c| {
                ord.base_offset() >= c.cover.covered_base_offset
                    && ord.end_offset() <= c.cover.covered_end_offset
            });
            if superseded {
                leftovers.push(ord.id);
            } else {
                keep_ordinary.push(ord);
            }
        }
        if !leftovers.is_empty() {
            // A broker that was killed may not have made durable yet what is to replace the others.
            for compacted in &keep_compacted {
                fs.open(&segment_file_name(compacted.id))?.sync_all()?;
            }
        }

        // Step 4: build the reconciled, offset-ordered slot list and verify the chain stitches at
        // segment boundaries. Each entry carries its covered/actual base and end so the continuity
        // check uses the covered span across a compacted segment. Any #836 committed-but-corrupt
        // loss events are threaded in so they land in the recovered log's `LossReport`.
        Self::build_compacted_chain(
            fs,
            clock,
            config,
            at_rest,
            ReconciledSegments {
                ordinaries: keep_ordinary,
                compacteds: keep_compacted,
                corrupt_losses,
                leftovers: Leftovers::from_last_run(leftovers),
            },
        )
    }

    /// Stitches the reconciled ordinary + compacted candidate set into the recovered [`Log`],
    /// validating offset-and-sequence continuity at every segment boundary (the covered span across
    /// a compacted segment, the dense span across an ordinary one), recovering the active segment's
    /// torn tail or rolling it forward, and seeding the running totals. Split out of
    /// [`Log::recover_with_compaction`] to keep each function focused. It mirrors the structure of
    /// the v1 [`Log::recover`], which is itself long: the chain walk, the active-segment torn-tail or
    /// roll-forward, and the I3 cap check are one cohesive recovery procedure that does not factor
    /// cleanly below the line limit without obscuring it.
    #[allow(clippy::too_many_lines)]
    fn build_compacted_chain(
        fs: F,
        clock: C,
        config: LogConfig,
        at_rest: AtRestCrypto,
        segments: ReconciledSegments,
    ) -> Result<Log<F, C>, StorageError> {
        // A reconciled chain entry, sorted by covered/actual base offset.
        enum Entry {
            Ordinary(OrdinaryCandidate),
            Compacted(CompactedCandidate),
        }
        let ReconciledSegments {
            ordinaries,
            compacteds,
            corrupt_losses,
            leftovers,
        } = segments;
        let mut entries: Vec<Entry> = Vec::with_capacity(ordinaries.len() + compacteds.len());
        entries.extend(ordinaries.into_iter().map(Entry::Ordinary));
        entries.extend(compacteds.into_iter().map(Entry::Compacted));
        // Sort by covered/actual base offset; the id no longer proxies offset order.
        entries.sort_by_key(|e| match e {
            Entry::Ordinary(o) => o.base_offset(),
            Entry::Compacted(c) => c.cover.covered_base_offset,
        });

        let mut slots: Vec<SegmentSlot> = Vec::with_capacity(entries.len());
        let mut next_base_offset = 0u64;
        let mut next_base_seq = 0u64;
        let mut durable_bytes = 0u64;
        let mut total_record_count = 0u64;
        // The highest-offset-range ORDINARY entry is the active segment candidate; track its index.
        let mut active_ordinary: Option<OrdinaryCandidate> = None;
        let mut flawed = Vec::new();
        let total = entries.len();
        for (i, entry) in entries.into_iter().enumerate() {
            let is_last = i + 1 == total;
            // The covered/actual base and end, plus the sequence span, for the continuity check.
            let (base_offset, base_seq, end_offset, end_seq, rec_count, max_ts, valid_end, id) =
                match &entry {
                    Entry::Ordinary(o) => {
                        let base_seq = o.scan.header.base_seq.get();
                        (
                            o.base_offset(),
                            base_seq,
                            o.end_offset(),
                            base_seq.saturating_add(o.scan.record_count),
                            o.scan.record_count,
                            o.scan.max_timestamp_ms,
                            o.scan.valid_end,
                            o.id,
                        )
                    }
                    Entry::Compacted(c) => (
                        c.cover.covered_base_offset,
                        c.cover.covered_base_seq,
                        c.cover.covered_end_offset,
                        c.cover.covered_end_seq,
                        c.record_count,
                        c.max_timestamp_ms,
                        c.valid_end,
                        c.id,
                    ),
                };
            if i > 0 && (base_offset != next_base_offset || base_seq != next_base_seq) {
                return Err(StorageError::SegmentChainBroken {
                    segment_id: id,
                    expected_base_offset: next_base_offset,
                    found_base_offset: base_offset,
                    expected_base_seq: next_base_seq,
                    found_base_seq: base_seq,
                });
            }
            // Every NON-final ordinary segment must be sealed (the same rule v1 recovery applies).
            // A compacted segment is always born sealed, so it is always allowed mid-chain.
            if let Entry::Ordinary(o) = &entry {
                if !is_last && o.scan.footer.is_none() {
                    return Err(StorageError::UnsealedPredecessor { segment_id: o.id });
                }
            }
            // Advance the offset/seq expectation by the COVERED span (which, for an ordinary
            // segment, reduces to the dense span). The durable-bytes and count totals charge the
            // actual on-disk record region and survivor/record count, not the covered span.
            next_base_offset = end_offset;
            next_base_seq = end_seq;
            let record_bytes = valid_end.saturating_sub(SEGMENT_HEADER_LEN as u64);
            durable_bytes = durable_bytes.saturating_add(record_bytes);
            total_record_count = total_record_count.saturating_add(rec_count);

            let slot = SegmentSlot {
                id,
                base_offset,
                record_count: rec_count,
                max_timestamp_ms: max_ts,
                record_bytes,
                compacted_covered: match &entry {
                    Entry::Ordinary(_) => None,
                    Entry::Compacted(c) => Some(c.cover),
                },
            };
            slots.push(slot);

            // The active segment is the highest-offset-range ORDINARY entry. A compacted segment is
            // never active. We track the last ordinary entry seen; because entries are offset-sorted
            // and the active ordinary segment has the highest range, the LAST ordinary entry is it.
            if let Entry::Ordinary(o) = entry {
                let finished = active_ordinary.replace(o).map(|o| o.scan);
                flawed.extend(finished.filter(RecoveryScan::is_flawed));
            }
        }

        let next_offset = Offset::new(next_base_offset);
        let next_seq = Seq::new(next_base_seq);
        let persisted_quarantine_bytes = crate::quarantine::persisted_bytes(&fs);
        // The active segment's on-disk record bytes are subtracted back out of the sealed total only
        // when the active segment is an unsealed ordinary one (it is the WAL, not a sealed
        // predecessor). If the highest entry is a SEALED segment we roll forward (no active record
        // bytes to subtract).
        let active = active_ordinary;
        let unsealed = active
            .as_ref()
            .map(|a| &a.scan)
            .filter(|scan| scan.footer.is_none());
        let active_record_bytes = unsealed.map_or(0, |scan| {
            scan.valid_end.saturating_sub(SEGMENT_HEADER_LEN as u64)
        });
        let sealed_record_bytes = durable_bytes.saturating_sub(active_record_bytes);

        let mut log = Log {
            fs,
            clock,
            config,
            at_rest,
            active: None,
            active_id: active.as_ref().map_or(0, |a| a.id),
            next_offset,
            next_seq,
            flushed_offset: next_offset,
            synced_offset: next_offset,
            segments: slots,
            sealed_record_bytes,
            total_record_count,
            recovered_truncated_bytes: 0,
            loss_report: LossReport::new(),
            loss_end: None,
            freeze_reason: None,
            quarantined_bytes: persisted_quarantine_bytes,
            logical_bytes_written: 0,
            physical_bytes_written: 0,
            unsynced_record_bytes: 0,
            physical_bytes_written_today: 0,
            physical_write_today_day: 0,
            daily_budget_sheds: 0,
            // Resident seek indexes (#483) are built lazily on the read path; recovery (including
            // the compaction-aware path) starts them empty. Compacted (v2, sparse) segments are
            // never indexed here — they keep the v2 scan read path.
            segment_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
            // The compacted (sparse) seek index map (#481) starts empty and is filled lazily on the
            // read path; the recovered chain may include compacted segments, indexed on first read.
            compacted_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
            time_indexes: std::cell::RefCell::new(std::collections::HashMap::new()),
            active_time_anchors: Vec::new(),
            active_time_anchor_base: 0,
            active_time_anchors_complete: false,
            sealed_readers: SealedReaderCache::new(DEFAULT_SEALED_READER_CACHE_CAP),
            // The off-actor read plane (#539) is built lazily on the first consumer `read_plane()`.
            read_plane: std::cell::RefCell::new(None),
            pending_roll: None,
            // Tiered storage (#643): the cold manifest is ATTACHED after construction by
            // `open` (which reads `cold-manifest.ckpt` if present); the backend + policy are
            // injected post-open. A never-offloaded log leaves all three at their off defaults.
            cold_manifest: None,
            cold_store: None,
            cold_config: ColdStorageConfig::default(),
            leftovers,
            is_disk_full: false,
            is_urgent: false,
            producers: None,
            housekeeping_resumes_at: 0,
            fruitless_search: None,
        };

        // #836: record the covered survivor loss of any COMMITTED-but-corrupt compacted segment the
        // reconciliation quarantined + removed above. These are real DATA-loss events (unlike the
        // orphan/superseded unlinks, which lose nothing), so they must show up in the recovered
        // log's `LossReport` and be subject to the I3 bounded-loss caps below, exactly like an
        // active-segment corruption skip. The forensic bytes were already copied to `quarantine/`
        // during the fold; `quarantined_bytes` was seeded from `persisted_bytes` above, which
        // already reflects them.
        if !corrupt_losses.is_empty() {
            log.loss_end = Some(next_offset);
        }
        for event in corrupt_losses {
            log.loss_report.push(event);
        }

        // The orphan and superseded segments lose nothing, because their data is present elsewhere.
        log.settle_losses(&flawed, active.as_ref().map(|a| &a.scan), durable_bytes)?;
        if let Err(e) = log.finish_deletions() {
            tracing::warn!(
                log = log.fs.location(),
                error = %e,
                "cannot delete segments that are no longer needed; it is tried again later"
            );
        }
        match active {
            // The highest-range entry is an UNSEALED ordinary segment: it is the active WAL. Resume appending
            // at the valid prefix end, exactly as the v1 recovery does.
            Some(a) if a.scan.footer.is_none() => log.resume_active(a.id, &a.scan)?,
            // The highest-range entry is a SEALED ordinary segment (a crash after sealing but before
            // the next was created, or one that has just been finished because of its damaged records),
            // or there is no ordinary segment at all (every surviving segment is compacted): roll
            // forward into a fresh active segment, continuing the offset and sequence space.
            _ => {
                let next_id = log.next_fresh_segment_id()?;
                log.start_segment(next_id, next_seq, next_offset)?;
            }
        }
        Ok(log)
    }

    /// Creates a fresh segment `id` with the given base, makes it durable (header sync
    /// plus dir sync), and installs it as the active segment.
    ///
    /// If the disk is full, that is put off as at any other roll, so that the log can be opened: its records can
    /// be read, and deleting some of them makes room.
    fn start_segment(
        &mut self,
        id: u64,
        base_seq: Seq,
        base_offset: Offset,
    ) -> Result<(), StorageError> {
        let created = self.create_segment(id, base_seq, base_offset);
        let durable = created.and_then(|mut writer| {
            self.make_durable(&mut writer)?;
            Ok(writer)
        });
        match durable {
            Err(e @ StorageError::DiskFull(_)) => {
                let roll = PendingRoll {
                    id,
                    base_seq,
                    base_offset,
                };
                self.put_off_roll(roll, &e);
            }
            durable => self.install_started_segment(durable?, id, base_offset),
        }
        Ok(())
    }

    /// Creates the file of the segment `id` and writes its header, which is not durable yet.
    ///
    /// Nothing may come before the header, not even the reservation of space for the records. A crash then
    /// leaves the file with its header, or shorter than one. That is how [`Log::bad_trailing_segment`] knows
    /// that there was never a record in it.
    fn create_segment(
        &self,
        id: u64,
        base_seq: Seq,
        base_offset: Offset,
    ) -> Result<SegmentWriter<F::File>, StorageError> {
        // At-rest encryption (#780 phase 2): a FRESH active segment is created ENCRYPTED whenever an
        // at-rest write key is configured, so its header carries the `SEGMENT_FLAG_ENCRYPTED` flag (set
        // here so the IN-MEMORY header matches the on-disk `encode_encrypted` header) and every append
        // AEAD-encrypts under the deterministic `segment_id || record_ordinal` nonce. `segment_id` is
        // fresh and never recycled (ADR-0002) and the per-segment ordinal starts at 0, so the nonce is
        // unique across the log's life. `flags == 0` (plaintext) is the byte-identical default.
        let flags = if self.at_rest.writes_encrypted() {
            SEGMENT_FLAG_ENCRYPTED
        } else {
            0
        };
        let header = SegmentHeader {
            segment_id: id,
            base_seq,
            base_offset,
            created_unix_ms: self.clock.now_unix_millis(),
            flags,
        };
        let file = self.fs.create_new(&segment_file_name(id))?;
        // `create_encrypted` needs the `Arc`, so clone the write context (cheap `Arc` bump).
        #[cfg(feature = "encryption")]
        if let Some(crypto) = self.at_rest.crypto.clone() {
            return SegmentWriter::create_encrypted(file, header, crypto);
        }
        SegmentWriter::create(file, header)
    }

    /// Makes the header of a new segment and its directory entry durable. The space for its records comes
    /// later, when there are some ([`SegmentWriter::reserving`]).
    fn make_durable(&self, writer: &mut SegmentWriter<F::File>) -> Result<(), StorageError> {
        writer.sync()?;
        self.fs.sync_dir()?;
        Ok(())
    }

    /// Installs a freshly created + durably-headered active segment into the in-memory log state: the
    /// active writer, its id, its (empty) retention slot, and its empty resident seek index, and
    /// charges the header's physical write volume. The IO half (create + header/dir
    /// fsync) is done by the caller ([`start_segment`](Log::start_segment) or
    /// [`create_or_defer_segment`](Log::create_or_defer_segment)); this is the infallible commit that
    /// makes the new segment the active one once it is durable.
    fn install_started_segment(
        &mut self,
        writer: SegmentWriter<F::File>,
        id: u64,
        base_offset: Offset,
    ) {
        // The segment header is physical write volume an SSD/eMMC wear model charges (#118): the
        // 64-byte header is on disk now (the `sync` above made it durable). Counted here, after the
        // create succeeded, so a failed create never inflates the physical-bytes total.
        self.charge_physical(SEGMENT_HEADER_LEN as u64);
        self.active = Some(self.configured(writer));
        self.active_id = id;
        // A fresh active segment starts empty; its per-segment retention metadata is filled in
        // when it is later sealed on a roll (from the writer's running totals).
        self.segments.push(SegmentSlot {
            id,
            base_offset: base_offset.get(),
            record_count: 0,
            max_timestamp_ms: 0,
            record_bytes: 0,
            // A freshly started active segment is always an ordinary (v1) segment; only the
            // off-hot-path cleaner ever writes a compacted segment, and it never becomes active.
            compacted_covered: None,
        });
        // Seed an EMPTY resident seek index (#483, sparse #537) for the new active segment: appends
        // EXTEND it in lockstep (so the consume hot path hits the cache without ever rebuilding), and
        // its `valid_end` tracks the writer's flushed prefix. A fresh segment holds no records yet, so
        // `valid_end` is the header end and the first appended frame (which starts AT the header end)
        // is the first anchor. The id is fresh (ADR 0002), so no stale entry can exist.
        self.segment_indexes.get_mut().insert(
            id,
            SegmentIndex::new(base_offset.get(), 0, SEGMENT_HEADER_LEN as u64, Vec::new()),
        );
        // Reset the ACTIVE segment's accumulating `.tindex` anchors (#772): a fresh segment starts
        // empty and its anchors are COMPLETE from the base, so appends extend them in lockstep and a
        // seek into the still-active segment bounds its scan. (A resumed post-recovery segment does
        // NOT pass through here; it leaves its anchors incomplete so an active-segment seek scans.)
        self.active_time_anchors = Vec::new();
        self.active_time_anchor_base = base_offset.get();
        self.active_time_anchors_complete = true;
    }

    /// The next FRESH segment id, strictly greater than any id ever used: `max(active_id, the
    /// highest slot id) + 1`. With compaction (#337) a compacted segment carries a HIGH id but a LOW
    /// covered range, so the highest slot id can exceed `active_id`; a fresh id must clear it to
    /// honor ADR 0002 (ids never recycled). For a plain log the max id is `active_id`, so this is
    /// `active_id + 1`. The id of a file that is still to be deleted is taken, too: that would otherwise
    /// delete the new segment.
    fn next_fresh_segment_id(&self) -> Result<u64, StorageError> {
        let highest = self
            .segments
            .iter()
            .map(|s| s.id)
            .chain(self.leftovers.ids.iter().copied())
            .max()
            .unwrap_or(self.active_id)
            .max(self.active_id);
        highest.checked_add(1).ok_or(StorageError::SegmentFull)
    }

    /// Seals the active segment and starts the next one, continuing the offset and
    /// sequence space. The old segment is sealed (durable footer) BEFORE the new segment
    /// becomes discoverable, so a crash in between is recovered by rolling forward.
    ///
    /// # Errors
    /// Returns [`StorageError::DiskFull`] if there is no space for one of the two. The log goes on where this
    /// has stopped as soon as there is: either the old segment is still the active one, or the next write
    /// starts the new one.
    fn roll(&mut self) -> Result<(), StorageError> {
        // The next active segment id is strictly greater than ANY id ever used (ADR 0002), which now
        // includes COMPACTED segments (#337): a compacted segment took a FRESH high id, so the
        // active roll must skip past it rather than collide with `active_id + 1`. A plain log (no
        // compacted segment) has `active_id` as the max id, so this reduces to `active_id + 1`.
        let next_id = self.next_fresh_segment_id()?;
        // Take the active writer out and seal it. A failed seal freezes the writer and surfaces
        // `WriterFrozen` (the fatal, never-retried state) rather than the raw IO error, so the
        // in-flight produce ends its session instead of retrying against a dead writer. Only a full disk
        // does not: it is found out before the barrier, so the segment can still take records.
        match self.active_mut()?.put_footer() {
            Ok(_) => {}
            Err(e @ StorageError::DiskFull(_)) => return Err(e),
            Err(e) => return Err(self.freeze("finishing a segment failed", &e)),
        }
        let old = self.active.take().ok_or(StorageError::WriterFrozen)?;
        // The segment about to be sealed contributes its record bytes to the sealed total, so
        // the live durable-record-bytes total stays O(1) without rescanning every segment.
        let old_record_bytes = old.write_pos().saturating_sub(SEGMENT_HEADER_LEN as u64);
        // Freeze the sealed segment's retention metadata into its slot from the writer's running
        // totals, so the count- and time-retention reaper can consult it O(1) (no file rescan).
        // The active segment is always the LAST slot (the most recent `start_segment` pushed it).
        let old_record_count = u64::from(old.record_count());
        let old_max_timestamp_ms = old.max_timestamp_ms();
        if let Some(slot) = self.segments.last_mut() {
            slot.record_count = old_record_count;
            slot.max_timestamp_ms = old_max_timestamp_ms;
            slot.record_bytes = old_record_bytes;
        }
        if let Err(e) = old.finish() {
            return Err(self.freeze("finishing a segment failed", &e));
        }
        // The seal flushed and fsynced every pending byte, so the just-sealed segment's whole record
        // region is now in the file: raise ITS resident seek index `flushed_end` to its full
        // `valid_end` so a read of this now-sealed predecessor seeks over its entire prefix (#537).
        // Done by the OLD active id, BEFORE `start_segment` repoints `active_id` to the new segment.
        if let Some(idx) = self.segment_indexes.borrow_mut().get_mut(&self.active_id) {
            idx.flushed_end = idx.valid_end;
        }
        // NOTE (#772): the `.tindex` timestamp sidecar is DELIBERATELY NOT written here on the roll.
        // Writing a derived sidecar on the produce/roll hot path would add fsync + directory IO that
        // perturbs the byte-identity, determinism, and fault-injection (op-counting) conformance
        // gates over produce/recovery, and would make the on-disk image depend on whether a segment
        // was produced in one run or resumed across a restart. Instead the sidecar is built and
        // fsynced LAZILY the first time the segment is actually seeked by time (see
        // [`Log::load_or_rebuild_tindex`]), from a deterministic scan of the durable frames — so a
        // pure offset-only workload writes no sidecars and stays byte-identical to before the feature.
        // The segment footer is durable physical write volume (#118): `seal` wrote and fsynced the
        // 32-byte footer, so charge it to the wear total here (the per-record frames and this
        // segment's header were charged on append and `start_segment`).
        self.charge_physical(SEGMENT_FOOTER_LEN as u64);
        self.sealed_record_bytes = self.sealed_record_bytes.saturating_add(old_record_bytes);
        // Sealing fsynced every record in the old segment, so both the visible and the DURABLE
        // head advance to the start of the new segment even without an explicit sync. Advancing
        // `synced_offset` here is what bounds a relaxed level's loss to the open segment's unsynced
        // tail: a roll is a real durability barrier, so every record up to it is durable (#341). These
        // reflect the SEAL (already durable), so they hold even if the create below is deferred by a
        // transient fault (#867): the durable head is `next_offset` the moment the predecessor sealed.
        self.flushed_offset = self.next_offset;
        self.synced_offset = self.next_offset;
        // The seal made every previously-unsynced record durable and the new active segment is empty,
        // so the at-risk exposure resets to zero: this is what bounds the relaxed levels' loss to at
        // most one open segment's worth of records (#341, #379).
        self.unsynced_record_bytes = 0;
        // Create the next active segment. The predecessor is already durably sealed, so a failure
        // here loses NO data and must not permanently freeze the writer on a TRANSIENT resource fault
        // (EMFILE / a short ENOSPC at the roll boundary, #867): `create_or_defer_segment` records a
        // pending roll and surfaces the raw, NON-FATAL error, and the next write retries the create.
        let result = self.create_or_defer_segment(next_id, self.next_seq, self.next_offset);
        // A roll SEALED a segment: the sealed set changed, so REPUBLISH the whole off-actor read
        // plane (#539) — the new immutable sealed snapshot FIRST (Release), then the new frontier
        // (Release). After this the just-sealed segment is served lock-free off-actor; before it the
        // active-tail fallback served those same records, so consume behavior is identical across the
        // seal. A no-op if no consumer has built the plane. Done AFTER the create so the new active
        // slot is installed first (so `build_sealed_descriptor` includes the just-sealed predecessor
        // in the sealed prefix); on a DEFERRED roll there is no active slot and the predecessor is
        // served as a fully-sealed prefix (#867).
        self.republish_read_plane();
        result
    }

    /// Creates the next active segment for a roll, distinguishing a TRANSIENT create fault (defer and
    /// retry) from a genuine DURABILITY-BARRIER fault (freeze), so a recoverable resource fault no
    /// longer permanently freezes the writer (#867).
    ///
    /// The predecessor was already sealed and fsynced before this is reached, so NOTHING here can lose
    /// durable data, and reads keep serving off the sealed plane regardless of the outcome:
    /// - **Create phase** ([`Log::create_segment`]): a failure is a transient resource
    ///   fault (EMFILE from fd exhaustion, a full disk, EINTR). Record a [`PendingRoll`] and return the
    ///   error, which is NOT [`StorageError::WriterFrozen`], so [`EngineError::is_fatal`] is false and the
    ///   writer stays RESUMABLE: the next write retries via [`ensure_writable`](Log::ensure_writable), so
    ///   the writer resumes once the fault clears.
    /// - **Durability-barrier phase** ([`Log::make_durable`]): a failure means the disk cannot make
    ///   even the 64-byte header durable, which is a genuine durability fault, so FREEZE
    ///   ([`StorageError::WriterFrozen`]), exactly as a failed sync on the append path does, so a dead
    ///   disk is surfaced fail-stop to health rather than retried forever. Two errors are as harmless as above,
    ///   because the file has no record yet that could be lost: a full disk, which some file systems notice only
    ///   here, and too many open files, because it takes one more to sync the directory.
    ///
    /// Any partial orphan from a prior failed attempt is removed first so the retry's `create_new`
    /// cannot collide on the id; the orphan holds nothing durable (the predecessor is already sealed),
    /// so the remove is safe and best-effort.
    fn create_or_defer_segment(
        &mut self,
        id: u64,
        base_seq: Seq,
        base_offset: Offset,
    ) -> Result<(), StorageError> {
        let _ = self.fs.remove(&segment_file_name(id));
        let roll = PendingRoll {
            id,
            base_seq,
            base_offset,
        };
        // Create phase: a failure is transient, so DEFER (the predecessor is durably sealed, no loss).
        let mut writer = match self.create_segment(id, base_seq, base_offset) {
            Ok(writer) => writer,
            Err(e) => {
                self.put_off_roll(roll, &e);
                return Err(e);
            }
        };
        // Durability-barrier phase — a failure is a genuine durability fault: FREEZE. Clear any
        // pending roll so the freeze is TERMINAL even when this is a retry of a previously-deferred
        // roll, matching `WriterFrozen`'s "fatal, never-retried" contract (a later write must not
        // resume it via `ensure_writable`). The orphan new segment is recovered at boot (#868).
        match self.make_durable(&mut writer) {
            Ok(()) => {}
            Err(e) if matches!(e, StorageError::DiskFull(_)) || e.is_too_many_files() => {
                self.put_off_roll(roll, &e);
                return Err(e);
            }
            Err(e) => return Err(self.freeze("flushing a new segment to disk failed", &e)),
        }
        // Durable: install the new active segment and clear the pending roll.
        self.install_started_segment(writer, id, base_offset);
        if self.pending_roll.take().is_some() {
            tracing::info!(
                log = self.fs.location(),
                segment = id,
                "started the next segment; writes resume"
            );
        }
        Ok(())
    }

    /// Remembers that the segment of `roll` could not be created, so that every write tries again.
    fn put_off_roll(&mut self, roll: PendingRoll, error: &dyn std::fmt::Display) {
        let _ = self.fs.remove(&segment_file_name(roll.id));
        if self.pending_roll.replace(roll).is_none() {
            tracing::error!(
                log = self.fs.location(),
                segment = roll.id,
                %error,
                "cannot start the next segment; writes are refused until it succeeds"
            );
        }
    }

    /// Completes a roll whose active-segment creation was deferred by a transient fault (#867), so
    /// the writer resumes once the fault clears. A no-op when no roll is pending (the steady state).
    /// Called before everything that needs the active segment: if the deferred create still fails it returns
    /// the (non-fatal) error and stays pending, so the write is refused without freezing.
    fn ensure_writable(&mut self) -> Result<(), StorageError> {
        if let Some(p) = self.pending_roll {
            self.create_or_defer_segment(p.id, p.base_seq, p.base_offset)?;
        }
        Ok(())
    }

    /// Whether there is an active segment for a commit to flush. Without one, the last roll has made all records
    /// durable, so there is nothing left to do, and the commit has succeeded.
    ///
    /// It tries to complete a deferred roll, too, because the records after this one need it.
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if the writer is frozen, or if this freezes it.
    fn has_active_to_flush(&mut self) -> Result<bool, StorageError> {
        match self.ensure_writable() {
            Err(_) if self.pending_roll.is_some() => Ok(false),
            result => {
                result?;
                self.active().map(|_| true)
            }
        }
    }

    fn active(&self) -> Result<&SegmentWriter<F::File>, StorageError> {
        self.active.as_ref().ok_or(StorageError::WriterFrozen)
    }

    fn active_mut(&mut self) -> Result<&mut SegmentWriter<F::File>, StorageError> {
        self.active.as_mut().ok_or(StorageError::WriterFrozen)
    }

    /// Stops all writing to this log until it is opened again, and says why.
    ///
    /// For a failed durability barrier: the operating system may have thrown away what it could not
    /// write, so a barrier that succeeds afterwards proves nothing.
    fn freeze(&mut self, failed: &str, error: &dyn std::fmt::Display) -> StorageError {
        self.active = None;
        self.pending_roll = None;
        if self.freeze_reason.is_none() {
            let reason = format!("{failed}: {error}");
            tracing::error!(
                log = self.fs.location(),
                reason,
                "writes to this log have stopped until the broker is restarted"
            );
            self.freeze_reason = Some(reason);
        }
        StorageError::WriterFrozen
    }

    /// Why the writer is frozen, if it is.
    #[must_use]
    pub fn freeze_reason(&self) -> Option<&str> {
        self.freeze_reason.as_deref()
    }

    /// Charges `bytes` of real physical write volume to BOTH the process-lifetime
    /// `physical_bytes_written` total and the per-UTC-day `physical_bytes_written_today` accumulator
    /// (the daily-write-budget meter), rolling the today-meter over to zero first if the clock seam
    /// has crossed into a new UTC day (#118). The day index is `now_unix_millis / 86_400_000`,
    /// measured on the injected clock seam so the deterministic simulation stays reproducible (no
    /// wall-clock read). Saturating; never panics.
    fn charge_physical(&mut self, bytes: u64) {
        self.roll_physical_day_if_needed();
        self.physical_bytes_written = self.physical_bytes_written.saturating_add(bytes);
        self.physical_bytes_written_today = self.physical_bytes_written_today.saturating_add(bytes);
    }

    /// The current UTC day index on the clock seam: `now_unix_millis / 86_400_000`.
    fn current_utc_day(&self) -> u64 {
        const MILLIS_PER_DAY: u64 = 24 * 60 * 60 * 1000;
        self.clock.now_unix_millis() / MILLIS_PER_DAY
    }

    /// Resets the per-day physical-write meter to zero when the clock seam has advanced to a new UTC
    /// day, so the daily write budget (#118) refreshes each day with no background timer. A no-op
    /// within the same day. Idempotent.
    fn roll_physical_day_if_needed(&mut self) {
        let day = self.current_utc_day();
        if day != self.physical_write_today_day {
            self.physical_write_today_day = day;
            self.physical_bytes_written_today = 0;
        }
    }

    /// The log's current total durable RECORD bytes: the sealed predecessors' record bytes
    /// plus the active segment's (`write_pos - SEGMENT_HEADER_LEN`). This is the same quantity
    /// recovery sums as `durable_bytes` and the one [`LogConfig::max_total_bytes`] caps. Cheap
    /// (O(1)): it reads the running sealed total, never rescanning every segment. A frozen
    /// writer has no active segment, so its active term is zero.
    #[must_use]
    pub fn durable_record_bytes(&self) -> u64 {
        self.sealed_record_bytes
            .saturating_add(self.active_record_bytes())
    }

    fn active_record_bytes(&self) -> u64 {
        self.active.as_ref().map_or(0, |w| {
            w.write_pos().saturating_sub(SEGMENT_HEADER_LEN as u64)
        })
    }

    /// Whether the log has reached its size limit ([`LogConfig::max_total_bytes`]). It takes no more messages
    /// then until some are deleted.
    #[must_use]
    pub fn is_at_capacity(&self) -> bool {
        let limit = self.config.max_total_bytes;
        limit != 0 && self.durable_record_bytes() >= limit
    }

    /// The log's total durable RECORD COUNT across every segment (sealed predecessors and the
    /// active one). This is the quantity the count-retention bound ([`RetentionBounds::max_messages`])
    /// is measured against. Cheap (O(1)): it reads the running total maintained on append and
    /// reap, never rescanning every segment. It matches a fresh reopen's recomputed count.
    #[must_use]
    pub fn durable_record_count(&self) -> u64 {
        self.total_record_count
    }

    /// The total LOGICAL bytes appended since this log was opened (#118): the sum of each record's
    /// user payload (key + headers + payload), EXCLUDING all framing. The denominator of the flash
    /// write-amplification ratio. Process-lifetime monotonic (a reap never lowers it). Exposed as
    /// the `ironbus_logical_bytes_written` counter on `/metrics`.
    #[must_use]
    pub fn logical_bytes_written(&self) -> u64 {
        self.logical_bytes_written
    }

    /// The total PHYSICAL bytes appended to segment files since this log was opened (#118): every
    /// record FRAME (header + body + trailer) plus every segment HEADER and FOOTER. The real on-disk
    /// write volume a flash-wear model charges, and the numerator of the write-amplification ratio.
    /// Process-lifetime monotonic (a reap frees disk but does not un-write the charged bytes).
    /// Exposed as the `ironbus_physical_bytes_written` counter on `/metrics`.
    #[must_use]
    pub fn physical_bytes_written(&self) -> u64 {
        self.physical_bytes_written
    }

    /// An HONEST estimate of the log's LIVE on-disk RESIDENT framed bytes (#493): the durable
    /// RECORD bytes the byte cap is measured against PLUS the per-segment framing the cap basis
    /// omits — every live segment's 64-byte header and every SEALED segment's 32-byte footer (the
    /// active segment has no footer until it is sealed). This is the quantity an operator should
    /// compare against a disk budget, since [`LogConfig::max_total_bytes`] caps only the record
    /// region and so reads ~`1.85x` low on small records where framing dominates.
    ///
    /// It is LIVE (reap-tracking): it is built from [`Log::durable_record_bytes`] and the current
    /// [`Log::segment_count`], both of which fall as retention reclaims segments — UNLIKE
    /// [`Log::physical_bytes_written`], which is a write-AMPLIFICATION counter that never decreases.
    /// That is exactly why the cap cannot simply switch its basis to `physical_bytes_written`: a
    /// monotonic meter would tighten the cap after every reap and eventually wedge the writer.
    ///
    /// What this estimate DELIBERATELY excludes, because both are backend- and config-dependent
    /// (an honest single number cannot fold them in):
    /// - DISK PREALLOCATION: with a disk-backed broker, the active segment reserves as much as the log has
    ///   already, at least 64 KiB, and never more than a full one has (`max_segment_bytes`, default
    ///   64 MiB, or a quarter of `max_total_bytes` if that is less). So its true disk footprint is up to
    ///   that much higher than this estimate; the in-memory backend reserves nothing.
    /// - the in-memory backend's IMAGE multiplier (the historical 2x copy, being reduced to 1x in
    ///   #492), and the per-segment index cache.
    ///
    /// `docs/CONFIG.md` documents the full per-backend multiplier (record region → resident → disk)
    /// so an operator can size a memory or disk budget without overshooting. Cheap (O(1)).
    #[must_use]
    pub fn resident_bytes_estimate(&self) -> u64 {
        let segments = self.segments.len() as u64;
        // Every live segment carries a 64-byte header; every SEALED segment also carries a 32-byte
        // footer. The active segment (the last slot) has no durable footer yet, so the footer count
        // is `segments - 1` (saturating to 0 when the log somehow holds no segments).
        let header_overhead = segments.saturating_mul(SEGMENT_HEADER_LEN as u64);
        let footer_overhead = segments
            .saturating_sub(1)
            .saturating_mul(SEGMENT_FOOTER_LEN as u64);
        self.durable_record_bytes()
            .saturating_add(header_overhead)
            .saturating_add(footer_overhead)
    }

    /// The physical bytes written so far on the current UTC day (#118): the daily-write-budget meter,
    /// reset to zero at each UTC day boundary on the clock seam. Always tracked (even with no budget
    /// configured), so the accounting is visible without enabling the shed. Exposed as the
    /// `ironbus_physical_bytes_written_today` gauge on `/metrics`.
    ///
    /// This is the value as of the last write; a scrape between writes does not roll the day forward
    /// (the meter rolls lazily on the next charged write), so a long-idle broker may briefly report
    /// yesterday's total until its next append. The budget shed itself always rolls the day first, so
    /// the governor decision is never stale.
    #[must_use]
    pub fn physical_bytes_written_today(&self) -> u64 {
        self.physical_bytes_written_today
    }

    /// The OPT-IN daily physical write budget in bytes (`0` = the governor is off), echoed from the
    /// effective [`LogConfig`] for the `ironbus_daily_physical_write_budget_bytes` gauge (#118).
    #[must_use]
    pub fn daily_physical_write_budget_bytes(&self) -> u64 {
        self.config.daily_physical_write_budget_bytes
    }

    /// The count of appends SHED because the daily physical write budget was reached (#118): the
    /// flash-wear governor's over-budget signal, distinct from the disk-full byte-cap shed.
    /// Process-lifetime monotonic. Exposed as the `ironbus_daily_write_budget_sheds_total` counter.
    #[must_use]
    pub fn daily_budget_sheds(&self) -> u64 {
        self.daily_budget_sheds
    }

    /// The number of segments the log currently holds: every sealed predecessor plus the one
    /// active segment (a frozen writer's slots still count). It falls as retention or a forced
    /// reap reclaims old sealed segments. Cheap (O(1)): the slot vector length. Read-only, for
    /// the introspection endpoint (#99).
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// The log's effective configuration (the segment-size soft cap and the durable-log byte
    /// hard cap). Read-only echo for the introspection endpoint (#99).
    #[must_use]
    pub fn config(&self) -> LogConfig {
        self.config
    }

    /// Finishes segments at `bytes` from now on, but not below 4 KiB, if they could become larger than that. The caller
    /// does this if other logs share a limit with this one, so that some of it can be deleted while the rest is still
    /// needed.
    pub fn limit_segments(&mut self, bytes: u64) {
        let bytes = bytes.max(LogConfig::MIN_ROLL_BYTES);
        self.config.max_segment_bytes = self.config.max_segment_bytes.min(bytes);
    }

    /// The log offset the next appended record will receive.
    #[must_use]
    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// The sequence number the next appended record will receive.
    #[must_use]
    pub fn next_seq(&self) -> Seq {
        self.next_seq
    }

    /// The id of the active segment.
    #[must_use]
    pub fn active_segment_id(&self) -> u64 {
        self.active_id
    }

    /// Borrows the underlying filesystem (for inspection and tests).
    #[must_use]
    pub fn filesystem(&self) -> &F {
        &self.fs
    }

    /// Consumes the log and returns the underlying filesystem, so it can be reopened.
    #[must_use]
    pub fn into_filesystem(self) -> F {
        self.fs
    }

    /// Appends one record, rolling to a new segment first if the active one has reached
    /// the configured size, and returns the assigned log offset. The record is durable
    /// only after [`Log::sync`].
    ///
    /// # Errors
    /// Returns [`StorageError::AtCapacity`] (non-fatal) if the durable-log byte cap
    /// ([`LogConfig::max_total_bytes`]) is set and the log is at or over it, in which case
    /// nothing is written and no offset or sequence advances. Returns the distinct, FINAL
    /// [`StorageError::DailyWriteBudgetExceeded`] (non-fatal) if the opt-in daily physical write
    /// budget ([`LogConfig::daily_physical_write_budget_bytes`]) is set and today's physical write
    /// volume is at or over it, again writing nothing and advancing nothing (a reap can never
    /// relieve it, so it is final). Returns [`StorageError::SegmentFull`] if the offset or sequence
    /// space is exhausted or the record is too large to frame, [`StorageError::WriterFrozen`] if a
    /// prior fatal error froze the writer, or an IO error from the write.
    pub fn append(&mut self, record: &Append<'_>) -> Result<Offset, StorageError> {
        self.append_inner(
            AppendSource::Encode {
                record,
                precomputed: None,
                subject: b"",
                stream_tag: b"",
            },
            true,
        )
    }

    /// As [`Log::append`], but the record also gets the space that others leave free on the disk
    /// ([`LogConfig::min_free_bytes`]). This is for small ones that free more than they take: if they could not be stored on
    /// a full disk, it would stay full.
    pub(crate) fn append_urgent(&mut self, record: &Append<'_>) -> Result<Offset, StorageError> {
        self.set_urgent(true);
        let appended = self.append(record);
        self.set_urgent(false);
        appended
    }

    fn set_urgent(&mut self, is_urgent: bool) {
        self.is_urgent = is_urgent;
        if let Some(active) = &mut self.active {
            active.set_urgent(is_urgent);
        }
    }

    /// Appends one record ALSO storing `subject` as the optional subject field (#594), otherwise
    /// identical to [`Log::append`] (same cap/budget/roll prologue, id reservation, seek-index and
    /// write-amplification accounting). An EMPTY `subject` is byte-for-byte [`Log::append`]; a
    /// non-empty subject is stored with its own CRC inside the CRC'd record frame, immediately after
    /// the header. The caller validates the subject grammar at the wire boundary.
    ///
    /// # Errors
    /// Same as [`Log::append`].
    pub fn append_with_subject(
        &mut self,
        record: &Append<'_>,
        subject: &[u8],
    ) -> Result<Offset, StorageError> {
        self.append_inner(
            AppendSource::Encode {
                record,
                precomputed: None,
                subject,
                stream_tag: b"",
            },
            true,
        )
    }

    /// Appends one record ALSO storing `stream_tag` as the optional stream-tag field (#597), the
    /// shared-WAL demux key that names the stream this record belongs to in a SHARED, interleaved
    /// commit log. Otherwise identical to [`Log::append`] (same cap/budget/roll prologue, id
    /// reservation, seek-index and write-amplification accounting). An EMPTY `stream_tag` is
    /// byte-for-byte [`Log::append`]; a non-empty tag is stored with its own CRC inside the CRC'd
    /// record frame, immediately after the header. Mutually exclusive with a stored subject. The
    /// caller supplies a validated stream name as the tag ([`crate::shared_wal::SharedWal`]).
    ///
    /// # Errors
    /// Same as [`Log::append`].
    pub fn append_with_stream_tag(
        &mut self,
        record: &Append<'_>,
        stream_tag: &[u8],
    ) -> Result<Offset, StorageError> {
        self.append_inner(
            AppendSource::Encode {
                record,
                precomputed: None,
                subject: b"",
                stream_tag,
            },
            true,
        )
    }

    /// The precomputed-body-checksum twin of [`Log::append_with_subject`] (#594/#830).
    ///
    /// # Errors
    /// Same as [`Log::append`].
    pub fn append_precomputed_with_subject(
        &mut self,
        record: &Append<'_>,
        checksums: BodyChecksums,
        subject: &[u8],
    ) -> Result<Offset, StorageError> {
        self.append_inner(
            AppendSource::Encode {
                record,
                precomputed: Some(checksums),
                subject,
                stream_tag: b"",
            },
            true,
        )
    }

    /// Appends one record whose body checksums were PRE-COMPUTED off the single-writer append actor,
    /// on the producing connection thread that already held the body bytes (issue #830). Identical to
    /// [`Log::append`] in every observable effect — the same cap/budget/roll prologue, id reservation,
    /// seek-index and write-amplification accounting, and the SAME on-disk frame bytes — except the
    /// body CRC32C (and, for a large body, the xxh3-64) come from `checksums` rather than being
    /// computed on the serialized append path. The caller GUARANTEES `checksums` describes `record`'s
    /// exact stored body; a mismatch is not a safety hazard (the checksum is re-validated on read) but
    /// would durably store a self-corrupt record.
    ///
    /// # Errors
    /// Same as [`Log::append`].
    pub fn append_precomputed(
        &mut self,
        record: &Append<'_>,
        checksums: BodyChecksums,
    ) -> Result<Offset, StorageError> {
        self.append_inner(
            AppendSource::Encode {
                record,
                precomputed: Some(checksums),
                subject: b"",
                stream_tag: b"",
            },
            true,
        )
    }

    /// Appends an already-sealed, already-VALIDATED frame VERBATIM — the follower replication ingest
    /// fast path (#820). `frame` is one complete on-disk record frame the caller has just decoded in
    /// place with the intact-record predicate ([`codec::decode`]); `view` is that decode's result.
    /// The leader already produced the canonical frame and the follower assigns the SAME
    /// `seq`/offset positionally, so the frame is byte-identical to what [`Log::append`] would
    /// re-encode from `view` — copying it verbatim skips the redundant re-frame + re-checksum (the
    /// crc32c-over-header, crc32c-over-body, and, for large bodies, xxh3-64 that the decode just
    /// verified). Everything else — the byte-cap and daily-write-budget sheds, the soft-size-cap
    /// roll, id reservation, the resident seek index, and the write-amplification meters — is
    /// IDENTICAL to [`Log::append`].
    ///
    /// The caller MUST guarantee `view.seq == self.next_seq()` (the frame's embedded, already-CRC'd
    /// sequence matches the follower's positional assignment); a debug assert checks it. This method
    /// does NOT re-validate `frame` — validation is the caller's decode step.
    ///
    /// # Errors
    /// Identical to [`Log::append`] (byte-cap / daily-budget sheds, `SegmentFull`, `WriterFrozen`, IO).
    pub fn append_frame_verbatim(
        &mut self,
        frame: &[u8],
        view: &RecordView<'_>,
    ) -> Result<Offset, StorageError> {
        self.append_inner(AppendSource::Verbatim { frame, view }, true)
    }

    /// Like [`append`](Log::append) but NEVER triggers the implicit soft-size-cap roll: the record
    /// always lands in the CURRENT active segment, even if that pushes it past `max_segment_bytes`. The
    /// caller manages segment boundaries explicitly via [`seal_active_segment`](Log::seal_active_segment).
    /// The byte-cap and daily-write-budget sheds still apply (durability and the wear governor are
    /// unchanged). Used by the geo source applier (#906) to keep a per-origin HWM marker and the records
    /// it covers in ONE segment, so a segment never seals BETWEEN them — which would strand the marker in
    /// a different fsync than its data and reopen the multi-origin double-apply window across a roll.
    ///
    /// # Errors
    /// Same as [`append`](Log::append) (byte-cap / daily-budget sheds, `SegmentFull`, `WriterFrozen`, IO),
    /// minus anything roll-specific.
    pub fn append_without_roll(&mut self, record: &Append<'_>) -> Result<Offset, StorageError> {
        self.append_inner(
            AppendSource::Encode {
                record,
                precomputed: None,
                subject: b"",
                stream_tag: b"",
            },
            false,
        )
    }

    /// Force-seal the active segment and start a fresh one — exactly the seal the implicit soft-cap roll
    /// performs (the seal fsyncs the segment via its footer). A no-op if the active segment is empty
    /// (nothing to seal). Lets a caller that appends via [`append_without_roll`](Log::append_without_roll)
    /// place a segment boundary DETERMINISTICALLY — e.g. right after a sealing trailer record — so a
    /// segment never seals between a marker and the records it covers (#906).
    ///
    /// # Errors
    /// [`StorageError::WriterFrozen`] if the writer is frozen, or an IO error from the seal's fsync.
    pub fn seal_active_segment(&mut self) -> Result<(), StorageError> {
        // Finish any roll a transient fault deferred first (#867): a pending roll already sealed the
        // predecessor, so once its empty successor is created there is nothing more to seal.
        self.ensure_writable()?;
        if self.active()?.record_count() == 0 {
            return Ok(());
        }
        self.roll()
    }

    /// Whether the active segment is non-empty and has reached the size at which the next normal
    /// [`append`](Log::append) would roll it first. A caller using
    /// [`append_without_roll`](Log::append_without_roll) consults this to decide when to place a sealing
    /// trailer record + [`seal_active_segment`](Log::seal_active_segment) (#906).
    ///
    /// # Errors
    /// [`StorageError::WriterFrozen`] if the writer is frozen.
    pub fn active_segment_at_or_over_cap(&self) -> Result<bool, StorageError> {
        // A roll deferred by a transient fault (#867) has already sealed the predecessor; its
        // not-yet-created successor will be EMPTY, so it is not at cap. Answer without a frozen error
        // (this is a `&self` query, so it cannot itself complete the deferred create).
        if self.pending_roll.is_some() {
            return Ok(false);
        }
        let active = self.active()?;
        Ok(active.write_pos() >= self.config.roll_bytes() && active.record_count() > 0)
    }

    /// Write ONE record into the active segment, either RE-ENCODING it through the codec or copying
    /// an already-validated verbatim frame (#820). `seq` is the id the log reserved for it. Returns
    /// `(offset, pos_before, frame_len)`: the assigned log offset, the byte position the frame starts
    /// at in the segment, and its encoded byte length. Either path advances the writer's `write_pos`
    /// by exactly the frame length, so `frame_len` (the write-position delta) is measured identically
    /// and equals `frame.len()` on the verbatim path.
    fn write_source(
        &mut self,
        source: AppendSource<'_>,
        seq: Seq,
    ) -> Result<(Offset, u64, u64), StorageError> {
        let (offset, pos_before) = match source {
            AppendSource::Encode {
                record,
                precomputed,
                subject,
                stream_tag,
            } => {
                let view = RecordView {
                    seq,
                    timestamp_ms: record.timestamp_ms,
                    flags: record.flags,
                    key: record.key,
                    headers: record.headers,
                    payload: record.payload,
                };
                let writer = self.active.as_mut().ok_or(StorageError::WriterFrozen)?;
                let pos_before = writer.write_pos();
                // Offload the body checksum onto the producing connection thread when it precomputed
                // it (#830); otherwise the codec computes it here as before. A non-empty subject
                // (#594) routes to the subject-storing writer path and a non-empty stream tag (#597)
                // to the tag-storing path (the two are mutually exclusive); an empty pair is
                // byte-for-byte the historical frame.
                let offset = if stream_tag.is_empty() {
                    match (precomputed, subject.is_empty()) {
                        (Some(checksums), true) => writer.append_precomputed(&view, checksums)?,
                        (None, true) => writer.append(&view)?,
                        (Some(checksums), false) => {
                            writer.append_precomputed_with_subject(&view, subject, checksums)?
                        }
                        (None, false) => writer.append_with_subject(&view, subject)?,
                    }
                } else {
                    match precomputed {
                        Some(checksums) => writer
                            .append_precomputed_with_stream_tag(&view, stream_tag, checksums)?,
                        None => writer.append_with_stream_tag(&view, stream_tag)?,
                    }
                };
                (offset, pos_before)
            }
            AppendSource::Verbatim { frame, view } => {
                // At-rest encryption FAIL-CLOSED (#780 phase 2, the deferred cluster hazard): a verbatim
                // frame is the leader's ciphertext, bound to the LEADER's `(segment_id, record_ordinal)`
                // nonce. Copying it into this follower's independently numbered segment would make it
                // undecryptable (or, if ids aligned, reuse a nonce). Clustered at-rest encryption is
                // phase 3; refuse verbatim replication while encryption is enabled rather than ever
                // write a mis-nonced encrypted frame. This is at the exact seam (every replicated frame
                // passes here), so a single-node encrypted broker is safe and a mis-enabled cluster
                // fails loudly instead of silently corrupting.
                if self.at_rest.writes_encrypted() {
                    return Err(StorageError::EncryptedReplicationUnsupported);
                }
                // Byte-identity invariant: the follower assigns `seq` positionally, and the copied
                // frame carries the leader's embedded (already-CRC'd) `seq`. They MUST match, or the
                // verbatim bytes would diverge from what the encode path produces. The caller
                // (replication ingest) enforces this with a typed error; assert it here too.
                debug_assert_eq!(
                    view.seq, seq,
                    "verbatim frame seq must equal the follower's positional next_seq (#820)"
                );
                let writer = self.active.as_mut().ok_or(StorageError::WriterFrozen)?;
                let pos_before = writer.write_pos();
                let offset = writer.append_verbatim(frame, seq, view.timestamp_ms)?;
                (offset, pos_before)
            }
        };
        // The FRAME length is the writer's write-position delta across the append (the segment writer
        // advances `write_pos` by exactly the encoded record's byte length: header + body + trailer).
        // Measuring the delta avoids re-encoding the record just to size it.
        let frame_len = self
            .active
            .as_ref()
            .map_or(0, |w| w.write_pos().saturating_sub(pos_before));
        Ok((offset, pos_before, frame_len))
    }

    fn append_inner(
        &mut self,
        source: AppendSource<'_>,
        allow_roll: bool,
    ) -> Result<Offset, StorageError> {
        let mark = self.producers.as_ref().and_then(|_| source.mark());
        let is_prepared = match mark {
            Some(_) => self.with_producers(Producers::prepare).unwrap_or(Ok(())),
            None => Ok(()),
        };
        let appended = is_prepared.and_then(|()| self.append_if_there_is_space(source, allow_roll));
        self.is_disk_full = matches!(appended, Err(StorageError::DiskFull(_)));
        if let (Ok(offset), Some(mark), Some(producers)) = (&appended, mark, &mut self.producers) {
            producers.record(&mark, *offset);
        }
        appended
    }

    /// From now on, the log knows the last number of each producer that numbers its messages, also after a crash
    /// ([`crate::producers`]). `is_active` says of the id of a producer whether anything can still come from it. The others
    /// are left out.
    ///
    /// # Errors
    /// [`StorageError`] if what is saved of the producers or the messages cannot be read. Damage is no error: the log knows
    /// fewer producers then.
    pub fn track_producers(
        &mut self,
        config: SeqConfig,
        is_active: impl Fn(&[u8]) -> bool,
    ) -> Result<(), StorageError> {
        let producers = Producers::recover(self, config, is_active)?;
        self.producers = Some(Box::new(producers));
        Ok(())
    }

    /// The producers that number their messages, or `None` if the log does not keep track of them.
    #[must_use]
    pub fn producers(&self) -> Option<&Producers> {
        self.producers.as_deref()
    }

    /// The same, to ask about the next message of one of them ([`Producers::check`]).
    pub fn producers_mut(&mut self) -> Option<&mut Producers> {
        self.producers.as_deref_mut()
    }

    /// Saves what is new about the producers since the last save, so that the next start finds everything in the files.
    ///
    /// # Errors
    /// [`StorageError`] if that fails. The next start gets the numbers from the messages then.
    pub fn save_producers(&mut self) -> Result<(), StorageError> {
        self.with_producers(Producers::finish).unwrap_or(Ok(()))
    }

    /// Calls `run` with the producers and the log, if it keeps track of them.
    fn with_producers<T>(
        &mut self,
        run: impl FnOnce(&mut Producers, &mut Log<F, C>) -> T,
    ) -> Option<T> {
        let mut producers = self.producers.take()?;
        let result = run(&mut producers, self);
        self.producers = Some(producers);
        Some(result)
    }

    fn append_if_there_is_space(
        &mut self,
        source: AppendSource<'_>,
        allow_roll: bool,
    ) -> Result<Offset, StorageError> {
        // The producer-supplied logical content lengths (key + headers + payload, no framing) drive
        // the write-amplification meters below and are the ONLY per-source difference before the
        // write. Reading them once up front keeps the cap / budget / roll prologue source-agnostic.
        let (key_len, headers_len, payload_len) = match &source {
            AppendSource::Encode { record, .. } => {
                (record.key.len(), record.headers.len(), record.payload.len())
            }
            AppendSource::Verbatim { view, .. } => {
                (view.key.len(), view.headers.len(), view.payload.len())
            }
        };
        // Hard durable-log byte cap (the drop-new shed): when the log is at or over the cap,
        // reject the produce and write nothing, advancing no offset or sequence. The check is
        // at-or-over BEFORE the append (like the segment cap), so the log overshoots by at most
        // the last record. A record on an EMPTY log is always written, so an oversized first record
        // is not wedged out. This is non-fatal: the writer stays live, so a later produce succeeds
        // once retention (#13) frees space.
        if self.is_at_capacity() {
            return Err(StorageError::AtCapacity {
                durable_bytes: self.durable_record_bytes(),
                cap: self.config.max_total_bytes,
            });
        }

        // OPT-IN daily PHYSICAL write budget (#118), the flash-wear governor: when today's physical
        // write volume is at or over the budget, shed this produce with the DISTINCT, FINAL
        // `DailyWriteBudgetExceeded` error (NOT `AtCapacity`). This is a clean PRE-WRITE drop-new
        // reject (it runs at the top of append, before any write, roll, or id reservation, so
        // nothing is written and no offset or sequence advances) AND it is FINAL: no reap ever
        // lowers today's physical-write meter, so the engine must never enter the `DropOldest`
        // reap-retry loop on it (which is why it is a separate variant from the byte-cap shed).
        // Durability is never weakened (the record is dropped, never written unsynced). The day
        // meter is rolled first so the decision is never stale across a UTC day boundary. Like the
        // byte cap, the at-or-over check requires the meter to be NON-ZERO, so the FIRST write of
        // each day always goes through even if the budget is smaller than one record (the broker
        // always makes daily progress).
        let budget = self.config.daily_physical_write_budget_bytes;
        if budget != 0 {
            self.roll_physical_day_if_needed();
            let today = self.physical_bytes_written_today;
            if today >= budget && today > 0 {
                self.daily_budget_sheds = self.daily_budget_sheds.saturating_add(1);
                return Err(StorageError::DailyWriteBudgetExceeded {
                    bytes_today: today,
                    budget,
                });
            }
        }

        // Complete any roll a transient fault deferred (#867) before touching the writer, so a
        // momentary EMFILE/ENOSPC at a previous roll boundary resolves on this write instead of having
        // permanently frozen the stream. If the deferred create still fails, this returns the
        // (non-fatal) error and the produce is refused without freezing.
        self.ensure_writable()?;
        // Soft size cap: roll before appending if the active segment has reached the cap,
        // but never roll an empty one (so an oversized record still gets written). `allow_roll` is
        // false ONLY on the `append_without_roll` path (#906), where the caller manages segment
        // boundaries explicitly so a marker and the records it covers cannot seal apart.
        let active = self.active()?;
        if allow_roll && active.write_pos() >= self.config.roll_bytes() && active.record_count() > 0
        {
            self.roll()?;
        }

        let seq = self.next_seq;
        // Reserve the next ids BEFORE writing, so a record is never durably written under
        // an id we cannot advance past (which would force the next append to reuse it).
        let next_seq = seq.checked_next().ok_or(StorageError::SegmentFull)?;
        let next_offset = self
            .next_offset
            .checked_next()
            .ok_or(StorageError::SegmentFull)?;
        // Capture the writer's running max timestamp BEFORE this append: it is the EXCLUSIVE prefix
        // max at this record's offset (the max over every record already in the segment), the value
        // a `.tindex` anchor stores (#772). Captured on BOTH the encode and verbatim paths (the
        // writer folds the timestamp in either way), so a follower-applied record is indexed too.
        let time_max_before = self
            .active
            .as_ref()
            .map_or(0, SegmentWriter::max_timestamp_ms);
        // Lay the record into the active segment (encode-and-checksum, or copy the already-validated
        // verbatim frame). Returns the assigned offset, the frame's start byte position, and its
        // encoded length: the seek-index maintenance below needs all three. If it fails, the segment is
        // as it was before, except for what may be in the file behind the last record.
        let (offset, pos_before, frame_len) = self.write_source(source, seq)?;
        // The ids advance only after the write returns Ok.
        self.next_seq = next_seq;
        self.next_offset = next_offset;
        // EXTEND the active segment's resident seek index (#483, sparse #537) in lockstep with the
        // append: the record's frame starts at `pos_before` (the writer's `write_pos` before this
        // append, the exact file byte offset it will occupy once flushed) and ends at `pos_before +
        // frame_len`, which becomes the new readable `valid_end`. Reads are clamped to
        // `flushed_offset`, which never runs ahead of the file, so an index entry is only ever USED
        // once its bytes are in the file. The active segment always has an index: it got one when it was
        // started or resumed.
        if let Some(idx) = self.segment_indexes.get_mut().get_mut(&self.active_id) {
            idx.append(offset.get(), pos_before, frame_len);
        }
        // EXTEND the active segment's in-memory `.tindex` anchors in lockstep (#772): anchor this
        // record when it STARTS a new stride bucket (its index within the segment is a multiple of
        // the density), carrying the exclusive prefix max captured above. These bound a seek into the
        // still-ACTIVE segment; a SEALED segment's sidecar is (re)built from a scan on the first seek,
        // and the (offset, prefix-max) shape here is byte-identical to that scan. Only while the
        // anchors are COMPLETE from the base (a fresh segment); a resumed segment leaves this false so
        // an active-segment seek scans.
        if self.active_time_anchors_complete {
            let stride = u64::from(self.config.tindex_stride_records.max(1));
            let idx_in_segment = offset.get().saturating_sub(self.active_time_anchor_base);
            if idx_in_segment % stride == 0 {
                self.active_time_anchors
                    .push((offset.get(), time_max_before));
            }
        }
        // Write-amplification accounting (#118), charged only after the append returned Ok (a failed
        // append wrote nothing). Logical = the STORED payload this append carries (key + headers +
        // payload, no framing); under the #430 write path the engine compresses BEFORE this append,
        // so these are post-compression stored bytes, not the producer-facing logical bytes (the
        // engine's `produced_bytes` keeps that meaning). Physical = the encoded frame actually
        // written to the segment. `physical / logical` over the run is the flash write-amplification
        // ratio, defined over stored bytes: under the default codec it can inflate for small
        // compressible payloads even as the real flash wear per user byte falls.
        let logical = key_len
            .saturating_add(headers_len)
            .saturating_add(payload_len);
        self.logical_bytes_written = self
            .logical_bytes_written
            .saturating_add(u64::try_from(logical).unwrap_or(u64::MAX));
        // The UNSYNCED exposure (#341, #379): this record's logical bytes are now appended but not yet
        // covered by a returned fdatasync, so add them to the at-risk total. A real barrier (`sync` or
        // a roll's seal) resets this to zero; a relaxed level reads it as the live bytes-at-risk.
        self.unsynced_record_bytes = self
            .unsynced_record_bytes
            .saturating_add(u64::try_from(logical).unwrap_or(u64::MAX));
        self.charge_physical(frame_len);
        // Maintain the running total record count the same way the byte total is maintained, so
        // the count-retention bound stays O(1). The active segment's records live in the writer's
        // running count; the slot's count is filled in only when the segment is sealed.
        self.total_record_count = self.total_record_count.saturating_add(1);
        Ok(offset)
    }

    /// Flushes appended records to durable storage (fdatasync). A record may be
    /// acknowledged once this returns.
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if the writer is already frozen, or if this
    /// sync fails its durability barrier: a failed fsync freezes the writer read-only, and
    /// the freezing sync itself surfaces `WriterFrozen` (the fatal, never-retried state)
    /// rather than the raw IO error, so the in-flight produce ends its session instead of
    /// retrying against a dead writer.
    pub fn sync(&mut self) -> Result<(), StorageError> {
        // A fatal sync (a failed durability barrier) freezes the writer read-only and is never
        // retried: drop the active segment so every later append and sync returns WriterFrozen,
        // and a health check sees the degraded state. Reads keep serving the durable prefix.
        // The sync needs the writer mutably (#452: it flushes the pending buffered records to
        // the file before its fdatasync, so durable keeps its meaning).
        if !self.has_active_to_flush()? {
            return Ok(());
        }
        if let Err(e) = self.active_mut()?.sync() {
            return Err(self.freeze("flushing records to disk failed", &e));
        }
        // All appended records are now durable and become visible to readers: advance BOTH the
        // visible head and the DURABLE head, so after a `sync` the unsynced window is empty (the
        // relaxed levels' `synced_offset` catches up to the visible head, #341).
        self.flushed_offset = self.next_offset;
        self.synced_offset = self.next_offset;
        // The pending bytes were just written to the file (the `sync` flushed them before its
        // fdatasync), so the active seek index's flushed (in-file) prefix now reaches its full
        // appended prefix: reads may safely seek up to here (#537).
        self.raise_active_index_flushed_end();
        // The covering fsync just made every unsynced record durable, so the at-risk exposure is now
        // zero (#341): the next relaxed-level window measures from here.
        self.unsynced_record_bytes = 0;
        // Publish the new flushed frontier to the off-actor read plane (#539): the sealed set is
        // unchanged by a plain sync (no roll), so only the atomic frontier (a Release store) is
        // republished. A no-op if no consumer has built the plane yet.
        self.publish_flushed_frontier();
        Ok(())
    }

    /// Advances the read-visibility (flushed) head over the appended records WITHOUT issuing the
    /// covering `fdatasync` (#341, #379): the relaxed-durability primitive. The record bytes are
    /// ALREADY in the OS page cache (every [`Log::append`] called `write_all_at`, a synchronous
    /// page-cache write), so the data is readable; this only makes those page-cache writes visible
    /// to readers by raising `flushed_offset`. It does NOT make them DURABLE: a power loss before a
    /// later [`Log::sync`] (or a clean shutdown / segment roll) reverts the unsynced tail, so this
    /// path WAIVES I2 (ack-implies-durable). Use it only under an opted-in relaxed durability level
    /// (`interval`/`async`/`none`); the default `sync` level never calls it. Returns the highest
    /// offset now visible-but-not-yet-durable in `[flushed_before, next_offset)`.
    ///
    /// This never calls `sync_data`, so unlike [`Log::sync`] it cannot fail its durability barrier
    /// and cannot freeze the writer; it only errors if the writer is ALREADY frozen by a prior fatal
    /// fault (then nothing is made visible and the relaxed level surfaces the same fatal error the
    /// `sync` level would).
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if a prior fatal fsync already froze the writer.
    pub fn flush_no_sync(&mut self) -> Result<(), StorageError> {
        // Raising the visible head promises readers that the bytes are in the file (#452).
        self.flush_pending()?;
        // Make the flushed records readable by raising the visible head, WITHOUT the fdatasync
        // that `sync` issues. The records are NOT durable until a later `sync`, a roll's seal,
        // or a clean shutdown flush.
        self.flushed_offset = self.next_offset;
        // The `flush_pending` above put every appended byte in the file, so the active seek index's
        // flushed (in-file) prefix now reaches its full appended prefix (#537), exactly as after a
        // `sync` — the records are visible (and in-file) even though not yet durable.
        self.raise_active_index_flushed_end();
        // Publish the new (relaxed-level) flushed frontier to the off-actor read plane (#539): like
        // `sync`, no roll, so only the atomic frontier is republished. The plane's hard read bound is
        // exactly this flushed frontier, so a reader under a relaxed level still only ever observes
        // the visible prefix, never the not-yet-flushed tail.
        self.publish_flushed_frontier();
        Ok(())
    }

    /// Writes the appended records to the file, but does not show them to readers yet. This is the first step of a commit
    /// that the caller does itself, with [`Log::sync_data_only`] as the next one. Readers may see the records only once
    /// that has worked ([`Log::advance_synced_offset_after_external_sync`]). Otherwise a consumer could get a message that
    /// a power loss takes away, and later another one with the same offset.
    ///
    /// # Errors
    /// [`StorageError::WriterFrozen`] if the writer is frozen, or if the records cannot be written, which freezes it.
    pub(crate) fn flush_pending(&mut self) -> Result<(), StorageError> {
        if self.has_active_to_flush()? {
            if let Err(e) = self.active_mut()?.flush_pending() {
                return Err(self.freeze("writing records failed", &e));
            }
        }
        Ok(())
    }

    /// Issues the covering `fdatasync` for this log's active segment ALONE — the bare durability
    /// barrier, WITHOUT re-flushing pending bytes and WITHOUT advancing the durable head (#564).
    /// This is the middle phase of [`Log::sync`] exposed on its own so the cross-stream
    /// `CommitCoordinator` (M2-I3) can drive a single commit tick as: (a) one
    /// [`Log::flush_pending`] pass over every DIRTIED stream (drains each `pending` to the page
    /// cache), then (b) one `sync_data_only` per dirtied stream's fd (the
    /// K fdatasyncs the kernel cannot batch across different fds), then (c) one
    /// [`Log::advance_synced_offset_after_external_sync`] per dirtied stream to advance its visible and its
    /// durable head and release its parked acks. Splitting the phases this way amortizes the per-stream
    /// barrier across the whole batch exactly as today's single-log group-commit amortizes one
    /// `fdatasync` across a batch of appends — the per-RECORD fsync cost stays O(1/batch); only the
    /// fsync COUNT per tick is O(dirtied streams).
    ///
    /// The caller MUST have flushed this log first (via [`Log::flush_pending`]); this method does
    /// NOT flush, so it makes durable exactly the prefix already in the file. It does NOT touch
    /// `synced_offset`: durability is only ACKNOWLEDGED once the caller follows a SUCCESSFUL
    /// `sync_data_only` with [`Log::advance_synced_offset_after_external_sync`], preserving I2
    /// (ack-implies-durable) — never advance the durable head before its covering fdatasync returns.
    ///
    /// A failed barrier FREEZES this writer read-only (drops the active segment, surfaces
    /// [`StorageError::WriterFrozen`]), exactly as [`Log::sync`] does — and because each stream is
    /// its OWN `Log`, freezing this one cannot touch a sibling stream (the per-stream
    /// resilience-isolation property). The coordinator skips the durable-head advance for a frozen
    /// stream (its acks are NOT released) and continues the batch for its siblings.
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if the writer is already frozen, or if this fdatasync
    /// fails its durability barrier (which freezes the writer read-only).
    pub(crate) fn sync_data_only(&mut self) -> Result<(), StorageError> {
        if !self.has_active_to_flush()? {
            return Ok(());
        }
        if let Err(e) = self.active_mut()?.sync_data_only() {
            return Err(self.freeze("flushing records to disk failed", &e));
        }
        Ok(())
    }

    /// Advances the visible and the DURABLE head after an EXTERNALLY-issued covering
    /// `fdatasync` ([`Log::sync_data_only`]) has returned successfully (#564): the final phase of
    /// [`Log::sync`] exposed on its own for the cross-stream `CommitCoordinator`. It advances
    /// `flushed_offset` and `synced_offset` to `next_offset`, zeroes the unsynced at-risk byte exposure, and republishes
    /// the flushed frontier — exactly the post-barrier bookkeeping [`Log::sync`] does inline, minus
    /// the fsync (already done by the coordinator's batched barrier).
    ///
    /// SAFETY OF THE CONTRACT (I2): the caller MUST call this ONLY after a successful
    /// [`Log::sync_data_only`] (or [`Log::sync`]) that covered the records in
    /// `[synced_offset, next_offset)`. Calling it without that covering fdatasync would advertise
    /// records as durable that a power loss could revert — violating I2 (ack-implies-durable). The
    /// coordinator enforces this by advancing a stream's durable head ONLY on the success path of
    /// its `sync_data_only`, and skipping it (leaving the acks parked) for any stream whose barrier
    /// froze. A debug assert guards the obvious misuse: the writer must still be live (a frozen
    /// writer's barrier failed, so its durable head must not advance).
    ///
    /// Idempotent for a fully-synced log (`synced_offset` already equals `next_offset`): advancing
    /// to the same head and re-zeroing an already-zero exposure is a no-op, so a coordinator that
    /// over-calls it on a clean stream does no harm.
    pub(crate) fn advance_synced_offset_after_external_sync(&mut self) {
        debug_assert!(
            self.is_writable(),
            "advance_synced_offset_after_external_sync must follow a SUCCESSFUL covering fdatasync; \
             a frozen writer's durable head must never advance (#564)"
        );
        self.flushed_offset = self.next_offset;
        self.synced_offset = self.next_offset;
        self.raise_active_index_flushed_end();
        self.unsynced_record_bytes = 0;
        self.publish_flushed_frontier();
    }

    /// STAGES the covering durability barrier for the PIPELINED sync tier (#1040) without issuing
    /// it: the third sibling of the #564 split-barrier family. It drains the writer's pending
    /// buffer to the file (page cache) so the appended bytes are all IN the file, then returns a
    /// SHARED handle to the active segment's fd plus a [`SyncTicket`] snapshotting the
    /// dirty-at-sync-start boundary. The caller issues `sync_data` on the handle OFF this thread
    /// (the flusher) and, once that external fdatasync has RETURNED successfully, applies the
    /// ticket with [`Log::complete_async_sync`] — never before, preserving I2 exactly as
    /// [`Log::advance_synced_offset_after_external_sync`]'s contract demands.
    ///
    /// Deliberately touches NEITHER head: contrast [`Log::flush_no_sync`], which raises the
    /// VISIBLE head — reusing it here would leak not-yet-durable records to readers (and to the
    /// cluster leader frontier) before the covering barrier returned, breaking
    /// visible-equals-durable on this tier. Bytes appended AFTER this call are NOT covered by the
    /// returned ticket (they stay in the unsynced window for the NEXT barrier), which is what
    /// makes an in-flight barrier safe to overlap with further appends on the same fd.
    ///
    /// The three outcomes are DISTINCT by design (the false-ack conflation this API kills):
    /// - **frozen** writer => `Err(WriterFrozen)`, NEVER a clean `None` — a frozen writer also
    ///   reports `has_unsynced_records() == false`, so the frozen check precedes the clean check;
    /// - **clean** log (nothing unsynced) => `Ok(None)`, no barrier owed. So it is if the start of the next
    ///   segment had to be deferred, because finishing the last one has made all records durable;
    /// - **dirtied** log => `Ok(Some((file, ticket)))`, one barrier owed.
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if the writer is frozen (or if staging the pending
    /// bytes fails, which freezes it: the same fatal class as in [`Log::flush_no_sync`]).
    pub fn prepare_async_sync(&mut self) -> Result<StagedSync<F::File>, StorageError> {
        // FROZEN IS AN ERROR, NEVER A CLEAN None: `has_unsynced_records` reports `false` for a
        // frozen writer, so this check MUST come first or a dead writer would be
        // indistinguishable from a clean log and its parked producers would never be fataled.
        let has_active = self.has_active_to_flush()?;
        // CLEAN: nothing appended since the last covering barrier, no barrier owed. Distinct
        // from frozen by construction (the writer is live here).
        if !has_active || !self.has_unsynced_records() {
            return Ok(None);
        }
        // Stage the writer's pending bytes into the file so the external fdatasync covers every
        // appended byte (the same flush-before-barrier ordering `sync` uses). A flush failure is
        // the fatal frozen-writer class, exactly as in `flush_no_sync`.
        if let Err(e) = self.active_mut()?.flush_pending() {
            return Err(self.freeze("writing records failed", &e));
        }
        let w = self.active()?;
        let file = w.shared_file();
        let write_pos = w.write_pos();
        // The staged in-file prefix (#537): the resident active index's `valid_end`, which now —
        // post-flush — equals the writer's write position. Snapshotted so the completion raises
        // the index's flushed bound to exactly what THIS barrier covered, never to a later
        // (possibly still-pending) prefix. Defensive fallback to the writer's position if the
        // active index were ever absent (it never is on this path).
        let staged_valid_end = self
            .segment_indexes
            .borrow()
            .get(&self.active_id)
            .map_or(write_pos, |idx| idx.valid_end);
        Ok(Some((
            file,
            SyncTicket {
                target: self.next_offset,
                segment_id: self.active_id,
                staged_valid_end,
                covered_bytes: self.unsynced_record_bytes,
            },
        )))
    }

    /// Applies a RETURNED, SUCCESSFUL external barrier staged by [`Log::prepare_async_sync`]:
    /// generalizes [`Log::advance_synced_offset_after_external_sync`] from "advance to
    /// `next_offset`" to "advance to the SNAPSHOTTED ticket target", so bytes appended while the
    /// barrier was in flight are never advertised durable by it (they belong to the next ticket).
    ///
    /// ALL-OR-NOTHING staleness guard: a completion that arrives after the writer FROZE, or after
    /// an intervening covering barrier (a roll's seal, an inline [`Log::sync`]) already advanced
    /// the durable head at or past this ticket's target, is a FULL no-op — heads, unsynced byte
    /// meter, seek index, read-plane frontier, ALL untouched. Half-applying a stale ticket is
    /// exactly the byte-meter-undercount / index-corruption class this guard exists to kill (a
    /// roll's seal already advanced the heads and ZEROED the meter; subtracting the stale ticket's
    /// covered bytes on top would undercount the new segment's live exposure).
    ///
    /// Staleness is BINARY under the caller's depth-1 dispatch discipline: any intervening barrier
    /// advanced `synced_offset` to a then-current `next_offset >= ticket.target`, so a PARTIAL
    /// overlap (guard passed but the ticket straddles a barrier) is unreachable; reaching the body
    /// means no barrier ran since the stage.
    pub fn complete_async_sync(&mut self, ticket: &SyncTicket) {
        if !self.is_writable() || self.synced_offset >= ticket.target {
            return;
        }
        // Monotone by construction (offsets are never rewound): a ticket's target can never
        // exceed the appended head. An op that REWINDS offsets must quiesce the pipeline first.
        debug_assert!(
            ticket.target <= self.next_offset,
            "a staged ticket's target must never exceed the appended head (#1040)"
        );
        // The external fdatasync covered exactly the staged prefix: advance BOTH heads to the
        // ticket's target. Bytes appended during the flight stay unsynced and unadvertised
        // (visible == durable on this tier). `max` keeps the visible head monotone even if a
        // relaxed-level `flush_no_sync` ran it ahead (not a pipelined-tier flow; defensive).
        self.flushed_offset = self.flushed_offset.max(ticket.target);
        self.synced_offset = ticket.target;
        // Retire the covered bytes from the at-risk meter — SUBTRACT the snapshot, never zero
        // it: the meter kept accumulating for records appended during the flight, and those are
        // still at risk until their own barrier returns. Saturating, like every meter update.
        self.unsynced_record_bytes = self
            .unsynced_record_bytes
            .saturating_sub(ticket.covered_bytes);
        // Raise the ACTIVE index's flushed read bound to the SNAPSHOTTED staged prefix (#537) —
        // never the current `valid_end`, whose tail may still be in the writer's pending buffer
        // (not yet in the file). Only if the staged segment is still the active one: after a
        // roll the seal already raised the sealed index to its full prefix.
        if ticket.segment_id == self.active_id {
            if let Some(idx) = self.segment_indexes.borrow_mut().get_mut(&self.active_id) {
                idx.flushed_end = idx.flushed_end.max(ticket.staged_valid_end);
            }
        }
        // Publish the new flushed frontier to the off-actor read plane (#539): the LAST step, so
        // a reader that observes the frontier also observes every prior store, and the caller
        // releases producer acks only after readers can already serve the acked records.
        self.publish_flushed_frontier();
    }

    /// FREEZES the writer after an EXTERNALLY-issued covering barrier (a flusher's `sync_data` on
    /// the [`Log::prepare_async_sync`] handle) FAILED: the exact terminal state a failed
    /// [`Log::sync`] leaves — `active` dropped so every later append/sync surfaces the fatal,
    /// never-retried [`StorageError::WriterFrozen`], and `pending_roll` cleared so
    /// [`ensure_writable`](Log::ensure_writable) can never resurrect the writer after the freeze
    /// (matching the roll-boundary freeze discipline in `create_or_defer_segment`). Reads keep
    /// serving the durable prefix, and a health check sees the degraded state, exactly as after
    /// any other fatal barrier. Idempotent.
    ///
    /// `failed` says what went wrong, for the operator.
    pub fn freeze_after_external_failure(&mut self, failed: &str, error: &dyn std::fmt::Display) {
        let _ = self.freeze(failed, error);
    }

    /// Whether this log has appended records not yet covered by a returned `fdatasync` — i.e. it is
    /// DIRTIED and owes the next commit tick a durability barrier (#564). The exact gate the
    /// cross-stream `CommitCoordinator` uses to pick which streams a tick must sync: a stream whose
    /// durable head ([`Log::synced_offset`]) trails the offset its next append will receive
    /// ([`Log::next_offset`]) has un-synced records. A fully-synced (or never-appended) stream is
    /// CLEAN and the coordinator skips it entirely (a cold stream costs zero fdatasyncs), so the
    /// tick's fsync count scales with the dirtied (hot) streams, not with the total stream count.
    ///
    /// A frozen writer (`active` is `None`) reports `false`: it can no longer be made durable, so
    /// the coordinator must not pick it for a barrier (it would only re-surface `WriterFrozen`); its
    /// acked-but-now-lost tail is a recovery/loss concern, not a commit-tick concern.
    ///
    /// `pub` (widened from `pub(crate)`, #1040): the engine's pipelined-tier dispatch gate reads
    /// the same predicate to decide whether a barrier is owed. NOTE the frozen-reports-`false`
    /// caveat above — a dispatch seam must distinguish frozen from clean via
    /// [`Log::prepare_async_sync`]'s `Err`, never via this predicate alone.
    #[must_use]
    pub fn has_unsynced_records(&self) -> bool {
        self.is_writable() && self.synced_offset != self.next_offset
    }

    /// Advances the ACTIVE segment's resident seek index `flushed_end` to its current `valid_end`
    /// (#537): called after a `sync`/`flush_no_sync` flushes the writer's pending bytes to the file
    /// and raises the visible head, so the index's flushed (in-file) read bound now reaches the whole
    /// appended prefix. Every record below `flushed_offset` is thereby guaranteed in the file up to
    /// `flushed_end`, so a seek-and-read never touches a not-yet-flushed (not-in-file) frame. A no-op
    /// if the active index was evicted (it never is on this path, but be defensive).
    fn raise_active_index_flushed_end(&self) {
        if let Some(idx) = self.segment_indexes.borrow_mut().get_mut(&self.active_id) {
            idx.flushed_end = idx.valid_end;
        }
    }

    /// The first offset NOT yet covered by a returned `fdatasync` (the DURABLE head): under the
    /// default `sync` level this equals [`Log::flushed_offset`] (every visible record is also
    /// durable, I2). Under a relaxed level the visible head ([`Log::flushed_offset`]) may run AHEAD
    /// of this durable head by the unsynced window, and the records in `[synced_offset, flushed)`
    /// are exactly the acked-but-not-yet-durable tail a power loss would lose. A `sync` advances
    /// this to match the visible head; a `flush_no_sync` does not. Exposed so the engine can compute
    /// the worst-case unsynced exposure for the relaxed levels.
    #[must_use]
    pub fn synced_offset(&self) -> Offset {
        self.synced_offset
    }

    /// The UNSYNCED record-byte exposure (#341, #379): the logical record bytes (key + headers +
    /// payload, no framing) appended since the last real durability barrier (`sync` or a roll's seal)
    /// and not yet covered by a returned `fdatasync`. Always `0` when the writer is fully synced (so
    /// always `0` under the default `sync` level, where every `commit` syncs). Under a relaxed level
    /// it is the live bytes-at-risk a power cut would lose, the `interval` byte-trigger input and the
    /// engine's loss-exposure gauge.
    #[must_use]
    pub fn unsynced_bytes(&self) -> u64 {
        self.unsynced_record_bytes
    }

    /// The durable high-water mark: the first offset NOT yet flushed to stable storage.
    /// Reads never return a record at or beyond this offset.
    #[must_use]
    pub fn flushed_offset(&self) -> Offset {
        self.flushed_offset
    }

    /// Bytes dropped from a torn or unsynced active-segment tail at recovery: the silent
    /// loss that recovery truncated to reach the last intact record. Zero for a fresh log
    /// or a clean recovery. This is the raw recovery-loss signal an operator can surface;
    /// the structured loss report is later work (#120).
    #[must_use]
    pub fn recovered_truncated_bytes(&self) -> u64 {
        self.recovered_truncated_bytes
    }

    /// The structured, versioned [`LossReport`] from recovery: every byte span recovery
    /// dropped to reach the last intact record, with its reason. Empty for a fresh log or a
    /// clean recovery. The metrics endpoint (#16) and the offline inspector (#15) read this.
    #[must_use]
    pub fn loss_report(&self) -> &LossReport {
        &self.loss_report
    }

    /// The damaged records that have been found in finished segments so far, in order: those that recovery gave
    /// up, now or earlier, and those that a read has come across since.
    #[must_use]
    pub fn damaged(&self) -> Vec<DamagedRange> {
        let indexes = self.segment_indexes.borrow();
        let damaged = indexes.values().flat_map(|idx| &idx.damaged);
        let mut damaged: Vec<_> = damaged.copied().collect();
        damaged.sort_unstable_by_key(|range| range.from);
        damaged
    }

    /// The offset at which the log goes on behind the last records that recovery found to be lost, or `None` if
    /// none were.
    #[must_use]
    pub fn loss_end(&self) -> Option<Offset> {
        self.loss_end
    }

    /// The PERSISTED on-disk footprint of the forensic quarantine store (#134, #315): the total
    /// bytes of the corruption-skip blobs `quarantine/` currently holds (copy-not-move, capped),
    /// seeded at open from a one-time read-only scan of the durable blobs and advanced by any new
    /// capture this recovery made. Unlike the original this-recovery-only count, it SURVIVES a
    /// restart, so a clean reopen with no new corruption skip still surfaces the real disk pressure
    /// prior recoveries' forensic copies create. Zero only when the quarantine dir is absent, empty,
    /// or unreadable. Best-effort: the scan and any capture are forensic and never fail the open, so
    /// this is a disk-pressure signal, not a correctness invariant. The metrics endpoint exposes it
    /// as the `ironbus_quarantine_bytes` gauge.
    #[must_use]
    pub fn quarantined_bytes(&self) -> u64 {
        self.quarantined_bytes
    }

    /// The current monotonic time from the log's clock, for the consumer's lease deadlines.
    #[must_use]
    pub fn now_monotonic(&self) -> u64 {
        self.clock.now_monotonic_nanos()
    }

    /// The current wall-clock time from the log's clock, in Unix milliseconds. The engine reads it
    /// once at open to stamp the metric registry's start-time series (#97); routing it through the
    /// clock seam (not a raw `SystemTime::now`) keeps the deterministic sim reproducible.
    #[must_use]
    pub fn now_unix_millis(&self) -> u64 {
        self.clock.now_unix_millis()
    }

    /// Clones the log's clock, so a SECONDARY durable store (the DLQ sink, #63) opened from the
    /// same data directory shares the same kind of time source without the caller threading a
    /// clock separately. For a `ManualClock` the clone is an independent snapshot; for an
    /// `Arc<ManualClock>` it aliases the same clock; either is correct for the sink, which uses the
    /// clock only to stamp segment-creation timestamps.
    #[must_use]
    pub fn clock_clone(&self) -> C
    where
        C: Clone,
    {
        self.clock.clone()
    }

    /// Whether the writer is still live (NOT permanently frozen). The writer freezes when a fatal
    /// `fdatasync` fails (see [`Log::sync`]) or a roll hits a genuine durability-barrier fault; this
    /// reports that degraded state without a failing write, so a health check can surface it. Reads
    /// keep serving the durable prefix from a frozen writer.
    ///
    /// A roll a TRANSIENT fault merely DEFERRED (#867) has `active == None` but is RESUMABLE — the
    /// next write completes the deferred create — so it reports `true`, NOT a freeze: a momentary
    /// EMFILE/ENOSPC at a roll boundary must not flap a node out of `/readyz`.
    #[must_use]
    pub fn is_writable(&self) -> bool {
        self.active.is_some() || self.pending_roll.is_some()
    }

    /// Reads up to `max` records starting at log offset `start`, crossing segment
    /// boundaries, and stops at the flushed (durable) offset. Returns fewer records than
    /// `max` if the flushed end is reached first, and an empty vector if `start` is at or
    /// past the flushed offset.
    ///
    /// # Errors
    /// The same as [`Log::read_range`].
    pub fn read_from(&self, start: Offset, max: usize) -> Result<Vec<OwnedRecord>, StorageError> {
        // `read_from` is `read_range` with no byte cap: one seek + one forward pass per segment.
        self.read_range(start, max, None)
    }

    /// Reads a CONTIGUOUS RUN of records starting at log offset `start` in a SINGLE forward pass
    /// per segment — the single-pass batch-read primitive of the consume read plane (#538, on the
    /// I1 #537 sparse seek index). Where the engine's per-record `read_from(off, 1)` re-pays a
    /// segment open + anchor seek + forward scan PER record (N separate locates for a batch of N),
    /// `read_range` does ONE seek to the nearest anchor at or before `start`, forward-scans the
    /// bounded gap to `start`, then materializes a contiguous run in ONE linear pass over the
    /// segment bytes — `O(N)` over the run, not `O(N * records-per-segment)`. It crosses segment
    /// boundaries transparently (continuing the single-pass read into each next segment) and stops
    /// at the flushed (durable) offset, exactly like `read_from`.
    ///
    /// Bounds (a record is returned only while ALL hold):
    /// - `max_records`: at most this many records. `max_records == 0` returns empty (as `read_from`).
    /// - `max_bytes`: at most this many ENCODED frame bytes in total. `None` means no byte cap.
    ///   To avoid stalling on a record larger than the cap, the FIRST record is ALWAYS returned
    ///   even if it alone exceeds `max_bytes` (the standard "at least one" fetch rule); the cap then
    ///   bounds every record AFTER the first. The byte budget accumulates ACROSS segment boundaries.
    /// - the flushed offset: never returns a record at or past the durable end.
    ///
    /// Each returned record is FULLY CRC-validated (header AND body) by the codec decode, exactly as
    /// `read_from` — the seek index is a LOCATOR, never a CRC bypass (verify-once CRC-skip is the
    /// separate #540, zero-copy / `sendfile` the separate #542; this returns materialized
    /// [`OwnedRecord`]s). Wiring the engine to USE batched delivery via `read_range` is the separate
    /// #550, and the lock-free off-actor read plane the separate #539; this issue is the single-pass
    /// primitive only.
    ///
    /// It never skips a damaged record: the read ends before it, and the next one, which starts there,
    /// returns [`StorageError::Damaged`] with the range to skip.
    ///
    /// # Errors
    /// Returns [`StorageError::OffsetOutOfRange`] if `start` is older than the oldest retained
    /// record, [`StorageError::Damaged`] if the record at `start` is damaged, or an IO error reading a
    /// segment.
    pub fn read_range(
        &self,
        start: Offset,
        max_records: usize,
        max_bytes: Option<usize>,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        let max = max_records;
        let start_v = start.get();
        let flushed = self.flushed_offset.get();
        if max == 0 || start_v >= flushed {
            return Ok(Vec::new());
        }
        // The empty/at-end check above precedes the out-of-range check below, which is
        // safe while `flushed >= oldest` always holds (it does: `flushed` is `next_offset`,
        // never below the last segment's base, never below the oldest base). Once front
        // reaping can advance `oldest` past a small `flushed`, reorder these two so a
        // reaped offset reports OffsetOutOfRange instead of an empty read.
        // The oldest retained offset is the FIRST segment's covered base (for a compacted segment
        // this is its `covered_base_offset`, which can be BELOW its lowest surviving offset; a read
        // that targets a compacted-away offset in that range is valid and simply skips forward over
        // the gap to the next present survivor).
        let oldest = self
            .segments
            .first()
            .map_or(0, SegmentSlot::covered_base_offset);
        if start_v < oldest {
            return Err(StorageError::OffsetOutOfRange {
                requested: start_v,
                oldest,
            });
        }
        let mut out: Vec<OwnedRecord> = Vec::new();
        // Running total of the ENCODED frame bytes of the records ALREADY in `out`, the whole-read
        // (not per-segment) byte budget the optional `max_bytes` cap is enforced against (#538).
        let mut byte_total = 0usize;
        let bounds = ReadBounds {
            start_v,
            flushed,
            max,
            max_bytes,
        };
        for slot in &self.segments[self.segment_index_for(start_v)..] {
            if slot.covered_base_offset() >= flushed {
                // This segment, and every later one, begins beyond the durable end.
                break;
            }
            let is_full = max_bytes.is_some_and(|cap| byte_total >= cap) && !out.is_empty();
            if is_full || out.len() >= max {
                break;
            }
            match self.read_slot_into(slot, &bounds, &mut out, &mut byte_total) {
                Ok(false) => {}
                Ok(true) => break,
                // The records read so far are fine. The next read starts at the damaged one and reports it.
                Err(StorageError::Damaged(_)) if !out.is_empty() => break,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    /// Whether the first record that a read from `offset` on finds certainly has more than `len` bytes in its file. Nothing of
    /// it is read for that: a seek index knows the length of each record that has two strides or more. `false` also if this is
    /// not known.
    #[must_use]
    pub fn is_longer_than(&self, offset: Offset, len: usize) -> bool {
        let start = offset.get();
        // A new log on a full disk has no segment yet.
        let Some(slot) = self.segments.get(self.segment_index_for(start)) else {
            return false;
        };
        let known = match &slot.compacted_covered {
            None => self.with_segment_index(slot, |idx| {
                let damage = idx.damage_from(start);
                let end = damage.map_or(idx.flushed_end, |range| range.start_byte);
                len_between(&idx.anchors, start, end)
            }),
            Some(cover) => self.sealed_reader_for(slot.id).and_then(|reader| {
                self.with_compacted_index(slot.id, cover, &reader, |idx| {
                    let at = idx.entries.partition_point(|entry| entry.0 < start);
                    let next = idx.entries.get(at + 1);
                    let end = next.map_or(idx.valid_end, |entry| entry.1);
                    let entry = idx.entries.get(at)?;
                    Some(end.saturating_sub(entry.1))
                })
            }),
        };
        matches!(known, Ok(Some(known)) if known > len as u64)
    }

    /// The opened [`SegmentReader`] for segment `id`, served from the resident reader cache (#808) for a
    /// SEALED segment (opened on first touch, reused thereafter) and opened FRESH for the active segment
    /// (which grows, so its length/tail must never be cached). The returned `Arc` is cheap to clone and
    /// reads it with positioned `pread`s.
    fn sealed_reader_for(
        &self,
        id: u64,
    ) -> Result<std::sync::Arc<SegmentReader<F::File>>, StorageError> {
        // #643 tiered storage: restore an offloaded segment to local disk before opening it (a no-op
        // for a local segment). Defense-in-depth: the read entry points already restore, but this is
        // the canonical open-by-id, so it never hands back a NotFound for a REMOTE segment.
        if self.is_segment_remote(id) {
            self.ensure_segment_local(id)?;
        }
        if id == self.active_id {
            return Ok(std::sync::Arc::new(self.open_reader(id)?));
        }
        if let Some(reader) = self.sealed_readers.get(id) {
            return Ok(reader);
        }
        let reader = std::sync::Arc::new(self.open_reader(id)?);
        self.sealed_readers
            .insert(id, std::sync::Arc::clone(&reader));
        Ok(reader)
    }

    /// Opens a [`SegmentReader`] for the segment `id`, attaching the at-rest READ keyring when one is
    /// configured (#780 phase 2) so `scan_range`'s decrypt loop can decrypt an encrypted segment on read. A
    /// plaintext segment ignores the ring (its header carries no AEAD params, so the plaintext decode path
    /// runs).
    ///
    /// The header can have been damaged since the start. That does not matter, because the log still knows what
    /// was in it. The next start restores it.
    fn open_reader(&self, id: u64) -> Result<SegmentReader<F::File>, StorageError> {
        let file = self.fs.open(&segment_file_name(id))?;
        #[cfg(feature = "encryption")]
        if let Some(ring) = self.at_rest.keyring.clone() {
            return SegmentReader::open_with_keyring(file, ring);
        }
        let opened = SegmentReader::open(file);
        let is_damaged = matches!(&opened, Err(StorageError::Segment(error)) if error.is_damage());
        let mut slots = self.segments.iter().filter(|_| is_damaged);
        match slots.find(|slot| slot.id == id && slot.compacted_covered.is_none()) {
            Some(slot) => {
                let file = self.fs.open(&segment_file_name(id))?;
                SegmentReader::open_without_header(file, id, slot.base_offset)
            }
            None => opened,
        }
    }

    /// Reads ONE segment's contribution to a [`Log::read_range`] in a single forward pass, pushing
    /// the in-range records into `out` and advancing `byte_total` (#538). Returns `true` when the
    /// read should STOP (a record/byte/flushed bound was hit), `false` to advance to the next
    /// segment. Routes a compacted (sparse, v2) slot to the survivor seek path and a dense (v1) slot
    /// to the anchor seek path, each materializing only a BOUNDED forward run — never a full rescan.
    fn read_slot_into(
        &self,
        slot: &SegmentSlot,
        bounds: &ReadBounds,
        out: &mut Vec<OwnedRecord>,
        byte_total: &mut usize,
    ) -> Result<bool, StorageError> {
        // #643 tiered storage: if this slot is offloaded and its local file is absent, restore it
        // from the cold store (fetch + re-verify + re-materialize) BEFORE any open — the seek-index
        // build, the sealed-reader open, and the fallback full-scan below all read the local file.
        // A no-op for a local (never-offloaded or already-restored) segment.
        if self.is_segment_remote(slot.id) {
            self.ensure_segment_local(slot.id)?;
        }
        let remaining = bounds.max - out.len();
        let budget = bounds.max_bytes.map(|cap| cap.saturating_sub(*byte_total));
        let seg_start = bounds.start_v.max(slot.covered_base_offset());
        // A read that falls short of what the segment holds has met the byte cap or a damaged record. Either
        // way it ends there, and the next one goes on from there or reports the damage.
        let (records, gap, complete) = if let Some(cover) = &slot.compacted_covered {
            let (records, complete) =
                self.read_compacted(slot.id, cover, seg_start, remaining, budget)?;
            (records, 0, complete)
        } else {
            self.read_dense(slot, seg_start, (remaining, budget), |reader, seek| {
                // No byte cap here: the records before `seg_start` would be charged to it.
                // `push_record` applies it.
                let first = Offset::new(seek.from.0);
                let records = reader.scan_from(seek.from.1, first, seek.read_end, seek.want)?;
                let complete = records.len() == seek.want;
                Ok((records.len() > seek.gap).then_some((records, seek.gap, complete)))
            })?
        };
        for record in records.into_iter().skip(gap) {
            if Self::push_record(record, bounds, out, byte_total) {
                return Ok(true);
            }
        }
        Ok(!complete)
    }

    /// Admits `record` to a [`Log::read_range`] result `out` (advancing `byte_total`) unless a bound
    /// is hit (#538). Returns `true` when the read must STOP: the record is at/past the flushed
    /// (durable) end, the record-count `max` is already reached, or admitting it would breach
    /// `max_bytes` — EXCEPT the FIRST record (`out` empty) is always admitted even if it alone
    /// exceeds the byte cap (the "at least one" fetch rule), so an oversized record never stalls the
    /// read. The byte cap is checked here, AFTER the gap/start/flushed filtering, so gap-skipped and
    /// below-start records never charge it.
    fn push_record(
        record: OwnedRecord,
        bounds: &ReadBounds,
        out: &mut Vec<OwnedRecord>,
        byte_total: &mut usize,
    ) -> bool {
        if record.offset.get() >= bounds.flushed || out.len() >= bounds.max {
            return true;
        }
        let over_bytes = bounds.max_bytes.is_some_and(|cap| {
            !out.is_empty() && byte_total.saturating_add(record.encoded_len()) > cap
        });
        if over_bytes {
            return true;
        }
        *byte_total = byte_total.saturating_add(record.encoded_len());
        out.push(record);
        false
    }

    /// Reads a CONTIGUOUS RAW byte run starting at `start`, returning the records' ON-DISK frame bytes
    /// VERBATIM as one [`RawByteRun`] (the zero-copy read primitive, #542) — the raw, through-actor twin
    /// of [`Log::read_range`] used by the Tier-S `DeliverBatch` delivery path (#541, M1-I5). Where
    /// `read_range` decodes every frame into an [`OwnedRecord`], this seeks to the same anchor and hands
    /// back the contiguous on-disk frame bytes with NO body decode and NO per-record allocation, so a
    /// later disk `sendfile(2)` path (#658) can splice the segment's bytes straight from page cache.
    ///
    /// Bounded to a SINGLE DENSE (v1) segment: a contiguous BYTE range is one slice of one segment file,
    /// so a run that reaches a segment boundary (or a compacted/active-but-unindexed start) stops there
    /// and the returned `tail_from` is `Some(off)` — the next offset the caller serves through the
    /// ordinary materialize path ([`Log::read_range`]). `None` when the read is complete (it hit
    /// `max_records`, the byte cap, a damaged record, or the flushed frontier within this segment). The
    /// seek/clamp logic MIRRORS `read_range` exactly, so the run decodes to byte-identical records.
    ///
    /// Bounds are identical to `read_range`: `max_records`, the optional `max_bytes` (whole-read cap,
    /// first-frame always admitted), and the flushed frontier (no record at/past it is served).
    ///
    /// # Errors
    /// Returns [`StorageError::OffsetOutOfRange`] if `start` is older than the oldest retained record,
    /// [`StorageError::Damaged`] if the record at `start` is damaged, or an IO error reading a segment.
    pub fn read_range_raw(
        &self,
        start: Offset,
        max_records: usize,
        max_bytes: Option<usize>,
    ) -> Result<(RawByteRun, Option<Offset>), StorageError> {
        let start_v = start.get();
        let flushed = self.flushed_offset.get();
        let empty = RawByteRun::empty(start);
        if max_records == 0 || start_v >= flushed {
            // Nothing to serve raw, and nothing remains below the flushed head from `start`.
            return Ok((empty, None));
        }
        // At-rest encryption FAIL-CLOSED for the zero-copy plane (#780 phase 2): the raw path hands the
        // on-disk record region back VERBATIM, which for an encrypted segment is CIPHERTEXT — it must
        // NEVER be delivered to a consumer expecting plaintext. Reroute the WHOLE range to the
        // materialize path (`read_range`, which DECRYPTS on read) by returning an empty raw run plus a
        // `Some(start)` "continue via materialize" signal — the exact fallback the compacted/unindexed
        // cases already use, so every caller (the engine's `raw + tail_from` consume path) transparently
        // serves decrypted plaintext and no ciphertext ever leaves the zero-copy plane.
        if self.at_rest.is_encrypted() {
            return Ok((empty, Some(start)));
        }
        let oldest = self
            .segments
            .first()
            .map_or(0, SegmentSlot::covered_base_offset);
        if start_v < oldest {
            return Err(StorageError::OffsetOutOfRange {
                requested: start_v,
                oldest,
            });
        }
        // #643 tiered storage: restore an offloaded slot to local disk before the raw read opens it.
        let slot_id = self.segments[self.segment_index_for(start_v)].id;
        if self.is_segment_remote(slot_id) {
            self.ensure_segment_local(slot_id)?;
        }
        let slot = &self.segments[self.segment_index_for(start_v)];
        // A COMPACTED (sparse, v2) slot is NOT served raw (its byte run is non-contiguous): hand the
        // whole remainder to the materialize path from this segment's covered base (clamped to start).
        if slot.compacted_covered.is_some() {
            let tail = start_v.max(slot.covered_base_offset());
            return Ok((empty, Some(Offset::new(tail))));
        }
        let seg_start = start_v.max(slot.base_offset);
        let limits = (max_records, max_bytes);
        let (trimmed, rest) = self.read_dense(slot, seg_start, limits, |reader, seek| {
            // No byte cap on the raw read when there is a leading gap: the trimmed frames would mis-charge
            // it. When there is NO gap (`gap == 0`, the common case where the anchor lands exactly on
            // `seg_start`) the byte cap binds the read directly, identical to `read_range`.
            let raw_max_bytes = if seek.gap == 0 { max_bytes } else { None };
            let first = Offset::new(seek.from.0);
            let run = reader.raw_byte_range(
                seek.from.1,
                first,
                seek.read_end,
                seek.want,
                raw_max_bytes,
            )?;
            // Trim the leading `gap` frames (the bounded run the anchor preceded `seg_start` by) and apply
            // the record-count and byte caps to the surviving frames, so the result is byte-identical to
            // the prefix `read_range` would return over the same single segment.
            let trimmed = run.starting_at(seg_start, max_records, max_bytes);
            // The bodies ship unchecked, the consumer verifies them. But check the first one, so that a run
            // never starts with a damaged record: the consumer could not get past it.
            let rest = seek.rest_after(trimmed.next_offset);
            Ok(codec::decode(&trimmed.bytes)
                .is_ok()
                .then_some((trimmed, rest)))
        })?;
        let is_full = trimmed.record_count >= max_records as u64;
        let tail_from = rest.filter(|rest| !is_full && rest.get() < flushed);
        Ok((trimmed, tail_from))
    }

    /// The fd (Linux `sendfile(2)`) sibling of [`Log::read_range_raw`] (#1034 / #658): instead of the
    /// run's bytes in userspace, it names the exact on-disk byte range of the SAME contiguous run and
    /// hands back a [`FdRun`] holding the opened segment reader (so the splice fd outlives the syscall)
    /// plus that range. The SEEK / gap-trim / `max_records` / `max_bytes` / flushed-frontier logic is
    /// IDENTICAL to `read_range_raw`, so the named range `[file_offset, file_offset + len)` is
    /// byte-for-byte the [`RawByteRun::bytes`] the copy path returns for the same window (the
    /// differential test pins this) — the wire body is unchanged and the client is oblivious.
    ///
    /// The boundary walk is ONE bulk read of the seek window into a transient scratch buffer plus an
    /// in-memory walk (#1198 — the old per-header `pread64` walk was ~2 syscalls per record, a
    /// 2.3-3.4x C1 consume regression; see `SegmentReader::raw_fd_range_with_plan` for the honest
    /// memory accounting). The scratch is the same order the copy path already allocates and is
    /// dropped before the splice; the bodies still reach the socket kernel-side via `sendfile(2)`,
    /// never through the outbound frame buffer.
    ///
    /// Returns `(Some(fd_run), tail_from)` when a spliceable run was found, or `(None, tail_from)` when
    /// there is nothing to splice here and the caller must serve the window through the COPY path
    /// ([`Log::read_range_raw`] / [`Log::read_range`]): the same fail-closed reroutes `read_range_raw`
    /// uses — at-rest encryption, a compacted (v2 sparse) or offloaded (remote) slot, a not-yet-indexed
    /// active tail — PLUS the no-splice-fd backends (an `O_DIRECT` segment), all of which take the copy
    /// path for free. So do numbered messages ([`RawByteRun::append_without_producers`]), but only after this read.
    /// `(None, None)` means nothing remains to serve. `tail_from` matches
    /// `read_range_raw`'s exactly, so a caller can chain the two paths interchangeably.
    ///
    /// # Errors
    /// The same as [`Log::read_range_raw`].
    #[cfg(unix)]
    pub fn read_range_fd_range(
        &self,
        start: Offset,
        max_records: usize,
        max_bytes: Option<usize>,
    ) -> Result<FdRangeRead<F::File>, StorageError> {
        let start_v = start.get();
        let flushed = self.flushed_offset.get();
        if max_records == 0 || start_v >= flushed {
            return Ok((None, None));
        }
        // At-rest encryption FAIL-CLOSED: the on-disk bytes are CIPHERTEXT, never spliceable to a
        // plaintext consumer. Reroute the whole window to the materialize path (which decrypts on
        // read), exactly as `read_range_raw` does.
        if self.at_rest.is_encrypted() {
            return Ok((None, Some(start)));
        }
        let oldest = self
            .segments
            .first()
            .map_or(0, SegmentSlot::covered_base_offset);
        if start_v < oldest {
            return Err(StorageError::OffsetOutOfRange {
                requested: start_v,
                oldest,
            });
        }
        // #643 tiered storage: restore an offloaded slot to local disk before opening it.
        let slot_id = self.segments[self.segment_index_for(start_v)].id;
        if self.is_segment_remote(slot_id) {
            self.ensure_segment_local(slot_id)?;
        }
        let slot = &self.segments[self.segment_index_for(start_v)];
        // A COMPACTED (sparse, v2) slot's byte run is non-contiguous: serve it via the materialize
        // path from this segment's covered base (clamped to start), exactly as `read_range_raw`.
        if slot.compacted_covered.is_some() {
            let tail = start_v.max(slot.covered_base_offset());
            return Ok((None, Some(Offset::new(tail))));
        }
        let seg_start = start_v.max(slot.base_offset);
        let limits = (max_records, max_bytes);
        let found = self.read_dense(slot, seg_start, limits, |reader, seek| {
            // The byte cap as in `read_range_raw`.
            let raw_max_bytes = if seek.gap == 0 { max_bytes } else { None };
            // The anchor run over this single segment: ONE bulk window read + an in-memory walk that also
            // records the admitted frames' LENGTH PLAN (#1198). `None` = no splice fd for this segment
            // (an `O_DIRECT` sealed segment), or a numbered message: the caller serves the whole window
            // through the copy path.
            let first = Offset::new(seek.from.0);
            let Some((anchor, plan, window)) = reader.raw_fd_range_with_plan(
                seek.from.1,
                first,
                seek.read_end,
                seek.want,
                raw_max_bytes,
            )?
            else {
                return Ok(Some(None));
            };
            // Trim the leading `gap` frames and re-bound to `max_records` / `max_bytes`, the fd twin of
            // `RawByteRun::starting_at`, pure arithmetic over the anchor walk's frame plan (#1198): it
            // never re-reads a header, producing byte-identical boundaries with zero additional syscalls.
            let (file_offset, len, first_offset, record_count, next) = crate::segment::trim_fd_run(
                anchor.file_offset,
                anchor.first_offset.get(),
                &plan,
                seg_start,
                max_records,
                max_bytes,
            );
            // Check the first body, as `read_range_raw` does.
            let at = usize::try_from(file_offset - anchor.file_offset).unwrap_or(window.len());
            if codec::decode(&window[at..at + len]).is_err() {
                return Ok(None);
            }
            let next_offset = Offset::new(next);
            let run = FdRun {
                reader: Arc::clone(reader),
                file_offset,
                len,
                first_offset: Offset::new(first_offset),
                record_count,
                next_offset,
            };
            Ok(Some(Some((run, seek.rest_after(next_offset)))))
        })?;
        let Some((run, rest)) = found else {
            return Ok((None, Some(start)));
        };
        // Resume reporting: the same as in `read_range_raw`.
        let is_full = run.record_count >= max_records as u64;
        let tail_from = rest.filter(|rest| !is_full && rest.get() < flushed);
        Ok((Some(run), tail_from))
    }

    // -----------------------------------------------------------------------------------------
    // Tiered storage: offload cold sealed segments to an object store (#643, V2-M10, phase 1).
    // All of these run on the single append actor (the `&mut Log` owner), so they are serialized
    // with seal/reap/compaction — there is no offload-vs-reap-vs-compaction race by construction.
    // See `crate::cold` for the crash-window analysis.
    // -----------------------------------------------------------------------------------------

    /// Attaches the [`ColdStore`] backend and the offload policy to this log (#643), the tiered-storage
    /// analogue of `Engine::set_compaction_config`: the engine constructs a per-log-rooted backend and
    /// installs it here after [`Log::open`]. Enabling offload writes no bytes by itself — the first
    /// [`Log::offload_cold_segments`] call is what lazily creates the manifest and tiers segments out.
    ///
    /// SINGLE-OWNER CONTRACT (#1190): the store attached here must be rooted for THIS log alone —
    /// exactly one log per store root. The attach-time [`Log::sweep_orphan_cold_objects`] deletes
    /// any listed object its own manifest cannot account for, so a shared root would turn another
    /// log's live objects into this log's "orphans" (see the sweep's doc comment for the required
    /// prefix-scoping before any root sharing).
    pub fn set_cold_store(&mut self, store: Arc<dyn ColdStore>, config: ColdStorageConfig) {
        self.cold_store = Some(store);
        self.cold_config = config;
        // #1153: with a backend now attached (the first moment after open a store handle exists),
        // best-effort sweep the bounded object leak a crash mid-reap can leave. Safe on every
        // attach: it deletes only objects PROVABLY reaped per the durable manifest, and a backend
        // that cannot enumerate skips it.
        self.sweep_orphan_cold_objects();
    }

    /// The tiered-storage policy currently in effect.
    #[must_use]
    pub fn cold_config(&self) -> ColdStorageConfig {
        self.cold_config
    }

    /// Whether segment `id` is recorded REMOTE (offloaded) in the durable manifest. The single source
    /// of truth for "is this segment's authoritative copy in the cold store" — every open-by-id and
    /// the read plane derive their remote handling from it.
    #[must_use]
    pub fn is_segment_remote(&self, id: u64) -> bool {
        self.cold_manifest.as_ref().is_some_and(|m| m.contains(id))
    }

    /// How many segments are currently offloaded (REMOTE) — the tiered-storage depth, for tests and
    /// the engine's observability.
    #[must_use]
    pub fn cold_offloaded_count(&self) -> usize {
        self.cold_manifest
            .as_ref()
            .map_or(0, ColdManifest::entry_count)
    }

    /// Reads the durable cold-segment manifest at `Log::open` (if `cold-manifest.ckpt` exists),
    /// returning the recovered offloaded set. Kept separate from the splice so the caller can read it
    /// FIRST — before the chain scan — and exclude REMOTE ids from the enumeration (#643). A no-op
    /// (and a byte-for-byte unchanged data dir) for a log that never offloaded.
    fn open_cold_manifest(fs: &F) -> Result<Option<ColdManifest<F::File>>, StorageError> {
        if !fs.exists(COLD_MANIFEST_FILE).map_err(StorageError::Io)? {
            return Ok(None);
        }
        let file = fs.open(COLD_MANIFEST_FILE).map_err(StorageError::Io)?;
        let manifest = ColdManifest::open(file)?;
        if manifest.recovered_damaged() {
            Self::record_cold_manifest_damage(fs)?;
        }
        Ok(Some(manifest))
    }

    /// Durably records that the cold manifest recovered from EXTERNAL dual-slot damage (#1142) as
    /// EMPTY, by writing the fsynced [`COLD_MANIFEST_DAMAGED_FILE`] sentinel (file, then directory
    /// entry) into the manifest's directory at damaged-recovery time. Idempotent: an
    /// already-present sentinel (a reboot on the still-damaged file, or a crash after a prior
    /// write) keeps its content, but the directory is fsynced AGAIN — the prior boot may have
    /// crashed (or hit an IO error) after creating the entry and before its dir fsync, so every
    /// successful return of this function must leave the entry DURABLE, not merely present
    /// (#1188 review).
    ///
    /// The DURABILITY is the point: on the damaged boot itself the in-memory
    /// [`ColdManifest::recovered_damaged`] flag already blocks the #1153 sweeps, but the next
    /// offload persists a fresh VALID manifest over the damaged file — after which a LATER boot
    /// would see a healthy manifest with a high remote floor and (without this sentinel) the
    /// object sweep would classify every formerly-remote object "provably reaped" and destroy the
    /// sole copies (the delayed variant of the same bug). Only explicit operator deletion clears
    /// the sentinel (see `docs/TIERED_STORAGE.md`).
    fn record_cold_manifest_damage(fs: &F) -> Result<(), StorageError> {
        match fs.create_new(COLD_MANIFEST_DAMAGED_FILE) {
            Ok(file) => {
                let msg =
                    b"The cold-segment manifest (cold-manifest.ckpt) was found externally DAMAGED \
                    (both checkpoint slots CRC-bad) and was recovered as EMPTY (#1142). The #1153 \
                    startup orphan sweeps are DISABLED while this file exists: with the true remote \
                    set unknown, 'provably reaped' cannot be proven and a sweep could destroy the \
                    sole copies of offloaded segments. Reconcile the cold store against the log \
                    (see docs/TIERED_STORAGE.md), then delete this file to re-enable the sweeps.\n";
                file.write_all_at(msg, 0)?;
                file.sync_all()?;
            }
            // Recorded by a prior boot on the same damaged file — but not necessarily DURABLY:
            // that boot may have crashed (or hit an IO error) after `create_new` and before its
            // `sync_dir`, leaving a directory entry a power loss would still drop. Fall through
            // to the dir fsync below instead of early-returning, so EVERY successful return of
            // this function leaves the entry durable. (Only the entry's EXISTENCE is
            // load-bearing — the sweep guard probes existence, not content.)
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(StorageError::Io(e)),
        }
        // The sentinel's directory entry must survive a power loss, or a later boot on the
        // persisted-over (valid-again) manifest would sweep unguarded. Runs on the AlreadyExists
        // path too (one dir fsync per damaged boot): a sentinel that exists but is not durable
        // would otherwise stay non-durable forever on that path, and the next offload's heal
        // followed by a power cut would drop it while the healed manifest survives.
        fs.sync_dir().map_err(StorageError::Io)?;
        tracing::warn!(
            sentinel = COLD_MANIFEST_DAMAGED_FILE,
            "cold manifest recovered from EXTERNAL dual-slot damage as EMPTY; the durable \
             damaged-manifest sentinel is recorded — the startup orphan sweeps stay disabled \
             until an operator reconciles the cold store and deletes the sentinel (see \
             docs/TIERED_STORAGE.md)"
        );
        Ok(())
    }

    /// The shared fail-closed guard of BOTH #1153 orphan sweeps: refuses (returns `true`, with an
    /// operator-facing warning) while the manifest's in-memory damaged flag is set OR the durable
    /// [`COLD_MANIFEST_DAMAGED_FILE`] sentinel exists. Defense-in-depth on purpose — the flag
    /// covers the damaged boot itself even if the sentinel write raced a crash, and the sentinel
    /// covers every LATER boot after a fresh manifest has persisted over the damaged file (the
    /// delayed-destruction variant). `sweep` names the refusing sweep in the warning.
    ///
    /// # Errors
    /// Propagates the sentinel-probe IO error; the caller must not sweep on a directory it could
    /// not even probe.
    fn cold_orphan_sweeps_blocked(
        fs: &F,
        manifest: &ColdManifest<F::File>,
        sweep: &'static str,
    ) -> Result<bool, StorageError> {
        let damaged_flag = manifest.recovered_damaged();
        let sentinel = fs
            .exists(COLD_MANIFEST_DAMAGED_FILE)
            .map_err(StorageError::Io)?;
        if damaged_flag || sentinel {
            tracing::warn!(
                sweep,
                recovered_damaged = damaged_flag,
                sentinel_present = sentinel,
                sentinel_file = COLD_MANIFEST_DAMAGED_FILE,
                "cold-storage orphan sweep REFUSED: the cold manifest previously recovered from \
                 EXTERNAL dual-slot damage as EMPTY (#1142), so nothing is provably reaped and a \
                 sweep could destroy sole-copy cold objects; reconcile the cold store against the \
                 log, then delete the cold-manifest.damaged sentinel to re-enable the sweeps (see \
                 docs/TIERED_STORAGE.md)"
            );
            return Ok(true);
        }
        Ok(false)
    }

    /// The startup ORPHAN sweep (#1153, the follow-up #1152 deferred): reconciles every local
    /// `seg-<id>.log` file against the freshly-recovered durable cold manifest, at open, BEFORE the
    /// chain-continuity scan, and clears the one state the crash-safe reap ordering can leave that
    /// blocks a boot. A reap of a REMOTE segment durably removes the manifest entry FIRST and only
    /// then best-effort deletes the cold object and any restore-cache file; a crash in between
    /// leaves a local file for a now-reaped id BELOW the still-remote prefix — a local-chain gap the
    /// strict scan hard-fails as `SegmentChainBroken` (no loss: the id was already retention-reaped,
    /// and every retained byte is still remote + local), leaving the broker unbootable without
    /// manual cleanup.
    ///
    /// ## The classification (computed ONLY from the durable manifest, fail-closed)
    /// With `min`/`max` the smallest/largest manifest-REMOTE ids (an EMPTY manifest sweeps
    /// nothing — there is no remote prefix to be provably below), each local `seg-<id>.log` is:
    /// - `id` in the manifest → a legitimate restore CACHE (or the benign lingering local copy of
    ///   the offload crash window). NEVER touched here; the existing purge-and-splice reconciles it.
    /// - `id > max` → a LIVE-chain candidate (every live local segment sits ABOVE the remote
    ///   prefix: ordinary ids are monotonic in offset, the remote set is the oldest contiguous
    ///   prefix, and a compacted segment's id postdates everything it covers). NEVER touched here;
    ///   recovery owns it.
    /// - `id < min` → PROVABLY a reaped-and-forgotten orphan: absent from the durable manifest AND
    ///   strictly below the still-remote prefix, so no live chain, no manifest entry, and no future
    ///   read can reference it. Hard-DELETED — this simply completes the interrupted reap's own
    ///   best-effort delete.
    /// - `min < id < max` and NOT in the manifest → a hole INSIDE the remote prefix, impossible by
    ///   the offload invariant (the remote set is a contiguous prefix), so the state is ambiguous.
    ///   Fail-closed: QUARANTINE-relocated into the `orphans/` subdirectory — the bytes are
    ///   preserved verbatim for forensics (never destroyed on ambiguity) while the flat directory
    ///   is cleared so recovery can reason from the manifest alone.
    ///
    /// Idempotent by construction: the classification is a pure function of (directory, durable
    /// manifest), deletes tolerate absence, and the relocate is copy-fsync-then-unlink with an
    /// overwrite-tolerant copy, so a crash at ANY point mid-sweep re-runs to the same end state at
    /// the next open. Runs only when a manifest exists, so a log that never offloaded keeps its
    /// byte-for-byte-untouched data directory.
    ///
    /// ## Damaged-manifest refusal (fail-closed)
    /// The whole classification is a pure function of the DURABLE manifest — so it is only sound
    /// when the manifest is trustworthy. A manifest that recovered from external dual-slot damage
    /// as EMPTY (#1142) proves nothing, and the durable [`COLD_MANIFEST_DAMAGED_FILE`] sentinel
    /// records that state across later rewrites; while either holds
    /// ([`Log::cold_orphan_sweeps_blocked`]), this sweep REFUSES to touch anything and warns. The
    /// sentinel is cleared ONLY by explicit operator action after reconciling the cold store
    /// against the log (see `docs/TIERED_STORAGE.md`).
    ///
    /// # Errors
    /// Propagates a real IO error (never masked into a skipped file), exactly like the REMOTE-cache
    /// purge that follows it; recovery then fails visibly rather than reasoning over a directory it
    /// could not reconcile.
    fn sweep_reaped_orphan_caches(
        fs: &F,
        manifest: &ColdManifest<F::File>,
    ) -> Result<(), StorageError> {
        if Self::cold_orphan_sweeps_blocked(fs, manifest, "reaped-orphan-caches")? {
            return Ok(());
        }
        let entries = manifest.entries();
        let (Some((&min_remote, _)), Some((&max_remote, _))) =
            (entries.first_key_value(), entries.last_key_value())
        else {
            // An empty manifest has no remote prefix to be provably below: nothing is classifiable,
            // so nothing is touched (fail-closed default).
            return Ok(());
        };
        let mut changed = false;
        for id in segment_ids(fs)? {
            if id > max_remote || manifest.contains(id) {
                continue;
            }
            let name = segment_file_name(id);
            if id < min_remote {
                // PROVABLY reaped (see above): complete the interrupted reap's delete. Tolerate a
                // concurrent absence so a re-run after a crash mid-sweep is a clean no-op.
                match fs.remove(&name) {
                    Ok(()) => changed = true,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(StorageError::Io(e)),
                }
            } else {
                // A non-manifest id INSIDE the remote prefix: ambiguous, so preserve the bytes.
                Self::quarantine_relocate_orphan(fs, &name)?;
                changed = true;
            }
        }
        if changed {
            // One durable directory sync covers every unlink above (same-dir batching, as the
            // REMOTE-cache purge below does).
            fs.sync_dir().map_err(StorageError::Io)?;
        }
        Ok(())
    }

    /// The bounded chunk size of [`Log::quarantine_relocate_orphan`]'s streaming copy (1 MiB):
    /// large enough to amortize per-call IO overhead, small enough that boot memory never scales
    /// with the orphan's size.
    const QUARANTINE_COPY_CHUNK_BYTES: u64 = 1 << 20;

    /// QUARANTINE-relocates one ambiguous orphan file into the `orphans/` subdirectory (#1153):
    /// copy the bytes, fsync the copy and the subdirectory, and only THEN unlink the original (the
    /// caller dir-syncs the parent). Never destroys bytes — the copy is durable before the unlink —
    /// and idempotent across a crash at any step: a partial copy left by a crashed sweep is simply
    /// REWRITTEN from the still-present original on the re-run (open-or-create + exact `set_len`,
    /// the same overwrite discipline as `FsColdStore::put`).
    ///
    /// The copy STREAMS in bounded chunks ([`Self::QUARANTINE_COPY_CHUNK_BYTES`]): an orphan can be
    /// a full segment and this runs at BOOT, so a whole-file `Vec` would make startup memory scale
    /// with the largest orphan (an OOM hazard), for zero durability benefit — the ordering
    /// guarantee lives in the fsync-then-unlink sequencing, not in the copy's granularity.
    fn quarantine_relocate_orphan(fs: &F, name: &str) -> Result<(), StorageError> {
        let source = fs.open(name)?;
        let len = source.len()?;
        let orphans = fs.subdir(COLD_ORPHANS_SUBDIR)?;
        let dest = match orphans.create_new(name) {
            Ok(file) => file,
            // A prior crashed sweep may have left a partial copy: rewrite it from the original.
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => orphans.open(name)?,
            Err(e) => return Err(StorageError::Io(e)),
        };
        let mut buf = vec![
            0u8;
            usize::try_from(len.min(Self::QUARANTINE_COPY_CHUNK_BYTES))
                .expect("chunk is bounded to 1 MiB, which fits usize")
        ];
        let mut offset = 0u64;
        while offset < len {
            let n_u64 = (len - offset).min(Self::QUARANTINE_COPY_CHUNK_BYTES);
            let n = usize::try_from(n_u64).expect("chunk is bounded to 1 MiB, which fits usize");
            source.read_exact_at(&mut buf[..n], offset)?;
            dest.write_all_at(&buf[..n], offset)?;
            offset += n_u64;
        }
        dest.set_len(len)?;
        dest.sync_all()?;
        orphans.sync_dir()?;
        // The copy is durable: the original may now leave the flat directory.
        fs.remove(name)?;
        Ok(())
    }

    /// Best-effort startup sweep of ORPHANED cold OBJECTS (#1153): deletes any object whose id is
    /// provably reaped — absent from the durable manifest AND strictly below the floor no retained
    /// data sits under (the smallest still-remote id) — closing the bounded object leak a crash
    /// between the reap's durable manifest-entry removal and its best-effort object delete can
    /// leave. Runs when the backend is attached (`Log::set_cold_store`, the first moment a store
    /// handle exists after open).
    ///
    /// An EMPTY manifest sweeps NOTHING: with no remote prefix, "provably reaped" is unprovable —
    /// in particular a manifest that recovered from external damage as empty (#1142) would make
    /// every formerly-remote object look reaped, and deleting them destroys the SOLE copies. (The
    /// one leak this refusal leaves — every remote segment reaped and the last object delete
    /// crashed — is bounded and is cleared by this same sweep after the next offload re-establishes
    /// a min-remote floor.) For the damaged case specifically the refusal is durable: the sweep
    /// also refuses while [`Log::cold_orphan_sweeps_blocked`] holds (the in-memory damaged flag or
    /// the [`COLD_MANIFEST_DAMAGED_FILE`] sentinel), which is what blocks the DELAYED variant where
    /// a later offload persists a healthy-looking manifest over the damaged file.
    ///
    /// ## Single-owner contract (#1190)
    /// LIST-BASED sweeping is sound ONLY while exactly ONE log owns the store root: `list()`
    /// returning a key this log's manifest does not know is precisely what "orphan" MEANS here. If
    /// two logs ever shared one root (they do not today — the engine roots each backend per log,
    /// and `Log::set_cold_store` documents the contract at the attach point), each log's live
    /// objects would be the other's "orphans" and this sweep would destroy them. Any future
    /// root-sharing must move to per-log key prefixes with a prefix-scoped `list()` BEFORE this
    /// sweep may keep running (ref #1190).
    ///
    /// NEVER deletes (a) an object the manifest still records REMOTE (the sole durable copy of live
    /// data — the manifest check is the safety property, the floor is belt-and-braces), (b) an
    /// object at or above the floor (a crash mid-offload legitimately leaves an uncommitted upload
    /// for a still-local id; the idempotent re-offload overwrites it), or (c) any key that does not
    /// parse as a canonical cold-object name (a foreign object is never classified). Best-effort
    /// throughout — a list/delete failure only defers the sweep to the next open, exactly as the
    /// reap treats its own object delete — and a backend that cannot enumerate (`list() == None`,
    /// e.g. the S3 backend) skips it entirely, leaving today's bounded-leak behavior.
    fn sweep_orphan_cold_objects(&self) {
        let Some(store) = self.cold_store.as_ref() else {
            return;
        };
        let Some(manifest) = self.cold_manifest.as_ref() else {
            return;
        };
        match Self::cold_orphan_sweeps_blocked(&self.fs, manifest, "orphan-cold-objects") {
            Ok(false) => {}
            // Blocked: refuse (the guard already warned).
            Ok(true) => return,
            // The sentinel could not even be probed: refuse, with a DISTINCT warning — the
            // guard's blocked-warning never fired on this path, and a persistently unreadable
            // directory must not silently conceal the damage state. This sweep is best-effort
            // by contract, and fail-closed beats sweeping over a directory whose damage record
            // is unreadable.
            Err(e) => {
                tracing::warn!(
                    sweep = "orphan-cold-objects",
                    error = %e,
                    sentinel_file = COLD_MANIFEST_DAMAGED_FILE,
                    "cold-storage orphan sweep REFUSED: probing the damaged-manifest sentinel \
                     FAILED, so the damage state is unknown; nothing is swept until the probe \
                     succeeds (fail-closed)"
                );
                return;
            }
        }
        let Some((&min_remote, _)) = manifest.entries().first_key_value() else {
            // An EMPTY manifest proves nothing is reaped-remote (see above): sweep NOTHING. The
            // superficially-attractive fallback floor (the oldest LOCAL slot id) sits ABOVE every
            // formerly-remote id, so on an empty-recovered manifest it would classify every remote
            // object "provably reaped" and hard-delete the only copies.
            return;
        };
        let floor = min_remote;
        let Ok(Some(keys)) = store.list() else {
            return;
        };
        for key in keys {
            let Some(id) = parse_cold_object_name(&key) else {
                continue;
            };
            if id < floor && !manifest.contains(id) {
                // Idempotent delete (absent is Ok), best-effort: a failure leaves the same bounded
                // leak this sweep exists to clear, retried at the next open.
                let _ = store.delete(&key);
            }
        }
    }

    /// Splices ALL the manifest's offloaded segments into `self.segments` as a contiguous PREFIX below
    /// the recovered oldest LOCAL segment, validating that the offloaded set abuts the local chain
    /// exactly (offset/seq contiguity). A manifest inconsistent with the on-disk chain fails closed —
    /// never a silent reinterpretation. The offloaded records still count toward retention totals
    /// (they are retained data, just tiered off local disk).
    ///
    /// Every REMOTE id was already EXCLUDED from the local chain scan at open (a restored cache file
    /// is "absent until verified"), so no offloaded segment is in `self.segments` yet and the whole
    /// offloaded set is the prefix — including the crash-after-manifest-before-delete window (a
    /// segment whose local file lingers is spliced from the manifest here and its cache file is
    /// reconciled on read, never double-counted).
    fn splice_cold_prefix(&mut self) -> Result<(), StorageError> {
        let Some(manifest) = self.cold_manifest.as_ref() else {
            return Ok(());
        };
        if manifest.entries().is_empty() {
            return Ok(());
        }
        // Copy the entries out (id-ascending == base-offset-ascending), so we can mutate `segments`.
        let entries: Vec<ColdEntry> = manifest.entries().values().copied().collect();
        // The offloaded prefix must abut the recovered oldest LOCAL segment (or, if there is none,
        // there is nothing valid to abut and the manifest is inconsistent with the local chain).
        let local_oldest_base = self
            .segments
            .first()
            .map(SegmentSlot::covered_base_offset)
            .ok_or(StorageError::ColdManifestCorrupt)?;
        // Validate internal contiguity (offset AND seq), strictly ascending, and the abutment to the
        // local chain. Any disagreement is a fail-closed refuse, never a fabricated chain.
        let mut splice_bytes = 0u64;
        let mut splice_count = 0u64;
        let mut new_slots: Vec<SegmentSlot> = Vec::with_capacity(entries.len());
        for (i, entry) in entries.iter().enumerate() {
            if let Some(next) = entries.get(i + 1) {
                let abuts_offset =
                    entry.base_offset.checked_add(entry.record_count) == Some(next.base_offset);
                let abuts_seq =
                    entry.base_seq.checked_add(entry.record_count) == Some(next.base_seq);
                if !abuts_offset || !abuts_seq {
                    return Err(StorageError::ColdManifestCorrupt);
                }
            } else {
                // The highest offloaded segment must end exactly where the local chain begins.
                if entry.base_offset.checked_add(entry.record_count) != Some(local_oldest_base) {
                    return Err(StorageError::ColdManifestCorrupt);
                }
            }
            let record_bytes = entry
                .byte_len
                .saturating_sub(SEGMENT_HEADER_LEN as u64)
                .saturating_sub(SEGMENT_FOOTER_LEN as u64);
            splice_bytes = splice_bytes.saturating_add(record_bytes);
            splice_count = splice_count.saturating_add(entry.record_count);
            new_slots.push(SegmentSlot {
                id: entry.id,
                base_offset: entry.base_offset,
                record_count: entry.record_count,
                max_timestamp_ms: entry.max_timestamp_ms,
                record_bytes,
                compacted_covered: None,
            });
        }
        // Prepend the offloaded prefix, oldest first. The local chain (including the active segment,
        // never offloaded) follows unchanged, so `next_offset`/`next_seq`/`active_id` are untouched.
        new_slots.append(&mut self.segments);
        self.segments = new_slots;
        self.sealed_record_bytes = self.sealed_record_bytes.saturating_add(splice_bytes);
        self.total_record_count = self.total_record_count.saturating_add(splice_count);
        Ok(())
    }

    /// Ensures the durable cold-segment manifest exists and is open, creating `cold-manifest.ckpt`
    /// (and dir-syncing its new entry) on first use. Called before the first offload records an entry,
    /// so a log that never offloads never creates the file (default-OFF, byte-identical).
    fn ensure_cold_manifest(&mut self) -> Result<(), StorageError> {
        if self.cold_manifest.is_some() {
            return Ok(());
        }
        let file = if self
            .fs
            .exists(COLD_MANIFEST_FILE)
            .map_err(StorageError::Io)?
        {
            self.fs.open(COLD_MANIFEST_FILE).map_err(StorageError::Io)?
        } else {
            let f = self
                .fs
                .create_new(COLD_MANIFEST_FILE)
                .map_err(StorageError::Io)?;
            // The new manifest file's directory entry must be durable before its first slot write.
            self.fs.sync_dir().map_err(StorageError::Io)?;
            f
        };
        let manifest = ColdManifest::open(file)?;
        if manifest.recovered_damaged() {
            // Unreachable through Log::open (which would have installed the manifest), but if a
            // manifest file ever materializes between open and first offload, record its damage
            // with the same durable fail-closed discipline.
            Self::record_cold_manifest_damage(&self.fs)?;
        }
        self.cold_manifest = Some(manifest);
        Ok(())
    }

    /// Offloads eligible COLD sealed segments to the [`ColdStore`], oldest first, and returns how many
    /// were tiered out (#643). A no-op when offload is disabled or no backend is attached.
    ///
    /// ## Policy (deterministic, documented)
    /// A sealed segment is offload-eligible iff it is a non-active, non-compacted sealed predecessor
    /// AND there are more than `keep_recent_segments` sealed segments (so it is among the oldest
    /// `sealed_count - keep_recent_segments`). Offload proceeds strictly oldest-first and STOPS at the
    /// first compacted segment, so the offloaded set stays a CONTIGUOUS PREFIX of the chain — which is
    /// what lets recovery splice it back as a prefix. (Offloading compacted v2 segments and non-prefix
    /// holes are deferred follow-ups.)
    ///
    /// ## Crash safety (the load-bearing ordering)
    /// Per segment: upload the bytes to the cold store (durable) → record the segment REMOTE in the
    /// manifest and fsync it (the COMMIT POINT) → only THEN delete the local file. A crash before the
    /// manifest commit recovers fully-local (the still-present file is authoritative; the orphaned
    /// object is overwritten by an idempotent re-offload); a crash after the commit recovers
    /// fully-remote-and-recorded. A local segment is NEVER unlinked before both its remote copy and
    /// its manifest entry are durable.
    ///
    /// # Errors
    /// Propagates an IO/upload error or [`StorageError::ColdManifestFull`]; on any error the offloaded
    /// prefix so far is durable and consistent (a contiguous remote prefix), so a retry resumes.
    pub fn offload_cold_segments(&mut self) -> Result<u64, StorageError> {
        if !self.cold_config.enabled || self.cold_store.is_none() {
            return Ok(0);
        }
        // At-rest encryption FAIL-CLOSED (#780 phase 2): offload/restore of encrypted segments needs its
        // own re-verification path (phase 3). Only reached when offload is ENABLED on an encrypted log.
        if self.at_rest.is_encrypted() {
            return Err(StorageError::EncryptedMaintenanceUnsupported);
        }
        self.finish_deletions()?;
        // The last one stays, even if it is finished because the next one could not be started: without it, the
        // next start would not know where the log goes on.
        let sealed_count = self.segments.len().saturating_sub(1);
        let keep = usize::try_from(self.cold_config.keep_recent_segments).unwrap_or(usize::MAX);
        if sealed_count <= keep {
            return Ok(0);
        }
        let offload_upto = sealed_count - keep;
        let mut offloaded = 0u64;
        for i in 0..offload_upto {
            let slot = self.segments[i];
            if self.is_segment_remote(slot.id) {
                // Already offloaded (part of the contiguous remote prefix): skip.
                continue;
            }
            if slot.compacted_covered.is_some() {
                // Phase 1 does not offload compacted (v2) segments; stop here so the remote set stays
                // a contiguous prefix (never a compacted hole below a later offloaded segment).
                break;
            }
            self.offload_one_segment(slot)?;
            offloaded = offloaded.saturating_add(1);
        }
        Ok(offloaded)
    }

    /// Offloads ONE ordinary sealed segment with the crash-safe upload → manifest → delete ordering.
    fn offload_one_segment(&mut self, slot: SegmentSlot) -> Result<(), StorageError> {
        let name = segment_file_name(slot.id);
        // 1) Read the whole local segment file (header + records + footer) and checksum it.
        let file = self.fs.open(&name)?;
        let byte_len = file.len()?;
        if byte_len < (SEGMENT_HEADER_LEN + SEGMENT_FOOTER_LEN) as u64 {
            // A sealed segment is always at least a header + footer; anything shorter is not a
            // tierable sealed segment (never a live sealed predecessor). Refuse fail-closed.
            return Err(StorageError::ColdCorrupt {
                segment_id: slot.id,
            });
        }
        let byte_len_usize = usize::try_from(byte_len).map_err(|_| StorageError::ColdCorrupt {
            segment_id: slot.id,
        })?;
        let mut bytes = vec![0u8; byte_len_usize];
        file.read_exact_at(&mut bytes, 0)?;
        let crc = crc32c::crc32c(&bytes);
        // The base sequence lives only in the segment header (not the in-memory slot), so decode it.
        let header = SegmentHeader::decode(&bytes[..SEGMENT_HEADER_LEN])?;
        if header.segment_id != slot.id {
            return Err(StorageError::ColdCorrupt {
                segment_id: slot.id,
            });
        }
        let entry = ColdEntry {
            id: slot.id,
            base_offset: slot.base_offset,
            base_seq: header.base_seq.get(),
            record_count: slot.record_count,
            max_timestamp_ms: slot.max_timestamp_ms,
            byte_len,
            crc32c: crc,
            compacted: false,
        };
        // 2) Upload to the cold store (durable) BEFORE the manifest records it.
        let store = self
            .cold_store
            .as_ref()
            .ok_or(StorageError::ColdStoreUnavailable {
                segment_id: slot.id,
            })?;
        store
            .put(&cold_object_name(slot.id), &bytes)
            .map_err(|e| StorageError::ColdFetch {
                segment_id: slot.id,
                source: e,
            })?;
        // 3) THE COMMIT POINT: record the segment REMOTE in the durable manifest (fsync). After this
        //    returns, the offload is committed and the local file may be safely deleted.
        self.ensure_cold_manifest()?;
        self.cold_manifest
            .as_mut()
            .expect("ensure_cold_manifest installed it")
            .insert(entry)?;
        // 4) Only now, with BOTH the object and the manifest entry durable, delete the local file.
        self.fs.remove(&name)?;
        self.fs.sync_dir()?;
        // 5) Drop the retired local segment's resident seek index + cached reader (its file is gone).
        self.evict_segment_index(slot.id);
        // 6) Republish the off-actor read plane so its snapshot marks the segment REMOTE (a read of it
        //    now falls back through the actor, which restores-on-access).
        self.republish_read_plane();
        Ok(())
    }

    /// Restore-on-access (#643): make REMOTE segment `id` readable locally. Its `seg-<id>.log` is a
    /// process-lifetime restore CACHE (a re-fetchable copy of the offloaded object). A cache file
    /// present WITHIN a run was written by THIS process's restore below — AFTER the fetched bytes were
    /// verified against the manifest — so it is trusted by existence; only an absent one is fetched.
    /// A torn/stale cache from a PRIOR run's crash never reaches here: [`Log::open`] PURGES every
    /// REMOTE id's cache file before recovery, so a read always starts from either a valid cache this
    /// run wrote or a clean fetch. Idempotent; runs on the actor.
    ///
    /// A fetch or verification failure is a TYPED, fail-closed error surfaced to the reader (never a
    /// silent gap or a phantom record): the poisoned bytes are never materialized as a local segment.
    fn ensure_segment_local(&self, id: u64) -> Result<(), StorageError> {
        let name = segment_file_name(id);
        if self.fs.exists(&name).map_err(StorageError::Io)? {
            // Present: a genuine local segment, or a cache this run already restored (verified before
            // it was written). Trusted by existence — `Log::open` purged any stale/torn prior cache.
            return Ok(());
        }
        let Some(entry) = self.cold_manifest.as_ref().and_then(|m| m.get(id)).copied() else {
            // Absent and NOT recorded REMOTE: let the caller's normal open surface a genuine NotFound.
            return Ok(());
        };
        let store = self
            .cold_store
            .as_ref()
            .ok_or(StorageError::ColdStoreUnavailable { segment_id: id })?;
        let bytes = store
            .get(&cold_object_name(id))
            .map_err(|e| StorageError::ColdFetch {
                segment_id: id,
                source: e,
            })?;
        // Verify the fetched bytes (length + CRC32C + a structural header/footer scan) BEFORE
        // materializing them, so a corrupt object store fails closed rather than caching garbage.
        Self::verify_fetched_segment(id, &entry, &bytes)?;
        match self.fs.create_new(&name) {
            Ok(file) => {
                file.write_all_at(&bytes, 0)?;
                file.sync_all()?;
                self.fs.sync_dir()?;
            }
            // A benign race on a shared fs: the bytes are byte-identical (both manifest-verified).
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(StorageError::Io(e)),
        }
        Ok(())
    }

    /// Re-verifies fetched offloaded-segment bytes against the manifest entry, fail-closed on any
    /// mismatch (#643): the byte length, the CRC32C over the whole file, and a decodable header whose
    /// id/base match. A corrupt object store therefore fails closed rather than delivering garbage.
    ///
    /// The bytes are then the ones that were uploaded. Records in them can still be damaged, if they were at
    /// that time. Reading the segment finds that out, and still gets the others.
    fn verify_fetched_segment(
        id: u64,
        entry: &ColdEntry,
        bytes: &[u8],
    ) -> Result<(), StorageError> {
        if bytes.len() as u64 != entry.byte_len || crc32c::crc32c(bytes) != entry.crc32c {
            return Err(StorageError::ColdCorrupt { segment_id: id });
        }
        let header = SegmentHeader::decode(bytes)
            .map_err(|_| StorageError::ColdCorrupt { segment_id: id })?;
        if header.segment_id != id
            || header.base_offset.get() != entry.base_offset
            || header.base_seq.get() != entry.base_seq
        {
            return Err(StorageError::ColdCorrupt { segment_id: id });
        }
        Ok(())
    }

    /// Deletes the file of the segment `id`. A crash can still undo that until [`Log::sync_deletions`].
    fn delete_segment_file(&mut self, id: u64) -> Result<(), StorageError> {
        match self.fs.remove(&segment_file_name(id)) {
            // It is gone, whoever deleted it.
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        self.leftovers.sync_owed = true;
        Ok(())
    }

    /// Makes sure that a crash cannot undo the last deletions.
    fn sync_deletions(&mut self) -> Result<(), StorageError> {
        if self.leftovers.sync_owed {
            self.fs.sync_dir()?;
            self.leftovers.sync_owed = false;
        }
        Ok(())
    }

    /// Deletes the files that are not part of the log, for good. Everything that takes something else out of
    /// the log must do this first ([`Leftovers`]).
    fn finish_deletions(&mut self) -> Result<(), StorageError> {
        // After a restart, this makes sure of the segments that have replaced these files.
        self.sync_deletions()?;
        while let Some(&id) = self.leftovers.ids.last() {
            self.delete_segment_file(id)?;
            self.leftovers.ids.pop();
        }
        self.sync_deletions()
    }

    /// Deletes the OLDEST segment, which the caller has checked is not the active one, and returns what that
    /// has freed. If it fails, the segment is still there.
    ///
    /// Of a REMOTE (offloaded) segment (#643), the manifest entry goes FIRST, durably, so that no dangling
    /// pointer can survive a crash. Deleting the cold object and a lingering local cache file is best effort
    /// after that: a failure leaks a bounded orphan, which the sweep of a later start removes, and never
    /// blocks retention.
    fn retire_oldest(&mut self) -> Result<ReapOutcome, StorageError> {
        // This includes the sync for the segment before this one. A crash could otherwise undo the deletion
        // of that one only, which leaves a hole in the log.
        self.finish_deletions()?;
        let oldest = self.segments[0];
        match self.cold_manifest.as_mut() {
            Some(manifest) if manifest.contains(oldest.id) => {
                manifest.remove(oldest.id)?;
                if let Some(store) = self.cold_store.as_ref() {
                    let _ = store.delete(&cold_object_name(oldest.id));
                }
                let _ = self.fs.remove(&segment_file_name(oldest.id));
                let _ = self.fs.sync_dir();
            }
            _ => self.delete_segment_file(oldest.id)?,
        }
        self.segments.remove(0);
        // Its resident seek index (#483) and its cached reader go with it, so that they never outlive the
        // segment they describe.
        self.evict_segment_index(oldest.id);
        self.sealed_record_bytes = self.sealed_record_bytes.saturating_sub(oldest.record_bytes);
        self.total_record_count = self.total_record_count.saturating_sub(oldest.record_count);
        Ok(ReapOutcome {
            segments_reaped: 1,
            bytes_reaped: oldest.record_bytes,
        })
    }

    /// Reclaims disk by deleting whole OLD SEALED segments under any of three composable retention
    /// [`RetentionBounds`] (size, age, count), but NEVER a segment any consumer still needs (the
    /// consumer-safe segment reaper, refs #13, #80). This is the drain side of the overflow policy
    /// that complements the byte-cap shed ([`LogConfig::max_total_bytes`], #259): the cap sheds new
    /// produces when the log is full, this frees space as consumers drain.
    ///
    /// `protect_below_offset` is the floor below which records are safe to drop: every consumer has
    /// committed at least this far, so no consumer still needs any record with an offset strictly
    /// below it. The caller passes the MINIMUM committed offset across every consumer group, so the
    /// slowest group's unconsumed records are never reaped.
    ///
    /// Looping from the OLDEST sealed segment, a segment `segments[0]` is unlinked only while ALL
    /// of these hold:
    /// - SOME enabled bound says it should go: the log is over the byte bound
    ///   (`durable_record_bytes() > bounds.max_bytes`, with `max_bytes != 0`), OR over the count
    ///   bound (`durable_record_count() > bounds.max_messages`, with `max_messages != 0`), OR the
    ///   oldest sealed segment is older than the age bound (its MAXIMUM record timestamp is below
    ///   `now - bounds.max_age_ms`, with `max_age_ms != 0`, so EVERY record in it has aged out).
    ///   When every bound is `0` (the default), nothing is ever eligible and the reaper is OFF.
    /// - more than one segment exists, so the ACTIVE segment (the last slot) is never reaped;
    /// - the oldest sealed segment is ENTIRELY consumed: since segments are contiguous,
    ///   `segments[0]` ends exactly where `segments[1]` begins, so every record in `segments[0]`
    ///   has offset `< segments[1].base_offset`. The segment is fully consumed iff
    ///   `segments[1].base_offset <= protect_below_offset`, which guarantees every record in it is
    ///   below the protect floor and so needed by no consumer.
    ///
    /// The loop stops as soon as no enabled bound is satisfied for the oldest segment, the next
    /// oldest segment is not fully consumed (`segments[1].base_offset > protect_below_offset`), or
    /// only the active segment remains. A whole segment is unlinked or left untouched; a record
    /// inside a segment is never rewritten or partially removed.
    ///
    /// `now` is read from the log's clock seam (so the deterministic simulation drives it, never
    /// the host wall clock) and compared against each oldest segment's running
    /// max timestamp (set when the segment was sealed and recomputed at recovery). The max (not
    /// the min) timestamp is used so age never deletes a segment that still holds a record newer
    /// than the bound.
    ///
    /// Each deletion is crash-safe: a file is only removed once the removal of the one before it is
    /// durable, and the pass ends by making the last one durable. So a crash leaves a shorter contiguous
    /// chain with a non-zero start, which recovery accepts, or one that is longer by the segment that was
    /// removed last.
    ///
    /// The running `sealed_record_bytes` and `total_record_count` totals are decremented by exactly what the
    /// segment had added to them, so after a reap they still equal a fresh reopen's recomputed values.
    ///
    /// Returns a [`ReapOutcome`] reporting the segments and bytes reclaimed (zero for a no-op).
    ///
    /// # Errors
    /// Returns [`StorageError`] from deleting a segment or syncing the directory. The log is still
    /// consistent then: it no longer has the segments that were deleted before the failure, and still has
    /// the one that could not be. The next pass goes on where this one stopped.
    pub fn reap(
        &mut self,
        bounds: RetentionBounds,
        protect_below_offset: u64,
    ) -> Result<ReapOutcome, StorageError> {
        let mut outcome = ReapOutcome::default();
        self.reap_into(&mut outcome, bounds, protect_below_offset)?;
        Ok(outcome)
    }

    /// Deletes all messages. The log goes on where it was: the next message gets the same offset as without this, so
    /// the positions of consumers stay right.
    ///
    /// # Errors
    /// [`StorageError`] if a segment cannot be deleted, or if there is no space for the next one. The log still has
    /// the messages that were not deleted before that.
    pub(crate) fn purge(&mut self) -> Result<ReapOutcome, StorageError> {
        let mut outcome = ReapOutcome::default();
        // The first round makes room for the next segment.
        self.retire_all_but_newest(&mut outcome)?;
        self.ensure_writable()?;
        if self.active_record_bytes() > 0 {
            self.roll()?;
        }
        self.retire_all_but_newest(&mut outcome)?;
        Ok(outcome)
    }

    /// Deletes all segments except the newest one, and adds them to `outcome`.
    fn retire_all_but_newest(&mut self, outcome: &mut ReapOutcome) -> Result<(), StorageError> {
        while let Some(freed) = self.reap_oldest_forced()? {
            outcome.segments_reaped += freed.segments_reaped;
            outcome.bytes_reaped += freed.bytes_reaped;
        }
        self.sync_deletions()
    }

    /// Does what [`Log::reap`] does, and adds to `outcome` what has been deleted, also if it fails after that.
    fn reap_into(
        &mut self,
        outcome: &mut ReapOutcome,
        bounds: RetentionBounds,
        protect_below_offset: u64,
    ) -> Result<(), StorageError> {
        let expired = self.expired_segments(bounds, protect_below_offset);
        let result: Result<(), StorageError> = (0..expired).try_for_each(|_| {
            let freed = self.retire_oldest()?;
            outcome.segments_reaped += freed.segments_reaped;
            outcome.bytes_reaped += freed.bytes_reaped;
            Ok(())
        });
        // A reap RETIRED sealed segments (raising `oldest` and deleting their files), so REPUBLISH
        // the off-actor read plane (#539) — the new sealed snapshot no longer references the
        // now-deleted files, so a concurrent reader can never seek into a reaped segment. The flushed
        // frontier is unchanged by a reap (the head only ever loses a PREFIX), but republishing it is
        // harmless and keeps the publish path uniform. A no-op if nothing was reaped or no plane is
        // built. A consumer below the new `oldest` already gets the through-actor truncation signal.
        if outcome.segments_reaped > 0 {
            self.republish_read_plane();
        }
        result.and_then(|()| self.sync_deletions())
    }

    /// Does what is due after a commit but has nothing to do with the messages in it: deletes the segments
    /// that `bounds` no longer keep ([`Log::reap`]), and compacts others ([`Log::maybe_compact`]).
    ///
    /// The messages are safe on disk whether or not this succeeds. So a failure is part of the result and
    /// not an error, and until some time has passed after it, further calls do nothing.
    ///
    /// A log at its size limit gets no more commits, so it needs a call before a message is refused. It makes
    /// room as soon as what is in the way may be deleted.
    ///
    /// If the log keeps track of its producers, it also saves their numbers when that is due, and before the
    /// messages go that they are from ([`Log::track_producers`]).
    pub fn housekeep(
        &mut self,
        bounds: RetentionBounds,
        protect_below_offset: u64,
        compaction: &crate::compaction::CompactionConfig,
    ) -> Housekeeping {
        let done = self.with_producers(|producers, log| {
            producers.housekeep(log, bounds, protect_below_offset, compaction)
        });
        done.unwrap_or_else(|| self.housekeep_messages(bounds, protect_below_offset, compaction))
    }

    /// Does what [`Log::housekeep`] does, but nothing for the numbers of the producers.
    pub(crate) fn housekeep_messages(
        &mut self,
        bounds: RetentionBounds,
        protect_below_offset: u64,
        compaction: &crate::compaction::CompactionConfig,
    ) -> Housekeeping {
        let mut done = Housekeeping::default();
        if !self.is_housekeeping_due() {
            return done;
        }
        let result = self
            .finish_segment_in_the_way(bounds)
            .and_then(|()| self.finish_deletions())
            .and_then(|()| self.reap_into(&mut done.reaped, bounds, protect_below_offset))
            .map_err(|e| (HousekeepingStep::Retention, e))
            .and_then(|()| match self.maybe_compact(compaction) {
                Ok(_) => Ok(()),
                Err(e) => Err((HousekeepingStep::Compaction, e)),
            });
        if result.is_err() {
            self.pause_housekeeping();
        }
        done.failed = result.err();
        done
    }

    /// Deletes what `bounds` do not keep and no consumer needs, as [`Log::housekeep`] does, but also from the active
    /// segment, which is finished first if it has nothing else.
    ///
    /// This is for a limit that counts the messages of several logs. When it is reached, all of them can be in active
    /// segments, and none of the logs is at a limit of its own. The caller goes through all of them to find something
    /// to delete, so this touches no file if there is nothing. If a deletion could not be made durable, the next
    /// [`Log::housekeep`] makes up for it.
    pub fn reap_with_active(
        &mut self,
        bounds: RetentionBounds,
        protect_below_offset: u64,
    ) -> Housekeeping {
        if self.expired_with_active(bounds, protect_below_offset) == 0 {
            return Housekeeping::default();
        }
        if let Err(e) = self.finish_expired_segment(bounds, protect_below_offset) {
            self.pause_housekeeping();
            return Housekeeping {
                failed: Some((HousekeepingStep::Retention, e)),
                ..Housekeeping::default()
            };
        }
        let compaction = crate::compaction::CompactionConfig::default();
        self.housekeep(bounds, protect_below_offset, &compaction)
    }

    /// Finishes the active segment if `bounds` keep nothing of the log, this segment included, and no consumer needs
    /// it. It does nothing while the housekeeping waits after a failure.
    pub(crate) fn finish_expired_segment(
        &mut self,
        bounds: RetentionBounds,
        protect_below_offset: u64,
    ) -> Result<(), StorageError> {
        let expired = self.expired_with_active(bounds, protect_below_offset);
        if expired < self.segments.len() || !self.is_housekeeping_due() {
            return Ok(());
        }
        self.finish_active_segment(0)
    }

    /// Finishes the active segment if it is in the way, so that it can be deleted, too:
    ///
    /// - At the size limit, if much of that is in this segment. Without all finished segments, less than a
    ///   quarter of the limit is in use then. The segment can be that large if there was no limit or a higher
    ///   one when it was started, or if a message is.
    /// - On a full disk, if there is no other segment. That only matters if `bounds` can delete one.
    /// - If messages are only kept for a time, and an eighth of that is over since the segment was started, or a second if
    ///   that is longer. A segment goes when its newest message is old enough. So one with few messages would stay for long
    ///   after the first of them could go.
    pub(crate) fn finish_segment_in_the_way(
        &mut self,
        bounds: RetentionBounds,
    ) -> Result<(), StorageError> {
        if self.is_at_capacity() {
            self.finish_active_segment(self.config.max_total_bytes / 4)
        } else if self.is_disk_full && bounds != RetentionBounds::default() {
            self.finish_only_segment()
        } else if bounds.max_age_ms != 0
            && self.is_active_older_than((bounds.max_age_ms / 8).max(1_000))
        {
            self.finish_active_segment(0)
        } else {
            Ok(())
        }
    }

    fn is_active_older_than(&self, millis: u64) -> bool {
        self.active.as_ref().is_some_and(|active| {
            let started = active.header().created_unix_ms;
            started.saturating_add(millis) <= self.clock.now_unix_millis()
        })
    }

    /// Finishes the active segment if the log has no other one.
    fn finish_only_segment(&mut self) -> Result<(), StorageError> {
        match self.segments.len() {
            1 => self.finish_active_segment(0),
            _ => Ok(()),
        }
    }

    /// Finishes the active segment if its records have more than `bytes`. If the disk does not even have space
    /// for that, this does nothing. The deletions that follow make some for the next call.
    fn finish_active_segment(&mut self, bytes: u64) -> Result<(), StorageError> {
        let finished = self.ensure_writable().and_then(|()| {
            if self.active_record_bytes() > bytes {
                self.roll()?;
            }
            Ok(())
        });
        match finished {
            Err(StorageError::DiskFull(_)) => Ok(()),
            finished => finished,
        }
    }

    /// Whether [`Log::housekeep`] would do anything now: the log can still be written to, and the last failure
    /// is long enough ago.
    pub(crate) fn is_housekeeping_due(&self) -> bool {
        self.freeze_reason.is_none() && self.now_monotonic() >= self.housekeeping_resumes_at
    }

    /// Lets [`Log::housekeep`] wait after a failure.
    pub(crate) fn pause_housekeeping(&mut self) {
        self.housekeeping_resumes_at = self
            .now_monotonic()
            .saturating_add(HOUSEKEEPING_PAUSE_NANOS);
    }

    /// The size-only segment reaper: deletes whole old sealed segments while the durable log
    /// exceeds `max_retained_bytes` (refs #13, #80). A thin wrapper over [`Log::reap`] with only
    /// the byte bound set, preserved for callers and tests that want the byte bound alone; `0`
    /// means UNLIMITED (the byte bound is off, the default). See [`Log::reap`] for the full
    /// consumer-safety, ordering, and accounting contract.
    ///
    /// # Errors
    /// As [`Log::reap`].
    pub fn reap_to_size(
        &mut self,
        max_retained_bytes: u64,
        protect_below_offset: u64,
    ) -> Result<ReapOutcome, StorageError> {
        self.reap(
            RetentionBounds {
                max_bytes: max_retained_bytes,
                ..RetentionBounds::default()
            },
            protect_below_offset,
        )
    }

    /// FORCE-reaps the OLDEST sealed segment, IGNORING consumer-safety: the disk-full drop-oldest
    /// reclamation primitive (#82). Unlike [`Log::reap`], this does NOT protect a slow consumer's
    /// unconsumed records, so it may delete records below a group's cursor; the caller (the engine
    /// under the drop-oldest policy) is responsible for surfacing the resulting below-earliest
    /// truncation to that consumer (#84). It still NEVER reaps the active segment: with only the
    /// active segment present (one slot), it returns `Ok(None)` and reclaims nothing, so a single
    /// oversized in-flight set cannot wedge the log empty.
    ///
    /// The earliest retained offset after a successful force-reap is the new oldest segment's
    /// `base_offset` (see [`Log::earliest_offset`]); a consumer whose cursor is below it has lost
    /// the span `[old_cursor, new_earliest)`.
    ///
    /// Crash-safety and accounting are IDENTICAL to [`Log::reap`].
    ///
    /// Returns `Ok(Some(outcome))` reporting the one segment and its bytes reclaimed, or `Ok(None)`
    /// when only the active segment remains (nothing was reaped).
    ///
    /// # Errors
    /// Returns [`StorageError`] if the segment could not be deleted. It is still there then.
    pub fn reap_oldest_forced(&mut self) -> Result<Option<ReapOutcome>, StorageError> {
        // A second slot must exist so the ACTIVE segment (the last slot) is never reaped. With
        // only one slot (the single segment IS the active one) there is nothing to force-reap.
        if self.segments.len() < 2 {
            return Ok(None);
        }
        let freed = self.retire_oldest()?;
        // If this fails, the segment is gone all the same, and the caller must hear of it. It is tried again
        // before the next deletion.
        let _ = self.sync_deletions();
        // The force-reap RETIRED a sealed segment (raising `oldest`, deleting its file): REPUBLISH
        // the off-actor read plane (#539) so its snapshot drops the now-deleted segment and no
        // concurrent reader can seek into it. A no-op if no plane is built.
        self.republish_read_plane();
        Ok(Some(freed))
    }

    /// Deletes the oldest segment to make room for `record`, which was refused because the log is full, whether
    /// or not its messages were read ([`Log::reap_oldest_forced`]). `None` if that cannot help, so that the
    /// record has to be refused for good:
    ///
    /// - At the size limit of the log, if there is no finished segment.
    /// - On a full disk, if others have taken so much space that all messages of the log together do not take what
    ///   is missing, or if the oldest ones are not on this disk.
    ///
    /// If the active segment is the only one on a full disk, it is finished and deleted. That needs a little space
    /// for the next one.
    ///
    /// The space of a deleted segment need not be free at once, and a snapshot can keep it for long. So the caller
    /// has to see whether it is before it deletes another one, or all messages could go for nothing.
    ///
    /// If the log keeps track of its producers, it saves the numbers of the messages before they go
    /// ([`Log::track_producers`]).
    ///
    /// # Errors
    /// As [`Log::reap_oldest_forced`], and [`StorageError::WriterFrozen`] if finishing the active segment fails.
    pub fn drop_oldest(
        &mut self,
        record: &Append<'_>,
    ) -> Result<Option<ReapOutcome>, StorageError> {
        self.with_producers(Producers::before_drop);
        self.drop_oldest_messages(record)
    }

    fn drop_oldest_messages(
        &mut self,
        record: &Append<'_>,
    ) -> Result<Option<ReapOutcome>, StorageError> {
        match self.prepare_drop(record)? {
            Some(_) => self.reap_oldest_forced(),
            None => Ok(None),
        }
    }

    /// Decides whether [`Log::drop_oldest`] deletes the oldest segment, and finishes it if necessary. Returns where
    /// it ends.
    pub(crate) fn prepare_drop(
        &mut self,
        record: &Append<'_>,
    ) -> Result<Option<u64>, StorageError> {
        let finished = if self.is_at_capacity() {
            self.finish_active_segment(self.config.max_total_bytes / 4)
        } else if self.would_make_room(record) {
            self.finish_only_segment()
        } else {
            return Ok(None);
        };
        // If only the next segment could not be started, the log has said so, and tries it again each time.
        if self.freeze_reason.is_some() {
            finished?;
        }
        Ok(self.segments.get(1).map(SegmentSlot::covered_base_offset))
    }

    /// Whether deleting messages can make room for `record` on a full disk, as far as the log knows.
    fn would_make_room(&self, record: &Append<'_>) -> bool {
        // More than the frame of a record and its subject take, and the header and footer of a segment.
        const OVERHEAD: u64 = 1024;
        // The space of an offloaded segment is on another machine.
        let is_offloaded = |id| matches!(&self.cold_manifest, Some(m) if m.contains(id));
        let is_oldest_here = self.segments.first().is_some_and(|s| !is_offloaded(s.id));
        let record = (record.key.len() + record.headers.len() + record.payload.len()) as u64;
        let missing = self.fs.disk_space().map_or(0, |space| {
            space
                .min_free(self.config.min_free_bytes)
                .saturating_add(record + OVERHEAD)
                .saturating_sub(space.free)
        });
        is_oldest_here && missing <= self.durable_record_bytes()
    }

    /// TRUNCATES the log so its durable bytes end exactly at `target` — dropping the suffix
    /// `[target, next_offset)` and keeping the prefix `[earliest, target)` byte-for-byte. This is the
    /// storage primitive behind C2-I4 leader-epoch divergence truncation (KIP-101, #599): when a
    /// follower discovers (via the epoch cache + the leader's epoch history) that its uncommitted tail
    /// diverges from a new leader's lineage, it truncates EXACTLY to the divergence point, drops only
    /// the genuinely-divergent suffix, and re-fetches forward — never silently diverging, never
    /// over-truncating committed data.
    ///
    /// It REUSES the existing recovery machinery: it performs the physical file surgery (unlink whole
    /// segments above the kept one, `set_len` + fsync the kept segment down to `target`'s record-frame
    /// boundary), then RE-DERIVES every in-memory field by re-running the same [`Log::scan_recover_chain`]
    /// scan over the surviving durable bytes — so the post-truncation log is BYTE-IDENTICAL to a fresh
    /// log of the same prefix, and recovery stays a pure function of the durable bytes (I4). The
    /// truncation is BOUNDED (it drops a measured, reported suffix) and REPORTED (it returns a typed
    /// [`TruncateOutcome`] the caller surfaces as a divergence event — never a silent drop, the beat
    /// over NATS #5576).
    ///
    /// The kept segment is the one holding the LAST surviving record (offset `target - 1`); truncating
    /// to a segment's exact base offset drops that segment wholesale and UNSEALS its predecessor as the
    /// new active writer — so the result is the same shape a fresh log of `target` records has, never a
    /// sealed-tail-plus-empty-active artifact.
    ///
    /// `target` must lie in `[earliest_offset(), next_offset()]`:
    /// - `target == next_offset()` drops nothing (a clean no-op `TruncateOutcome`).
    /// - `target == earliest_offset()` drops the whole retained range (the log stays writable, empty).
    ///
    /// The CALLER guarantees `target` is at or above the committed high-watermark, so committed data
    /// (fsync'd on a quorum, #691) is NEVER truncated — only the uncommitted-divergent suffix is. This
    /// method enforces the durable-range bound; the never-below-HW property is the cluster layer's.
    ///
    /// # Errors
    /// - [`StorageError::TruncateOutOfRange`] if `target` is below the earliest retained offset or
    ///   above the durable head, or lands inside a COMPACTED segment (committed data, out of the
    ///   C2-I4 uncommitted-suffix contract) — fail-closed: the log is left untouched.
    /// - [`StorageError::WriterFrozen`] if the writer is frozen, or an IO/segment error from the file
    ///   surgery or the re-derivation. The unlink-then-truncate order keeps the chain
    ///   valid-prefix-recoverable at every step, so a crash mid-surgery is reconciled by [`Log::open`].
    pub fn truncate_to(&mut self, target: Offset) -> Result<TruncateOutcome, StorageError> {
        // Finish any transient-fault-deferred roll first (#867) so the truncation acts on a fully
        // installed active segment, not a momentarily-deferred one.
        self.ensure_writable()?;
        // Fail closed if the writer is already dead: we never truncate against a frozen log.
        self.active()?;
        let next = self.next_offset.get();
        let earliest = self.earliest_offset().get();
        let target_v = target.get();
        if target_v > next || target_v < earliest {
            return Err(StorageError::TruncateOutOfRange {
                requested: target_v,
                earliest,
                next_offset: next,
            });
        }
        // A truncate to the durable head drops nothing.
        if target_v == next {
            return Ok(TruncateOutcome {
                truncated_to: target_v,
                next_offset_before: next,
                records_dropped: 0,
                bytes_dropped: 0,
                segments_dropped: 0,
            });
        }

        // The durable record bytes BEFORE the surgery, so the reclaimed bytes are the exact drop.
        let bytes_before = self.durable_record_bytes();

        // The kept segment is the one holding the LAST surviving record. When the whole retained range
        // is dropped (`target == earliest`), there is no surviving record, so keep the FIRST segment
        // and empty it to header-only — the log stays writable from `earliest`.
        let keep_idx = if target_v > earliest {
            self.segment_index_for(target_v - 1)
        } else {
            0
        };
        let keep_slot = self.segments[keep_idx];
        // A compacted segment never holds an uncommitted divergent suffix (its records are committed +
        // compacted, always below the caller's HW floor): a target landing in one is out of the C2-I4
        // contract, refused fail-closed.
        if keep_slot.compacted_covered.is_some() {
            return Err(StorageError::TruncateOutOfRange {
                requested: target_v,
                earliest,
                next_offset: next,
            });
        }

        self.finish_deletions()?;

        // Capture the active writer's data end BEFORE dropping it: when the KEPT segment is the
        // active one, its preallocated logical extension can make the file much longer, and the
        // `record_byte_positions` walk below would otherwise eagerly allocate and read the whole
        // zero tail. Bounding the reader at `write_pos` is byte-identical for the walk (zeros
        // decode no frame) and leaves the truncate-down below untouched.
        let keep_data_end = (keep_slot.id == self.active_id)
            .then(|| self.active.as_ref().map(SegmentWriter::write_pos))
            .flatten();

        // Drop the active writer before any file surgery: it is rebuilt from the recovered chain.
        self.active = None;
        let segments_dropped = match self.cut_files(target_v, keep_idx, keep_data_end) {
            Ok(dropped) => dropped,
            Err(e) => {
                let _ = self.freeze("truncating the log failed", &e);
                return Err(e);
            }
        };

        let new_next_offset = self.next_offset.get();
        let records_dropped = next.saturating_sub(new_next_offset);
        let bytes_dropped = bytes_before.saturating_sub(self.durable_record_bytes());
        Ok(TruncateOutcome {
            truncated_to: new_next_offset,
            next_offset_before: next,
            records_dropped,
            bytes_dropped,
            segments_dropped,
        })
    }

    /// The file surgery of [`Log::truncate_to`], and the new in-memory state that follows from it.
    /// Returns how many segments it deleted. The log has no writer if this fails.
    fn cut_files(
        &mut self,
        target_v: u64,
        keep_idx: usize,
        keep_data_end: Option<u64>,
    ) -> Result<u64, StorageError> {
        let keep_slot = self.segments[keep_idx];
        // Unlink every WHOLE segment strictly ABOVE the kept one (its base_offset >= target, so its
        // entire range is in the divergent suffix). `split_off` keeps `[0, keep_idx]` and yields the
        // tail to unlink. Iterate the tail HIGHEST-id-first (reverse order): the single trailing
        // dir-sync below still batches every removal durable together, so under the InMemoryFs
        // canonical crash model (durable reverts to the last sync barrier atomically) the final state
        // is unchanged. On a REAL FS a crash MID-loop can leave only a PREFIX of the ISSUED unlink
        // sequence durable — same-directory metadata ops complete in issue order under ordered
        // journaling (the prefix-durability this storage layer already relies on), and the single
        // trailing dir-sync batches the rest. Removing highest-first makes that surviving prefix
        // `{highest, highest-1, ...}` drop the TOP of the chain, so the survivors are always a
        // CONTIGUOUS prefix `[0, kept..k]` (never [kept, <gap>, higher]) — always openable, in the
        // same spirit as `Log::reap`. A later reconcile then re-runs this truncation idempotently over
        // the valid, over-long prefix. (Lowest-first could leave a durable low-unlink with a surviving
        // higher segment -> a gap -> `scan_recover_chain` fails `SegmentChainBroken` -> an UNOPENABLE
        // log. NOTE: under truly ARBITRARY unlink reorder highest-first alone would not suffice — that
        // needs a per-unlink dir-sync as `Log::reap` does; here we rely on same-dir prefix-durability
        // plus the trailing sync_dir.)
        let mut segments_dropped = 0u64;
        let mut tail = self.segments.split_off(keep_idx + 1);
        while let Some(slot) = tail.pop() {
            self.fs.remove(&segment_file_name(slot.id))?;
            self.evict_segment_index(slot.id);
            segments_dropped += 1;
        }

        // Truncate the kept segment's file down to the frame boundary of `target`. The record at log
        // offset `target` (and every record after it within this segment) is dropped; the region
        // `[header, byte_pos_of(target))` survives. When `target` is the kept segment's own next
        // offset (it held only surviving records), nothing inside it is cut beyond removing a sealed
        // footer — which unseals it into the active writer, matching a fresh log's shape.
        let keep_name = segment_file_name(keep_slot.id);
        let mut reader = self.open_reader(keep_slot.id)?;
        if let Some(end) = keep_data_end {
            reader = reader.with_data_end(end);
        }
        let (positions, body_end) = reader.record_byte_positions()?;
        let within = usize::try_from(target_v - keep_slot.base_offset)
            .map_err(|_| StorageError::SegmentFull)?;
        // `positions[i]` is the frame start of the (base_offset + i)-th record; `body_end` is the end
        // of the record region (excluding any sealed footer). The cut is that frame start for an
        // in-segment record, or `body_end` when `target` is this segment's next offset (drop only the
        // footer, if any).
        let truncate_at = positions.get(within).copied().unwrap_or(body_end);
        let file = self.fs.open(&keep_name)?;
        if truncate_at < file.len()? {
            cut_off(&file, truncate_at)?;
            file.sync_all()?;
        }
        // Persist the unlinks + the truncation durably before we trust the new on-disk shape.
        self.fs.sync_dir()?;

        // Re-derive EVERY in-memory field from the surviving durable bytes, exactly as a reopen would
        // (recovery is a pure function of the durable bytes, I4), and commit the new state.
        self.rederive_state_after_truncation(keep_slot.id)?;
        Ok(segments_dropped)
    }

    /// Re-derives every in-memory field of the log from the surviving durable bytes after the
    /// truncation file surgery has run, exactly as [`Log::recover`] would on a reopen (recovery is a
    /// pure function of the durable bytes, I4), and commits the new state. `last_id` is the kept
    /// (now-truncated, unsealed) highest segment, which becomes the active writer. Returns the new
    /// `next_offset`. Factored out of [`Log::truncate_to`] to keep both functions small.
    fn rederive_state_after_truncation(&mut self, last_id: u64) -> Result<Offset, StorageError> {
        // The surviving ids are the kept slot and its predecessors (the divergent suffix's whole
        // segments were already unlinked from `self.segments`).
        let surviving_ids: Vec<u64> = self.segments.iter().map(|s| s.id).collect();
        // The kept segment has just been cut, at its first damaged record if there was one.
        let cut_at_damage = true;
        let RecoveredChain {
            slots,
            next_base_offset,
            next_base_seq,
            durable_bytes,
            total_record_count,
            flawed: _,
            highest: scan,
        } = Self::scan_recover_chain(&self.fs, &surviving_ids, cut_at_damage)?;

        let new_next_offset = Offset::new(next_base_offset);
        let highest_record_bytes = scan.valid_end.saturating_sub(SEGMENT_HEADER_LEN as u64);
        let sealed_record_bytes = durable_bytes.saturating_sub(highest_record_bytes);

        // Rebuild the active writer over the (now-truncated, unsealed) highest segment. After a
        // truncation the highest segment is NEVER sealed (we cut its footer off), so we always resume
        // it as the writer — there is no roll-forward case here.
        let file = self.fs.open(&segment_file_name(last_id))?;
        let record_count =
            u32::try_from(scan.record_count).map_err(|_| StorageError::SegmentFull)?;
        let writer = SegmentWriter::resume(
            file,
            scan.header,
            scan.valid_end,
            record_count,
            scan.last_seq,
            scan.max_timestamp_ms,
        );

        // Commit the re-derived state. Everything recovered is durable, so both the visible and the
        // durable head are the recovered head (#341). The truncation only ever LOWERS these.
        self.segments = slots;
        self.sealed_record_bytes = sealed_record_bytes;
        self.active = Some(self.configured(writer));
        self.active_id = last_id;
        self.next_offset = new_next_offset;
        self.next_seq = Seq::new(next_base_seq);
        self.flushed_offset = new_next_offset;
        self.synced_offset = new_next_offset;
        self.total_record_count = total_record_count;
        self.unsynced_record_bytes = 0;
        // At-rest encryption (#780 phase 2): the writer was RESUMED over the truncated bytes with no
        // crypto, so re-attach it (and enforce the encrypted/key matrix), exactly as `open`'s recovery
        // does — no reopen/resume path may leave the active writer without its crypto. Truncation is a
        // replication (follower-divergence) path, which encryption fail-closes at `append_verbatim`, so
        // this is defense-in-depth: a truncated encrypted active segment stays correctly keyed.
        self.finalize_at_rest()?;
        // The kept active segment's resident seek index is stale; the scan of the truncated bytes yields
        // the new one. The dropped segments' indexes were evicted.
        self.evict_segment_index(last_id);
        self.segment_indexes
            .get_mut()
            .insert(last_id, SegmentIndex::from_scan(&scan));
        // The kept active segment was RESUMED over its truncated bytes (not started from its base),
        // so its accumulating `.tindex` anchors are incomplete: reset them and mark incomplete so an
        // active-segment seek scans rather than trusting a partial anchor set (#772).
        self.active_time_anchors = Vec::new();
        self.active_time_anchor_base = 0;
        self.active_time_anchors_complete = false;
        // The truncation RETIRED the divergent suffix: republish the off-actor read plane so any
        // concurrent reader's snapshot drops the now-removed offsets and cannot seek into them.
        self.republish_read_plane();
        Ok(new_next_offset)
    }

    /// Runs ONE rate-limited, OFF-HOT-PATH key-compaction pass if compaction is enabled and a run of
    /// adjacent dirty SEALED segments meets the trigger (#337). It NEVER touches the active segment,
    /// so it does not race or block an append; the single writer (the append actor) calls this
    /// between commits, not inside the critical section. A pass reads N adjacent dirty sealed source
    /// segments, writes the survivors (keeping their ORIGINAL sparse offsets) into a fresh
    /// `version` = 2 compacted segment, fsyncs it, dir-fsyncs (the atomic commit point), then
    /// retires the originals, and finally replaces the covered ordinary slots in memory with the new
    /// compacted slot. A crash at any step is recovered deterministically by [`Log::open`].
    ///
    /// Returns the [`crate::compaction::CompactionOutcome`] (an empty outcome when compaction is off
    /// or no run met the trigger).
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if the writer is frozen (no compaction on a dead
    /// writer), or propagates an IO/segment error from the pass. The log is still consistent then: it has
    /// either the source segments or the compacted one. Files of the other are deleted before anything else
    /// is, or by the next [`Log::open`].
    pub fn maybe_compact(
        &mut self,
        config: &crate::compaction::CompactionConfig,
    ) -> Result<crate::compaction::CompactionOutcome, StorageError> {
        if !config.enabled {
            return Ok(crate::compaction::CompactionOutcome::default());
        }
        // At-rest encryption FAIL-CLOSED (#780 phase 2): compaction reads survivors and RE-FRAMES them,
        // which under encryption requires decrypt-then-re-encrypt under fresh nonces — deferred to phase
        // 3. Only reached when compaction is ENABLED on an encrypted log (the default-off path returned
        // above), so a plaintext or a non-compacting encrypted broker is unaffected.
        if self.at_rest.is_encrypted() {
            return Err(StorageError::EncryptedMaintenanceUnsupported);
        }
        // Finish any transient-fault-deferred roll first (#867) so compaction sees a fully installed
        // active segment.
        self.ensure_writable()?;
        // Never compact on a frozen writer (it has no active segment to protect against, but the
        // log is degraded; do no extra IO).
        self.active()?;
        self.finish_deletions()?;
        // Feed the trigger the resident sealed-segment metadata (#824) so discovery reads the record
        // counts already in RAM instead of re-scanning + CRC-validating every sealed segment on each
        // produce commit. The active slot is included but skipped by `next_run`'s
        // `id >= active_id` guard (its count is only meaningful once sealed anyway).
        // #643: an OFFLOADED (REMOTE) segment's bytes are not on local disk, so it can never be a
        // compaction source. Excluding it here keeps `next_run`'s candidate run to the local
        // segments (the offloaded set is always the oldest contiguous prefix, so the remaining local
        // segments still abut), and it upholds the "a segment is either offloaded or compacted, never
        // concurrently" invariant.
        //
        // A segment with damaged records stays as it is: a compacted one could not tell them from the
        // records that compaction has dropped.
        let sealed: Vec<crate::compaction::SealedSegmentMeta> = self
            .segments
            .iter()
            .filter(|slot| !self.is_segment_remote(slot.id) && !self.is_segment_damaged(slot.id))
            .map(|slot| crate::compaction::SealedSegmentMeta {
                id: slot.id,
                base_offset: slot.base_offset,
                record_count: slot.record_count,
                is_compacted: slot.compacted_covered.is_some(),
            })
            .collect();
        let source_ids = crate::compaction::next_run(config, self.active_id, &sealed);
        // Reading the segments again would give the same result, except that tombstones expire.
        let search = CompactionSearch {
            config: *config,
            ids: source_ids.clone(),
            period: self.clock.now_unix_millis() / config.tombstone_ttl_ms.max(60_000),
        };
        if source_ids.is_empty() || self.fruitless_search.as_ref() == Some(&search) {
            return Ok(crate::compaction::CompactionOutcome::default());
        }
        if !crate::compaction::is_worth_it(&self.fs, &self.clock, config, &source_ids)? {
            self.fruitless_search = Some(search);
            return Ok(crate::compaction::CompactionOutcome::default());
        }
        // The fresh compacted id is strictly greater than ANY id ever used (ADR 0002): a compacted
        // segment carries a HIGH id but a LOW covered range. The active roll uses the SAME allocator,
        // so the active segment never collides with a compacted id.
        let fresh_id = self.next_fresh_segment_id()?;
        // The new segment is not part of the log until it has replaced its sources.
        self.leftovers.ids.push(fresh_id);
        let written =
            crate::compaction::compact_run(&self.fs, &self.clock, config, &source_ids, fresh_id)
                .and_then(|outcome| Ok((outcome, self.read_compacted_slot(fresh_id)?)));
        let (outcome, compacted) = match written {
            Ok(written) => written,
            Err(e) => {
                // The log goes on with the sources, none of which has been touched.
                let _ = self.finish_deletions();
                return Err(e);
            }
        };
        self.install_compacted_slot(compacted, &source_ids);
        // From here on the sources are what is not part of the log.
        self.leftovers.ids = source_ids;
        self.finish_deletions()?;
        Ok(outcome)
    }

    /// Reads the compacted segment `id` back from the disk, and returns the slot that describes it.
    fn read_compacted_slot(&self, id: u64) -> Result<SegmentSlot, StorageError> {
        let reader = SegmentReader::open(self.fs.open(&segment_file_name(id))?)?;
        let scan = reader.scan_compacted()?.ok_or_else(|| unstable_read(id))?;
        Ok(SegmentSlot {
            id,
            base_offset: scan.header.base_offset.get(),
            record_count: scan.records.len() as u64,
            max_timestamp_ms: scan.max_timestamp_ms,
            record_bytes: scan.valid_end.saturating_sub(SEGMENT_HEADER_LEN as u64),
            compacted_covered: Some(CompactedCover {
                covered_base_offset: scan.meta.covered_base_offset,
                covered_end_offset: scan.meta.covered_end_offset,
                covered_base_seq: scan.meta.covered_base_seq,
                covered_end_seq: scan.meta.covered_end_seq,
            }),
        })
    }

    /// Replaces the in-memory slots of the segments `source_ids` with the one of the compacted segment that
    /// covers them, and adjusts the running byte and count totals so that they stay exact (#337).
    fn install_compacted_slot(&mut self, compacted: SegmentSlot, source_ids: &[u64]) {
        self.sealed_record_bytes = self
            .sealed_record_bytes
            .saturating_add(compacted.record_bytes);
        self.total_record_count = self
            .total_record_count
            .saturating_add(compacted.record_count);
        let (sources, mut kept): (Vec<SegmentSlot>, Vec<SegmentSlot>) = self
            .segments
            .iter()
            .partition(|slot| source_ids.contains(&slot.id));
        for source in sources {
            self.sealed_record_bytes = self.sealed_record_bytes.saturating_sub(source.record_bytes);
            self.total_record_count = self.total_record_count.saturating_sub(source.record_count);
            // EVICT the resident seek index (#483) of each superseded source: its slot is gone, so its dense
            // index must go too. There is nothing to add: the compacted segment is SPARSE and is never
            // indexed here, because the read path routes it through the v2 scan.
            self.evict_segment_index(source.id);
        }
        // The slots stay sorted by covered base offset for the binary search.
        kept.push(compacted);
        kept.sort_by_key(SegmentSlot::covered_base_offset);
        self.segments = kept;
        // REPUBLISH the off-actor read plane (#539), so that its snapshot drops the source files before they
        // are deleted. The compacted slot is recorded as a fallback marker in the snapshot (the off-actor
        // plane does not serve the sparse v2 scan), so a read of its covered range routes through the
        // actor.
        self.republish_read_plane();
    }

    /// The OLDEST retained log offset: the oldest segment's `base_offset`, the first offset still
    /// present in the durable log. `0` for a fresh log or one that has never been reaped. After a
    /// reap (consumer-safe [`Log::reap`] or forced [`Log::reap_oldest_forced`]) this rises to the
    /// surviving oldest segment's base, so a consumer below it has had its records reclaimed. A
    /// read at an offset below this is [`StorageError::OffsetOutOfRange`].
    #[must_use]
    pub fn earliest_offset(&self) -> Offset {
        // The COVERED base of the first segment: for a compacted oldest segment this is the lowest
        // covered (source) offset, the true low end of the durable range, even though its lowest
        // surviving record sits above it.
        Offset::new(
            self.segments
                .first()
                .map_or(0, SegmentSlot::covered_base_offset),
        )
    }

    /// Where the log would begin after a [`Log::reap`], or `None` if that would delete nothing.
    #[must_use]
    pub fn retention_end(&self, bounds: RetentionBounds, protect_below_offset: u64) -> Option<u64> {
        match self.expired_segments(bounds, protect_below_offset) {
            0 => None,
            n => Some(self.segments[n].covered_base_offset()),
        }
    }

    /// How many of the oldest segments `bounds` no longer keep and no consumer needs. The active segment is never one of
    /// them, because it has to be finished before it can be deleted.
    fn expired_segments(&self, bounds: RetentionBounds, protect_below_offset: u64) -> usize {
        self.expired_with_active(bounds, protect_below_offset)
            .min(self.segments.len().saturating_sub(1))
    }

    /// As [`Log::expired_segments`], but the active segment counts, too.
    fn expired_with_active(&self, bounds: RetentionBounds, protect_below_offset: u64) -> usize {
        let mut bytes = self.durable_record_bytes();
        let mut records = self.durable_record_count();
        let limit = self.config.max_total_bytes;
        let now_ms = self.clock.now_unix_millis();
        // The slot of the active segment does not know yet how old its messages are and where it ends. How many there
        // are does not matter, because no segment comes after it.
        let active = SegmentSlot {
            id: self.active_id,
            base_offset: self.next_offset.get(),
            record_count: 0,
            max_timestamp_ms: self
                .active
                .as_ref()
                .map_or(0, SegmentWriter::max_timestamp_ms),
            record_bytes: 0,
            compacted_covered: None,
        };
        let finished = self.segments.windows(2).map(|pair| (&pair[0], &pair[1]));
        let expired = finished.chain([(&active, &active)]).take_while(|pair| {
            let (oldest, next) = *pair;
            // At its size limit the log needs room, so as much as the bound allows is too much there.
            let is_full = limit != 0 && bytes >= limit;
            let over_bytes = bounds.max_bytes != 0
                && (bytes > bounds.max_bytes || (bytes == bounds.max_bytes && is_full));
            let over_count = bounds.max_messages != 0 && records > bounds.max_messages;
            // Aged out iff the segment's NEWEST record is older than the bound. The sum on the left avoids
            // the underflow of `now - max_age_ms` when `now < max_age_ms` (then nothing is old enough).
            let aged_out = bounds.max_age_ms != 0
                && oldest.max_timestamp_ms.saturating_add(bounds.max_age_ms) < now_ms;
            bytes = bytes.saturating_sub(oldest.record_bytes);
            records = records.saturating_sub(oldest.record_count);
            // The oldest segment ends where the next one begins, compacted-away holes included, so a
            // consumer at or past that offset needs none of its records.
            (over_bytes || over_count || aged_out)
                && next.covered_base_offset() <= protect_below_offset
        });
        expired.count()
    }

    /// Whether damaged records have been found in the segment `id` so far.
    fn is_segment_damaged(&self, id: u64) -> bool {
        self.segment_indexes
            .borrow()
            .get(&id)
            .is_some_and(|idx| !idx.damaged.is_empty())
    }

    /// Reads all records of the ordinary segment `id`, except for the damaged ones that recovery has found.
    pub(crate) fn intact_records(&self, id: u64) -> Result<Vec<OwnedRecord>, StorageError> {
        let reader = self.open_reader(id)?;
        let indexes = self.segment_indexes.borrow();
        let damaged = indexes.get(&id).map_or(&[][..], |idx| &idx.damaged);
        if damaged.is_empty() {
            Ok(reader.scan()?.records)
        } else {
            reader.intact_records(damaged, reader.records_end())
        }
    }

    /// Runs `f` on the RESIDENT seek index (#483) of the DENSE (v1) segment `slot`. The active segment always
    /// has one, which grows with every append. That of a sealed segment is built on its first use, by reading
    /// the segment once, and shows which of its records are damaged.
    fn with_segment_index<T>(
        &self,
        slot: &SegmentSlot,
        f: impl FnOnce(&mut SegmentIndex) -> T,
    ) -> Result<T, StorageError> {
        // A compacted (v2, sparse) segment is never indexed here; the caller routes it to the v2
        // scan. This guard keeps the resident index strictly to the dense case.
        debug_assert!(slot.compacted_covered.is_none());
        if let Some(idx) = self.segment_indexes.borrow_mut().get_mut(&slot.id) {
            return Ok(f(idx));
        }
        let reader = self.sealed_reader_for(slot.id)?;
        let end = (
            slot.base_offset.saturating_add(slot.record_count),
            reader.records_end(),
        );
        let survey = reader.survey(reader.first_position(), end)?;
        self.log_damage(&survey.damaged);
        let mut idx = SegmentIndex::new(slot.base_offset, slot.record_count, end.1, survey.anchors);
        idx.damaged = survey.damaged;
        let result = f(&mut idx);
        self.segment_indexes.borrow_mut().insert(slot.id, idx);
        Ok(result)
    }

    /// Where a read of the records from `offset` on starts in the file and how far it goes (#483, #537): at the
    /// nearest anchor at or before `offset`, and not much further than its limits allow ([`window_end`]),
    /// wherever in the segment it starts. It stays below the flushed end in any case: an appended record is in
    /// the index at once, but maybe not in the file yet.
    ///
    /// # Errors
    /// Returns [`StorageError::Damaged`] if the record at `offset` is known to be damaged, or an IO error
    /// from building the index.
    fn seek_in_segment(
        &self,
        slot: &SegmentSlot,
        offset: u64,
        limits: Limits,
    ) -> Result<Seek, StorageError> {
        let flushed = self.flushed_offset.get();
        self.with_segment_index(slot, |idx| {
            let damage = idx.damage_from(offset);
            if let Some(range) = damage.filter(|range| range.from <= offset) {
                return Err(StorageError::Damaged(range));
            }
            // A read ends before a damaged record, however many bytes that has.
            let readable_end = damage.map_or(idx.flushed_end, |range| range.start_byte);
            let from = idx.seek_anchor(offset);
            let gap = usize::try_from(offset - from.0).unwrap_or(usize::MAX);
            let end = idx.covered_end().min(flushed);
            let left = usize::try_from(end.saturating_sub(from.0)).unwrap_or(usize::MAX);
            Ok(Seek {
                from,
                read_end: window_end(&idx.anchors, from, offset, limits, readable_end),
                gap,
                want: limits.0.saturating_add(gap).min(left),
                end,
            })
        })?
    }

    /// Reads the records of the dense segment `slot` from `offset` on, as many as the limits allow. `read` does the
    /// reading and returns `None` if it cannot get at the record at `offset`. That record, or one the read had to
    /// step over, is damaged then: this finds out which, and tries again if it was one before `offset`.
    ///
    /// # Errors
    /// Returns [`StorageError::Damaged`] if the record at `offset` is damaged, or an IO error.
    fn read_dense<T>(
        &self,
        slot: &SegmentSlot,
        offset: u64,
        limits: Limits,
        read: impl Fn(&Arc<SegmentReader<F::File>>, &Seek) -> Result<Option<T>, StorageError>,
    ) -> Result<T, StorageError> {
        // #808: reuse an opened reader for a SEALED segment (the consume hot path: Tier-W polls
        // `read_from(off, 1)` per delivered message), re-opening only the growing active segment.
        let reader = self.sealed_reader_for(slot.id)?;
        let seek = self.seek_in_segment(slot, offset, limits)?;
        if let Some(found) = read(&reader, &seek)? {
            return Ok(found);
        }
        self.survey_damage(slot, offset, &reader)?;
        let seek = self.seek_in_segment(slot, offset, limits)?;
        read(&reader, &seek)?.ok_or_else(|| unstable_read(slot.id))
    }

    /// Finds out which records around `offset` are damaged and enters them into the seek index. It looks at
    /// the records from the anchor before `offset` to the one behind it, and goes on from there for as long as
    /// the damage does.
    fn survey_damage(
        &self,
        slot: &SegmentSlot,
        offset: u64,
        reader: &SegmentReader<F::File>,
    ) -> Result<(), StorageError> {
        let flushed = self.flushed_offset.get();
        self.with_segment_index(slot, |idx| {
            let end = (idx.covered_end().min(flushed), idx.flushed_end);
            let start = idx.seek_anchor(offset);
            let mut from = start;
            let mut anchors = Vec::new();
            let mut damaged = Vec::new();
            loop {
                let next = idx.anchors.partition_point(|anchor| anchor.0 <= from.0);
                let to = idx.anchors.get(next).map_or(end, |&anchor| anchor.min(end));
                let survey = reader.survey(from, to)?;
                anchors.extend(survey.anchors);
                for range in survey.damaged {
                    range.add_to(&mut damaged);
                }
                from = to;
                if to == end || damaged.last().map_or(true, |range| range.to != to.0) {
                    break;
                }
            }
            let mut new = damaged.clone();
            new.retain(|range| !idx.damaged.contains(range));
            self.log_damage(&new);
            let surveyed = start.0..from.0;
            idx.anchors.retain(|anchor| !surveyed.contains(&anchor.0));
            idx.anchors.extend(anchors);
            idx.anchors.sort_unstable();
            idx.damaged.retain(|range| !surveyed.contains(&range.from));
            idx.damaged.extend(damaged);
            idx.damaged.sort_unstable_by_key(|range| range.from);
            Ok(())
        })?
    }

    /// Reports damaged records the moment they are found. Their messages are lost.
    fn log_damage(&self, damaged: &[DamagedRange]) {
        let (Some(first), Some(last)) = (damaged.first(), damaged.last()) else {
            return;
        };
        tracing::error!(
            log = self.fs.location(),
            segment = first.segment_id,
            reason = first.reason.metric_label(),
            first_offset = first.from,
            last_offset = last.to.saturating_sub(1),
            records = damaged.iter().map(DamagedRange::records).sum::<u64>(),
            bytes = damaged.iter().map(DamagedRange::bytes).sum::<u64>(),
            "found damaged records"
        );
    }

    /// Runs `f` on the RESIDENT sparse seek index (#481) of the COMPACTED (v2) segment `slot`. It is built on
    /// its first use, from a one-time validating walk of the survivor region
    /// ([`SegmentReader::compacted_byte_positions`]).
    ///
    /// The walk applies the SAME structural validation `scan_compacted` does. Recovery did that when the log
    /// was opened, so a segment that fails it now was damaged since, and counts as damaged as a whole.
    fn with_compacted_index<T>(
        &self,
        id: u64,
        cover: &CompactedCover,
        reader: &SegmentReader<F::File>,
        f: impl FnOnce(&mut CompactedIndex) -> T,
    ) -> Result<T, StorageError> {
        if let Some(idx) = self.compacted_indexes.borrow_mut().get_mut(&id) {
            return Ok(f(idx));
        }
        let mut idx = if let Some((entries, valid_end)) = reader.compacted_byte_positions()? {
            CompactedIndex {
                entries,
                valid_end,
                damaged: Vec::new(),
            }
        } else {
            let start_byte = SEGMENT_HEADER_LEN as u64;
            let valid_end = reader
                .records_end()
                .saturating_sub(COMPACTION_META_LEN as u64)
                .max(start_byte);
            let damaged = vec![DamagedRange {
                segment_id: id,
                from: cover.covered_base_offset,
                to: cover.covered_end_offset,
                start_byte,
                end_byte: valid_end,
                reason: ReasonCode::CorruptRecordBody,
            }];
            self.log_damage(&damaged);
            CompactedIndex {
                entries: Vec::new(),
                valid_end,
                damaged,
            }
        };
        let result = f(&mut idx);
        self.compacted_indexes.borrow_mut().insert(id, idx);
        Ok(result)
    }

    /// Reads up to `max` survivors of a COMPACTED segment from `offset` on, the first one whatever its size
    /// and the following ones as long as they fit into `max_bytes`. An `offset` in a compaction HOLE resolves
    /// to the next present survivor, so the read advances over the gap. Returns the survivors, and whether the
    /// segment has no more of the wanted ones.
    ///
    /// # Errors
    /// Returns [`StorageError::Damaged`] if the first of them is damaged, or an IO error.
    fn read_compacted(
        &self,
        id: u64,
        cover: &CompactedCover,
        offset: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<(Vec<OwnedRecord>, bool), StorageError> {
        let reader = self.sealed_reader_for(id)?;
        self.with_compacted_index(id, cover, &reader, |idx| {
            let first = idx.entries.partition_point(|entry| entry.0 < offset);
            let survivors = &idx.entries[first..];
            let damage = idx.damaged.iter().filter(|range| range.to > offset);
            if let Some(range) = damage.min_by_key(|range| range.from) {
                if survivors.first().map_or(true, |next| range.from <= next.0) {
                    return Err(StorageError::Damaged(*range));
                }
            }
            let Some(&(survivor, start)) = survivors.first() else {
                return Ok((Vec::new(), true));
            };
            let end_of = |n: usize| survivors.get(n).map_or(idx.valid_end, |next| next.1);
            let limit = max_bytes.map_or(u64::MAX, |max| start.saturating_add(max as u64));
            let wanted = survivors.len().min(max);
            let fits = |n: &usize| end_of(*n) <= limit;
            let count = (1..=wanted).take_while(fits).count().max(1);
            let records = reader.scan_compacted_range(
                start,
                reader.header().base_offset.get(),
                reader.header().base_seq.get(),
                end_of(count),
                max,
                max_bytes,
            )?;
            if records.is_empty() {
                let end = (survivor + 1, end_of(1));
                let damaged = reader.walk_records((survivor, start), end, |_, _, _| {})?;
                self.log_damage(&damaged);
                idx.damaged.extend(&damaged);
                return Err(damaged
                    .first()
                    .map_or_else(|| unstable_read(id), |range| StorageError::Damaged(*range)));
            }
            let complete = records.len() == wanted;
            Ok((records, complete))
        })?
    }

    /// EVICTS the resident seek index for segment `id`, called on EVERY segment retirement (reap,
    /// force-reap, compaction install) so a recycled or compacted-away segment id can never be
    /// seeked with a stale index. Drops the entry from BOTH the dense (#483) and the compacted
    /// sparse (#481) index maps — a given id is in at most one, and a retiring segment may be of
    /// either kind — so the evict-on-retirement guarantee covers compacted segments too. A no-op if
    /// no index was cached for `id`. Resident-only: the dropped index is rebuilt on demand if a
    /// (different) higher-id segment is later read — ids are never reused (ADR 0002), so this only
    /// ever drops a now-gone segment's data.
    fn evict_segment_index(&mut self, id: u64) {
        self.segment_indexes.borrow_mut().remove(&id);
        self.compacted_indexes.borrow_mut().remove(&id);
        // Drop the resident `.tindex` anchors for the retired segment in lockstep (#772): a rebuilt
        // higher-id segment reloads from its own sidecar/frames, and ids never recycle (ADR 0002),
        // so this only ever drops a now-gone segment's derived anchors. The retired segment's ON-DISK
        // `.tindex` (if a prior seek wrote one) is deliberately NOT unlinked here: touching the
        // filesystem on the reap/retire hot path would perturb the byte-identity and fault-injection
        // (op-counting) gates, and a leftover sidecar is HARMLESS — segment enumeration matches only
        // `.log`, ids never recycle, and a stale sidecar is rejected by the id/base/count cross-check
        // on load. Orphaned sidecars are a tiny, offline-cleanable disk cost, never a correctness risk.
        self.time_indexes.borrow_mut().remove(&id);
        // Drop the cached open reader (and its fd) for the retired segment in lockstep (#808), so a
        // reaped/compacted-away segment's fd is released, not leaked.
        self.sealed_readers.evict(id);
    }

    /// Rebuilds a sealed segment's sparse `.tindex` anchors from a validating scan of its durable
    /// frames (#772), the deterministic source of truth for the sidecar. Used by
    /// [`Log::load_or_rebuild_tindex`] on a missing/torn/stale sidecar.
    fn rebuild_tindex_anchors(&self, slot: &SegmentSlot) -> Result<Vec<(u64, u64)>, StorageError> {
        let reader = self.sealed_reader_for(slot.id)?;
        let end = (
            slot.base_offset.saturating_add(slot.record_count),
            reader.records_end(),
        );
        reader.time_anchors(end, self.config.tindex_stride_records)
    }

    /// The durable write of a `.tindex` sidecar: remove any stale file, create it fresh, write,
    /// fsync the file, then fsync the directory so the new entry is crash-visible — the same
    /// write-then-dir-sync discipline the segment/checkpoint writers use. Returns any IO error to
    /// the (best-effort) caller.
    fn write_tindex_file(&self, id: u64, bytes: &[u8]) -> Result<(), StorageError> {
        let name = segment_tindex_name(id);
        // A leftover sidecar for this id cannot describe a DIFFERENT segment (ids never recycle,
        // ADR 0002); remove it so `create_new` never fails on a stale file from a prior attempt.
        let _ = self.fs.remove(&name);
        let file = self.fs.create_new(&name)?;
        file.write_all_at(bytes, 0)?;
        file.sync_all()?;
        self.fs.sync_dir()?;
        Ok(())
    }

    /// Loads (or rebuilds) the resident SPARSE `.tindex` anchors for a SEALED ORDINARY (v1) segment
    /// `slot`, for a seek-by-time (#772). Returns `None` for a COMPACTED (v2, sparse) segment (the
    /// caller scans its covered range directly) and for the ACTIVE segment (its live anchors are
    /// consulted separately). For a sealed ordinary segment it serves the resident cache, else tries
    /// the on-disk `.tindex` (validating magic/version/CRC and that the segment id, base offset, and
    /// record count match the slot), else REBUILDS from a validating segment scan — a missing, torn,
    /// or stale sidecar is silently rebuilt, never an error and never trusted blindly. The result is
    /// cached (an `Arc`, cloned out so the seek scans without holding the borrow).
    ///
    /// # Errors
    /// Propagates only a genuine segment-read IO error from the rebuild scan (the segment itself is
    /// unreadable); a bad/absent SIDECAR is handled by rebuilding, never surfaced.
    fn segment_time_anchors(
        &self,
        slot: &SegmentSlot,
    ) -> Result<Option<ResidentTimeIndex>, StorageError> {
        if slot.compacted_covered.is_some() || slot.id == self.active_id {
            return Ok(None);
        }
        if let Some(anchors) = self.time_indexes.borrow().get(&slot.id) {
            return Ok(Some(std::sync::Arc::clone(anchors)));
        }
        let anchors = self.load_or_rebuild_tindex(slot)?;
        let arc = std::sync::Arc::new(anchors);
        self.time_indexes
            .borrow_mut()
            .insert(slot.id, std::sync::Arc::clone(&arc));
        Ok(Some(arc))
    }

    /// Reads and validates the on-disk `.tindex` for `slot`, or rebuilds the anchors from a segment
    /// scan when it is absent, unreadable, torn, corrupt, or stale (#772). Never trusts an
    /// unvalidated sidecar and never fails on a bad one.
    fn load_or_rebuild_tindex(&self, slot: &SegmentSlot) -> Result<Vec<(u64, u64)>, StorageError> {
        if let Some(anchors) = self.try_load_tindex(slot) {
            return Ok(anchors);
        }
        // Missing/torn/corrupt/stale sidecar: rebuild from the durable frames (the source of truth),
        // then PERSIST the fresh `.tindex` LAZILY (best-effort) so the next seek and a restart load it
        // instead of rescanning. Writing HERE (on the first time-seek) rather than on seal keeps the
        // produce/roll hot path free of sidecar IO — an offset-only workload writes no sidecars and
        // stays byte-identical — and the write is off the durability contract: a failure just leaves
        // no sidecar and the next seek rebuilds again. The bytes are deterministic (the same scan on
        // any node yields the same anchors), so a persisted sidecar is byte-identical across nodes.
        let anchors = self.rebuild_tindex_anchors(slot)?;
        let bytes = crate::tindex::encode(
            slot.id,
            slot.base_offset,
            slot.record_count,
            self.config.tindex_stride_records,
            &anchors,
        );
        let _ = self.write_tindex_file(slot.id, &bytes);
        Ok(anchors)
    }

    /// Attempts to read and fully validate `slot`'s on-disk `.tindex`, returning its anchors only
    /// when the file is present, decodes cleanly (magic/version/CRC/structure), and its identifying
    /// fields (segment id, base offset, record count) match the slot. Any other outcome — no file,
    /// an IO error, a decode/CRC failure, or a staleness mismatch — is `None`, so the caller rebuilds
    /// from the frames. The sidecar is thus a pure accelerator: it is used only when provably
    /// consistent with the segment it sits beside.
    fn try_load_tindex(&self, slot: &SegmentSlot) -> Option<Vec<(u64, u64)>> {
        let file = self.fs.open(&segment_tindex_name(slot.id)).ok()?;
        let len = usize::try_from(file.len().ok()?).ok()?;
        // Guard against an absurd sidecar length before allocating.
        if len == 0 || len > 256 * 1024 * 1024 {
            return None;
        }
        let mut buf = vec![0u8; len];
        file.read_exact_at(&mut buf, 0).ok()?;
        let parsed = crate::tindex::decode(&buf)?;
        if parsed.segment_id != slot.id
            || parsed.base_offset != slot.base_offset
            || parsed.record_count != slot.record_count
        {
            return None;
        }
        Some(parsed.anchors)
    }

    /// Resolves a wall-clock timestamp to the FIRST log offset whose record satisfies the time
    /// predicate, for the streaming seek-by-time path (#772). With `at_or_after == true` it finds
    /// the first offset whose producer timestamp is `>= time_ms` (a START seek, `DeliverByStartTime`
    /// parity); with `at_or_after == false`, the first offset whose timestamp is `> time_ms` (an
    /// EXCLUSIVE end bound, `[start, end)` replay).
    ///
    /// The result is OFFSET-AUTHORITATIVE and EXACT versus a full forward scan even for NON-MONOTONIC
    /// producer timestamps (delayed messages, #555): the coarse per-segment `max_timestamp_ms` skips
    /// whole segments that cannot contain a match, then the segment's sparse `.tindex` prefix-max
    /// anchors bound the search to a single stride bucket, whose bounded forward read returns the
    /// exact first match. Because the anchors carry the EXCLUSIVE PREFIX MAX (not a raw timestamp),
    /// the anchor is a true lower bound — no matching record before it is ever skipped. The only
    /// honest caveat is RETENTION: a match in a reaped segment is gone, so the seek resolves to the
    /// earliest RETAINED matching offset (never below `earliest_offset`). When no retained record
    /// satisfies the predicate the seek resolves to the FLUSHED frontier (the tail), so a consumer
    /// starts where durable data ends and receives future matching records as they arrive.
    ///
    /// # Errors
    /// Propagates an IO/segment error from reading a segment (the same errors `read_range` raises).
    pub fn resolve_time_offset(
        &self,
        time_ms: u64,
        at_or_after: bool,
    ) -> Result<Offset, StorageError> {
        let flushed = self.flushed_offset.get();
        // A record's timestamp "meets" the predicate: `>= T` for a start seek, `> T` for an
        // exclusive end bound. Monotone in the threshold, so the prefix-max anchor search is valid.
        let meets = |ts: u64| {
            if at_or_after {
                ts >= time_ms
            } else {
                ts > time_ms
            }
        };
        if flushed == 0 {
            // An empty (or fully-unflushed) log: the tail is the earliest readable offset.
            return Ok(Offset::new(flushed));
        }
        // Iterate segments in OFFSET order. Because segments are contiguous offset ranges, the first
        // segment (by offset) that CAN contain a match holds the GLOBAL first match: every earlier
        // segment was skipped because its max timestamp cannot meet the predicate.
        for i in 0..self.segments.len() {
            let slot = self.segments[i];
            let base = slot.covered_base_offset();
            if base >= flushed {
                break; // this segment and every later one begins beyond the durable head
            }
            // The segment's max producer timestamp: the live writer max for the ACTIVE segment
            // (its slot's stored max is stale/0 until sealed), else the slot's frozen max. If there is no
            // writer, because a roll is deferred or the log is frozen, the last segment is always searched.
            let seg_max = if slot.id == self.active_id {
                self.active
                    .as_ref()
                    .map_or(u64::MAX, SegmentWriter::max_timestamp_ms)
            } else {
                slot.max_timestamp_ms
            };
            if !meets(seg_max) {
                continue; // no record in this segment can satisfy the predicate — skip it whole
            }
            if let Some(found) = self.resolve_time_in_segment(&slot, flushed, meets)? {
                return Ok(found);
            }
            // The segment's max met the predicate but no READABLE (below-flushed) record did — the
            // only matches sit in an unflushed tail. Fall through to later segments / the tail.
        }
        // No retained, readable record satisfies the predicate: resolve to the flushed frontier.
        Ok(Offset::new(flushed))
    }

    /// Finds the first offset in ONE segment `slot` whose record satisfies `meets`, using the sparse
    /// `.tindex` anchors to bound the forward scan to a single stride bucket, or scanning the
    /// segment's readable range when there is no `.tindex` (a compacted or active segment). Returns
    /// `None` when no readable (below `flushed`) record in the segment matches. The forward read
    /// goes through `read_range`, so every returned record is fully CRC-validated and compacted
    /// holes are skipped exactly as a normal consume would.
    fn resolve_time_in_segment<M: Fn(u64) -> bool>(
        &self,
        slot: &SegmentSlot,
        flushed: u64,
        meets: M,
    ) -> Result<Option<Offset>, StorageError> {
        let base = slot.covered_base_offset();
        // The exclusive readable end of this segment: its dense end for an ordinary sealed segment,
        // its covered end for a compacted one, and the flushed frontier for the active segment (whose
        // stored count is 0). Always clamped to `flushed` so the scan never targets an unflushed frame.
        let seg_end = if slot.id == self.active_id {
            flushed
        } else if let Some(cover) = slot.compacted_covered {
            cover.covered_end_offset.min(flushed)
        } else {
            base.saturating_add(slot.record_count).min(flushed)
        };
        if seg_end <= base {
            return Ok(None);
        }
        // Determine the bounded window `[scan_from, scan_bound)` the first match must lie in.
        let (scan_from, scan_bound) =
            if slot.id == self.active_id && self.active_time_anchors_complete {
                crate::tindex::scan_window(&self.active_time_anchors, base, seg_end, &meets)
            } else if let Some(anchors) = self.segment_time_anchors(slot)? {
                crate::tindex::scan_window(&anchors, base, seg_end, &meets)
            } else {
                // No anchors (a compacted segment, or a resumed active one): scan the whole readable range.
                (base, seg_end)
            };
        // Read the bounded window (CRC-validated, compaction-hole-aware) and return the first match. That goes
        // bit by bit, because the records in it can have any size. A read also ends at a damaged record. If the
        // match that must lie in the window was that one, the next match can be anywhere behind it.
        let mut from = scan_from;
        let mut scan_bound = scan_bound.min(seg_end);
        while from < scan_bound {
            let want = usize::try_from(scan_bound - from).unwrap_or(usize::MAX);
            let window = Some(SEARCH_WINDOW_BYTES);
            let records = match self.read_range(Offset::new(from), want, window) {
                Err(StorageError::Damaged(range)) => {
                    from = range.to;
                    scan_bound = seg_end;
                    continue;
                }
                records => records?,
            };
            for record in &records {
                if record.offset.get() >= scan_bound {
                    return Ok(None);
                }
                if meets(record.timestamp_ms) {
                    return Ok(Some(record.offset));
                }
            }
            match records.last() {
                Some(last) => from = last.offset.get() + 1,
                None => break,
            }
        }
        Ok(None)
    }

    /// The index in `segments` of the segment whose range holds `offset` (the slot with
    /// the largest `base_offset` not exceeding `offset`). Callers guarantee `offset` is
    /// at least the oldest base offset.
    fn segment_index_for(&self, offset: u64) -> usize {
        // Search by the segment's COVERED base offset, not the survivor base: for a compacted
        // segment the covered base can be BELOW the lowest survivor, and a target offset in that
        // (compacted-away) sub-range still belongs to the compacted segment, where the read advances
        // forward to the next present survivor. For an ordinary segment the covered base IS the
        // base, so this reduces to the original search.
        match self
            .segments
            .binary_search_by(|slot| slot.covered_base_offset().cmp(&offset))
        {
            Ok(index) => index,
            Err(0) => 0,
            Err(index) => index - 1,
        }
    }

    /// The first offset of the segment that has `offset`.
    pub(crate) fn segment_start(&self, offset: Offset) -> Offset {
        let slot = &self.segments[self.segment_index_for(offset.get())];
        Offset::new(slot.covered_base_offset())
    }

    /// Where the active segment begins, or where the next one will if there is none now.
    pub(crate) fn active_start(&self) -> Offset {
        let active = self.segments.last().filter(|_| self.active.is_some());
        active.map_or(self.next_offset, |slot| {
            Offset::new(slot.covered_base_offset())
        })
    }

    /// Where the log would begin without its oldest segment.
    pub(crate) fn second_start(&self) -> Offset {
        let second = self.segments.get(1);
        second.map_or(self.next_offset, |slot| {
            Offset::new(slot.covered_base_offset())
        })
    }

    /// Whether all messages from `offset` on are still there: none of them was deleted, and no compaction has left one out.
    pub(crate) fn is_whole_from(&self, offset: Offset) -> bool {
        let is_compacted = |slot: &SegmentSlot| {
            let cover = slot.compacted_covered;
            cover.is_some_and(|cover| cover.covered_end_offset > offset.get())
        };
        self.earliest_offset() <= offset && !self.segments.iter().any(is_compacted)
    }

    /// How many bytes of records there are in the finished segments that go beyond `offset`.
    pub(crate) fn finished_bytes_beyond(&self, offset: Offset) -> u64 {
        let finished = self.segments.windows(2).rev();
        finished
            .take_while(|pair| pair[1].covered_base_offset() > offset.get())
            .map(|pair| pair[0].record_bytes)
            .sum()
    }

    // ---- The off-actor lock-free READ plane publish hooks (#539) ----

    /// Builds the immutable SEALED-prefix descriptor the read plane snapshot is published from
    /// (#539): one [`SealedSegment`] per sealed predecessor (every slot EXCEPT the active one, which
    /// is the last) carrying its covered range, its sparse seek anchors, and its durable `valid_end`,
    /// plus the `(oldest, sealed_end)` covered bounds. The active (un-sealed) segment is deliberately
    /// EXCLUDED: it is still being appended to (its index is mutated on every append), so it is never
    /// in the snapshot and a reader can never observe its in-flight bytes off-actor.
    ///
    /// Anchors are taken from the resident seek index (a sealed segment's `flushed_end` equals its
    /// `valid_end`, so they are complete), which is built first if need be. A COMPACTED
    /// (v2, sparse) sealed segment is recorded as a fallback marker (no anchors): the off-actor plane
    /// hands its reads back to the through-actor v2 scan.
    fn build_sealed_descriptor(&self) -> Result<(Vec<SealedSegment>, u64, u64), StorageError> {
        let oldest = self
            .segments
            .first()
            .map_or(0, SegmentSlot::covered_base_offset);
        // The active segment is the LAST slot; the sealed prefix is everything before it. The active
        // base is the first offset NOT in the sealed prefix (the sealed end). With no sealed
        // predecessor (only the active segment, or none) the sealed prefix is empty and ends at the
        // oldest offset.
        //
        // When there is NO active segment — a frozen writer, or a roll a transient fault deferred
        // (#867), where the last slot is the just-sealed predecessor, not an active tail — EVERY slot
        // is sealed and the sealed prefix runs to the durable head. Treating the predecessor as active
        // here would drop the hottest just-sealed segment from the off-actor plane (it would fall back
        // through the actor) until the next republish.
        let active_present = self.active.is_some();
        let sealed_count = if active_present {
            self.segments.len().saturating_sub(1)
        } else {
            self.segments.len()
        };
        let sealed_slots = &self.segments[..sealed_count];
        let sealed_end = if active_present {
            self.segments
                .last()
                .map_or(oldest, SegmentSlot::covered_base_offset)
        } else {
            // No active tail: the durable head is the end of the (fully sealed) prefix.
            self.next_offset.get()
        };
        let mut sealed = Vec::with_capacity(sealed_count);
        for slot in sealed_slots {
            if self.is_segment_remote(slot.id) {
                // #643: an OFFLOADED (REMOTE) sealed segment. Its local bytes may be absent, so DON'T
                // open it to build anchors — publish it as a fetch-through-actor marker (like a
                // compacted slot) so the snapshot's offset-to-segment search stays exact across the
                // offloaded range and a read of it falls back to the actor (which restores-on-access).
                sealed.push(SealedSegment {
                    id: slot.id,
                    base_offset: slot.base_offset,
                    record_count: slot.record_count,
                    compacted: false,
                    remote: true,
                    anchors: Vec::new(),
                    valid_end: 0,
                });
                continue;
            }
            if slot.compacted_covered.is_some() {
                // A compacted sealed segment: the off-actor plane does not serve it (the through-
                // actor v2 scan does). Record it as a fallback marker so the snapshot's offset-to-
                // segment search stays exact across its covered range.
                sealed.push(SealedSegment {
                    id: slot.id,
                    base_offset: slot.covered_base_offset(),
                    record_count: slot.compacted_covered.map_or(slot.record_count, |c| {
                        c.covered_end_offset.saturating_sub(c.covered_base_offset)
                    }),
                    compacted: true,
                    remote: false,
                    anchors: Vec::new(),
                    valid_end: 0,
                });
                continue;
            }
            let (anchors, valid_end) =
                self.with_segment_index(slot, |idx| (idx.anchors.clone(), idx.valid_end))?;
            sealed.push(SealedSegment {
                id: slot.id,
                base_offset: slot.base_offset,
                record_count: slot.record_count,
                compacted: false,
                remote: false,
                anchors,
                valid_end,
            });
        }
        Ok((sealed, oldest, sealed_end))
    }

    /// PUBLISHES the new flushed frontier to the read plane after every commit/flush (#539), IF the
    /// plane has been built (a consumer asked for it). The sealed set is UNCHANGED by a plain
    /// `sync`/`flush_no_sync` (no roll), so only the atomic frontier is republished — the cheap, hot
    /// path. A RELEASE store: it is the LAST thing the writer publishes and the FIRST thing a reader
    /// observes, so a reader that sees this frontier also sees every prior `publish_sealed` (the
    /// module-level ordering argument). A no-op when no plane is built.
    fn publish_flushed_frontier(&self) {
        if let Some(plane) = self.read_plane.borrow().as_ref() {
            plane.publish_flushed(self.flushed_offset.get());
        }
    }

    /// REPUBLISHES the whole read plane after the SEALED SET changed (a roll sealed a segment, or a
    /// reap retired one) (#539), IF the plane is built. Rebuilds the immutable sealed snapshot from
    /// the current `self.segments` and stores it FIRST (a Release `ArcSwap::store`), THEN stores the
    /// frontier (a Release store). This publish ORDER is load-bearing: a reader observes the frontier
    /// FIRST (Acquire) and the snapshot SECOND, so a frontier it sees never admits an offset the
    /// snapshot lacks. A no-op when no plane is built. Best-effort on the snapshot build: a transient
    /// read error leaves the previous snapshot in place (still valid, covering fewer offsets), and
    /// the frontier is still published, so the through-actor fallback serves any gap correctly.
    fn republish_read_plane(&self) {
        let needs_publish = self.read_plane.borrow().is_some();
        if !needs_publish {
            return;
        }
        // Build the new sealed descriptor OUTSIDE the plane borrow (the build borrows
        // `segment_indexes`). On a build error keep the old snapshot and still bump the frontier.
        match self.build_sealed_descriptor() {
            Ok((sealed, oldest, sealed_end)) => {
                if let Some(plane) = self.read_plane.borrow().as_ref() {
                    // The Arc<F> the plane already holds is reused for the new snapshot (the
                    // filesystem handle is the same directory); rebuild only the segment view.
                    plane.republish_sealed(sealed, oldest, sealed_end);
                    plane.publish_flushed(self.flushed_offset.get());
                }
            }
            Err(_) => self.publish_flushed_frontier(),
        }
    }
}

impl<F: Filesystem + Clone, C: Clock> Log<F, C> {
    /// Returns a clone of the lock-free, off-actor consume READ plane (#539), BUILDING it on the
    /// first call. A consumer thread holds this handle to read the SEALED, flushed prefix with NO
    /// lock and NO append-actor round-trip; the single append actor (this `Log`) keeps PUBLISHING to
    /// it after every commit/seal. Cloning the returned handle is two `Arc` bumps, so every consumer
    /// shares the SAME published frontier and snapshot.
    ///
    /// Built lazily so a single-writer log that is never read off-actor pays nothing, and so the
    /// `F: Clone` bound (needed to put the filesystem handle behind an `Arc` for cross-thread
    /// readers) is required only HERE, not on `Log::open` (which stays generic over any
    /// `F: Filesystem`, including the non-`Clone` fault filesystems the durability tests use). The
    /// build is idempotent: the first caller seeds the plane from the current durable state (the
    /// recovered/​live flushed frontier + the current sealed snapshot), every later caller clones it.
    ///
    /// # Errors
    /// Propagates an IO error from building the initial sealed snapshot (reading the sealed segments'
    /// sparse seek anchors). After it returns Ok the plane is cached and never rebuilt.
    pub fn read_plane(&self) -> Result<ReadPlane<F>, StorageError> {
        // At-rest encryption FAIL-CLOSED (#780 phase 2): the off-actor plane serves RAW (ciphertext)
        // frames, so it is refused for an encrypted log — its consumers are served through the actor's
        // decrypt-on-read path instead. Threading decrypt into the off-actor snapshot is phase 3.
        if self.at_rest.is_encrypted() {
            return Err(StorageError::EncryptedZeroCopyUnsupported);
        }
        if let Some(plane) = self.read_plane.borrow().as_ref() {
            return Ok(plane.clone());
        }
        // Seed from the current durable state. The filesystem handle is CLONED behind an `Arc` so
        // any number of reader threads can open the immutable sealed files concurrently with the
        // writer (a clone aliases the SAME directory; `Filesystem` is `Send + Sync`).
        let (sealed, oldest, sealed_end) = self.build_sealed_descriptor()?;
        let plane = ReadPlane::new(
            std::sync::Arc::new(self.fs.clone()),
            self.flushed_offset.get(),
            sealed,
            oldest,
            sealed_end,
        );
        *self.read_plane.borrow_mut() = Some(plane.clone());
        Ok(plane)
    }
}

/// The result of [`Log::read_range_fd_range`]: `Some(fd_run)` to splice plus the resume offset, or
/// `None` plus the resume offset when the window must be served through the copy path.
#[cfg(unix)]
pub type FdRangeRead<F> = (Option<FdRun<F>>, Option<Offset>);

/// The owned result of [`Log::read_range_fd_range`]: the opened [`SegmentReader`] whose descriptor the
/// `sendfile(2)` splice reads — held here so the fd outlives the syscall — plus the bounded run's
/// on-disk byte range and offsets. Keep this alive across the whole splice; the [`FdRun::run`] and
/// [`FdRun::read_bytes`] accessors borrow it. Unix-only (a `BorrowedFd` is unix-only; the disk backend
/// is a v1 non-goal off unix).
#[cfg(unix)]
#[derive(Debug)]
pub struct FdRun<F: RandomAccessFile> {
    reader: Arc<SegmentReader<F>>,
    file_offset: u64,
    len: usize,
    first_offset: Offset,
    record_count: u64,
    next_offset: Offset,
}

#[cfg(unix)]
impl<F: RandomAccessFile> FdRun<F> {
    /// The absolute byte offset in the segment file where the run's first frame begins.
    #[must_use]
    pub fn file_offset(&self) -> u64 {
        self.file_offset
    }

    /// The run's total on-disk byte length: exactly `record_count` whole frames, verbatim.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the run carries no bytes. A `read_range_fd_range` `FdRun` is never empty (an empty run
    /// is reported as `None`), but the accessor exists for completeness and clippy's `len`/`is_empty`
    /// pairing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The log offset of the FIRST frame in the range.
    #[must_use]
    pub fn first_offset(&self) -> Offset {
        self.first_offset
    }

    /// How many complete frames the range carries.
    #[must_use]
    pub fn record_count(&self) -> u64 {
        self.record_count
    }

    /// The next offset AFTER the run: where a follow-on read resumes.
    #[must_use]
    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// The borrowed splice descriptor plus this run's byte range as a [`RawFdRun`], the value the
    /// `sendfile(2)` writer consumes. Borrows `self`, so the caller must hold the `FdRun` across the
    /// whole splice (the fd must stay open while the kernel reads it).
    ///
    /// # Panics
    /// Never in practice: an `FdRun` is only constructed after `raw_fd_range` returned a splice fd for
    /// its (immutable) reader, so the reader still exposes one. The `expect` documents that invariant.
    #[must_use]
    pub fn run(&self) -> crate::segment::RawFdRun<'_> {
        crate::segment::RawFdRun {
            // Guaranteed `Some`: an `FdRun` is only built after `raw_fd_range` returned a splice fd for
            // this reader, and the reader is immutable, so the fd is still present.
            fd: self
                .reader
                .splice_fd()
                .expect("an FdRun is only built when the reader has a splice fd"),
            file_offset: self.file_offset,
            len: self.len,
            first_offset: self.first_offset,
            record_count: self.record_count,
            next_offset: self.next_offset,
        }
    }

    /// Materializes this run's bytes into an owned [`bytes::Bytes`] via a userspace copy. This is the
    /// byte-identity oracle and the copy fallback, NEVER the zero-copy hot path (which splices the fd instead).
    ///
    /// # Errors
    /// Returns an IO error from the positioned read.
    pub fn read_bytes(&self) -> Result<bytes::Bytes, StorageError> {
        self.reader.read_fd_run_bytes(self.file_offset, self.len)
    }
}

#[cfg(test)]
impl<F: Filesystem, C: Clock> Log<F, C> {
    /// Whether a resident seek index (#483) is currently cached for segment `id`. Lets a test assert
    /// the evict-on-retirement contract directly.
    fn has_segment_index(&self, id: u64) -> bool {
        self.segment_indexes.borrow().contains_key(&id)
    }

    /// Whether an opened sealed-segment reader (#808) is currently cached for segment `id`. Lets a test
    /// assert the same evict-on-retirement contract for the reader cache.
    fn has_sealed_reader(&self, id: u64) -> bool {
        self.sealed_readers.get(id).is_some()
    }

    /// The number of resident seek indexes currently cached, so a test can assert the resident set
    /// stays bounded to the working set (no permanent dense vector per cold sealed segment).
    fn segment_index_count(&self) -> usize {
        self.segment_indexes.borrow().len()
    }

    /// Drops every cached seek index of a sealed segment, forcing the next read to rebuild from the durable
    /// frames. A test uses this to prove the freshly-BUILT index path (not just the append-seeded one) is
    /// byte-identical to a full scan.
    fn clear_segment_indexes(&self) {
        let active = self.active_id;
        self.segment_indexes
            .borrow_mut()
            .retain(|&id, _| id == active);
    }

    /// Drops EVERY cached `.tindex` anchor set, forcing the next seek-by-time to reload from the
    /// on-disk sidecar (or rebuild from the frames). A test uses this to prove the reloaded /
    /// rebuilt path resolves the same offset as the append-seeded one (#772).
    #[cfg(test)]
    fn clear_time_indexes(&self) {
        self.time_indexes.borrow_mut().clear();
    }

    /// Installs a deliberately CORRUPT seek index for segment `id` with ONE anchor pointing at a
    /// byte position WELL PAST the segment's records (`valid_end`), so a seek that consulted it would
    /// read nothing (the wrong, empty result) for every covered offset. A test installs this,
    /// confirms the retirement path EVICTS it, and then confirms the rebuilt index serves the right
    /// data — proving a stale index can never outlive its segment.
    fn poison_segment_index(&self, id: u64, base_offset: u64, len: usize, valid_end: u64) {
        self.segment_indexes.borrow_mut().insert(
            id,
            // A single anchor at the END of the region: `seek_anchor` resolves every covered
            // offset to it, so a read would seek past the records and return the wrong (empty)
            // slice, clear evidence the poisoned index was consulted instead of being evicted.
            SegmentIndex::new(
                base_offset,
                len as u64,
                valid_end,
                vec![(base_offset, valid_end)],
            ),
        );
    }

    /// Whether a resident COMPACTED (sparse, #481) seek index is currently cached for segment `id`.
    /// Lets a test assert the compacted-segment evict-on-retirement contract directly.
    fn has_compacted_index(&self, id: u64) -> bool {
        self.compacted_indexes.borrow().contains_key(&id)
    }

    /// Drops EVERY cached compacted (sparse) seek index, forcing the next compacted read to rebuild
    /// from the durable survivor frames. A test uses this to prove the freshly-BUILT seek path (not
    /// just the lazily-cached one) is byte-identical to the full v2 scan.
    fn clear_compacted_indexes(&self) {
        self.compacted_indexes.borrow_mut().clear();
    }

    /// Installs a deliberately CORRUPT compacted seek index for segment `id` whose every survivor
    /// entry points at the survivor region's FIRST frame byte position, so a seek that consulted it
    /// would return the WRONG (lowest) survivor for every requested offset. A test installs this,
    /// confirms the retirement path EVICTS it, and then confirms the rebuilt index serves the right
    /// sparse survivors — proving a stale compacted index can never outlive its segment.
    fn poison_compacted_index(&self, id: u64, offsets: &[u64], valid_end: u64) {
        let first = SEGMENT_HEADER_LEN as u64;
        self.compacted_indexes.borrow_mut().insert(
            id,
            CompactedIndex {
                entries: offsets.iter().map(|&o| (o, first)).collect(),
                valid_end,
                damaged: Vec::new(),
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::CompactionConfig;
    use crate::fs::InMemoryFs;
    use crate::limited::LimitedFs;
    use crate::segment::OwnedRecord;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::format::segment_header_offsets;
    use ironbus_core::segment::SegmentError;

    /// A minimal thread-local `tracing` subscriber that records the fields of every warning and error,
    /// so a test can check that an operator is told. Written out here to keep the
    /// `tracing-subscriber` crate out of this crate's tests.
    struct WarnCapture(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for WarnCapture {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() <= tracing::Level::WARN
        }
        fn new_span(&self, _attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _id: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _id: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Render(String);
            impl tracing::field::Visit for Render {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write as _;
                    let _ = write!(self.0, "{}={value:?} ", field.name());
                }
            }
            let mut rendered = Render(String::new());
            event.record(&mut rendered);
            self.0.lock().unwrap().push(rendered.0);
        }
        fn enter(&self, _id: &tracing::span::Id) {}
        fn exit(&self, _id: &tracing::span::Id) {}
    }

    /// Runs `f` and returns the warnings and errors it logged.
    fn logged(f: impl FnOnce()) -> Vec<String> {
        // While a process has only one subscriber, a log call that a thread without it reaches first is
        // switched off for every thread. This one stays, so there are always two.
        static ANOTHER: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        ANOTHER.get_or_init(|| tracing::Dispatch::new(WarnCapture(std::sync::Arc::default())));
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        tracing::subscriber::with_default(WarnCapture(std::sync::Arc::clone(&events)), f);
        let events = events.lock().unwrap();
        events.clone()
    }

    #[test]
    fn a_log_call_that_another_thread_reaches_first_is_captured() {
        let log = || tracing::warn!("from both threads");
        let events = logged(|| {
            std::thread::spawn(log).join().unwrap();
            log();
        });
        assert_eq!(events.len(), 1, "{events:?}");
    }

    // A small segment cap so rolling happens after a handful of records. This deliberately
    // sets the field below `MIN_MAX_SEGMENT_BYTES` via the struct literal (the documented
    // test path), since `LogConfig::new` would reject it; recovery and rolling do not depend
    // on the floor, only on the cap value.
    fn small_config() -> LogConfig {
        LogConfig {
            max_segment_bytes: 128,
            max_total_bytes: 0,
            ..LogConfig::default()
        }
    }

    fn open_mem(config: LogConfig) -> Log<InMemoryFs, ManualClock> {
        Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap()
    }

    #[test]
    fn log_config_new_rejects_a_cap_below_the_floor() {
        // A cap that cannot hold more than one record is rejected with a typed error, not
        // silently accepted (#162). The floor leaves room for the header, the footer, and at
        // least two minimum records.
        let floor = LogConfig::MIN_MAX_SEGMENT_BYTES;
        assert!(floor >= (SEGMENT_HEADER_LEN + SEGMENT_FOOTER_LEN + 2 * RECORD_HEADER_LEN) as u64);
        for bad in [0, 1, 64, floor - 1] {
            assert_eq!(
                LogConfig::new(bad),
                Err(LogConfigError::MaxSegmentBytesTooSmall { value: bad, floor }),
                "cap {bad} should be rejected"
            );
        }
    }

    #[test]
    fn log_config_new_accepts_the_floor_and_above() {
        assert_eq!(
            LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES)
                .unwrap()
                .max_segment_bytes,
            LogConfig::MIN_MAX_SEGMENT_BYTES
        );
        assert_eq!(
            LogConfig::new(LogConfig::DEFAULT_MAX_SEGMENT_BYTES)
                .unwrap()
                .max_segment_bytes,
            LogConfig::DEFAULT_MAX_SEGMENT_BYTES
        );
        // A config built through `new` opens and rolls like any other.
        let cfg = LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap();
        let mut log = open_mem(cfg);
        log.append(&rec(b"x")).unwrap();
        log.sync().unwrap();
        assert_eq!(log.flushed_offset(), Offset::new(1));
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

    /// Builds `k` independent logs, each rooted in its OWN in-memory disk but SHARING one
    /// [`FaultControl`](crate::fault::FaultControl), each with a record appended and
    /// flushed-but-not-synced — so every log owes exactly one covering `fdatasync`
    /// ([`has_unsynced_records`](Log::has_unsynced_records)). The shared control lets the sync
    /// rendezvous count barriers across all K fds (a barrier per fd). No sync fires here (open runs
    /// while the rendezvous is disarmed; `flush_no_sync` never syncs).
    fn build_dirtied_logs(
        control: &crate::fault::FaultControl,
        k: usize,
    ) -> Vec<Log<crate::fault::FaultFs<InMemoryFs>, ManualClock>> {
        (0..k)
            .map(|_| {
                let fs = crate::fault::FaultFs::with_control(InMemoryFs::new(), control.clone());
                let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
                log.append(&rec(b"payload")).unwrap();
                log.flush_no_sync().unwrap();
                assert!(
                    log.has_unsynced_records(),
                    "a dirtied log must owe exactly one barrier"
                );
                log
            })
            .collect()
    }

    #[test]
    fn group_commit_barriers_overlap_and_do_not_serialize() {
        use crate::fault::FaultControl;
        // #823 regression: `par_sync_data_only` must run its K per-fd `fdatasync` barriers
        // CONCURRENTLY (tick latency = max(barrier), not sum). If the shared work-queue's MutexGuard
        // is held across the blocking `fdatasync` (the edition-2021 `while let`-scrutinee drop trap),
        // the barriers SERIALIZE and this test fails — the froze/synced-SET tests can never catch that
        // because the results are identical whether the fdatasyncs overlapped or not.
        //
        // How it proves overlap: every barrier's `fdatasync` joins a rendezvous in the fault fs. The
        // group is released only once `width` barriers are inside their `fdatasync` AT THE SAME TIME.
        // A serial fan-out can never get more than one barrier in at once (the in-flight one holds the
        // queue lock, so no sibling can even reach its `fdatasync`), so the rendezvous is never
        // reached; after a bounded deadline this thread force-drains and the assertion FAILS. A
        // concurrent fan-out reaches it in microseconds and PASSES.
        const K: usize = 4;
        // The fan-out's effective width = min(cores, cap, K): at most this many barriers are ever
        // inside a `fdatasync` at once, so the rendezvous must expect exactly this many, not K.
        let width = std::thread::available_parallelism()
            .map_or(1, std::num::NonZeroUsize::get)
            .min(COMMIT_BARRIER_MAX_WORKERS)
            .min(K);

        if width < 2 {
            // Single-core (or single-worker) CI: `par_sync_data_only` runs the fdatasyncs INLINE with
            // no threads, so there is NO overlap to observe. Prove the fan-out still completes every
            // barrier, but SKIP the strict overlap assertion (it would be meaningless with one worker,
            // and a width-1 rendezvous would trivially "reach" on the first entrant).
            let control = FaultControl::default();
            let mut logs = build_dirtied_logs(&control, K);
            let barriers = logs.iter_mut().enumerate().collect();
            let results = par_sync_data_only(barriers);
            assert_eq!(results.len(), K);
            assert!(results.iter().all(|(_, r)| r.is_ok()));
            return;
        }

        let control = FaultControl::default();
        let mut logs = build_dirtied_logs(&control, K);
        // Arm the rendezvous to the effective worker width, then run the REAL fan-out on a driver
        // thread while THIS thread enforces a bounded deadline — so a serial fan-out fails fast
        // instead of hanging the suite forever.
        control.arm_sync_rendezvous(width);
        let reached = std::thread::scope(|s| {
            let barriers = logs.iter_mut().enumerate().collect();
            let driver = s.spawn(move || par_sync_data_only(barriers));
            // The deadline is enormous versus the microseconds a concurrent rendezvous needs (a
            // correct fan-out returns on the rendezvous notify, never waiting the full timeout), so
            // this is NOT timing-flaky; the deadline only bites — failing fast — when the fan-out has
            // serialized.
            let reached =
                control.wait_for_rendezvous_or_release(std::time::Duration::from_secs(10));
            let results = driver.join().expect("fan-out driver panicked");
            assert_eq!(results.len(), K, "every barrier ran");
            assert!(
                results.iter().all(|(_, r)| r.is_ok()),
                "no barrier should freeze under a clean fs"
            );
            reached
        });
        assert!(
            reached,
            "the {width} group-commit fdatasync barriers must OVERLAP (>= {width} inside a fdatasync \
             at once); a failure here means they serialized — the queue MutexGuard is held across the \
             blocking fdatasync (#823)"
        );
    }

    // A record carrying an explicit producer timestamp, for the age-retention tests.
    fn rec_at(ts: u64, payload: &[u8]) -> Append<'_> {
        Append {
            timestamp_ms: ts,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        }
    }

    fn read_back<G: Filesystem>(fs: &G, id: u64) -> Vec<OwnedRecord> {
        let file = fs.open(&segment_file_name(id)).unwrap();
        SegmentReader::open(file).unwrap().scan().unwrap().records
    }

    // ---- Seek-by-time (#772) ----

    // The BRUTE-FORCE reference for a seek: the first READABLE offset (in `[earliest, flushed)`)
    // whose timestamp meets the predicate, or the flushed frontier if none does. A full linear scan,
    // the ground truth `resolve_time_offset` must equal for ANY (incl. non-monotonic) timestamps.
    fn brute_first_offset_meeting<G: Filesystem, K: Clock, M: Fn(u64) -> bool>(
        log: &Log<G, K>,
        meets: M,
    ) -> u64 {
        let earliest = log.earliest_offset().get();
        let flushed = log.flushed_offset().get();
        if flushed <= earliest {
            return flushed;
        }
        let span = usize::try_from(flushed - earliest).unwrap();
        let records = log.read_range(Offset::new(earliest), span, None).unwrap();
        for r in &records {
            if meets(r.timestamp_ms) {
                return r.offset.get();
            }
        }
        flushed
    }

    // Assert `resolve_time_offset` equals the brute-force scan for BOTH the inclusive start seek
    // (`ts >= t`) and the exclusive end bound (`ts > t`) across every probe time.
    fn sweep_seek<G: Filesystem, K: Clock>(log: &Log<G, K>, probes: &[u64]) {
        for &t in probes {
            let start = log.resolve_time_offset(t, true).unwrap().get();
            assert_eq!(
                start,
                brute_first_offset_meeting(log, |x| x >= t),
                "start seek t={t}"
            );
            let end = log.resolve_time_offset(t, false).unwrap().get();
            assert_eq!(
                end,
                brute_first_offset_meeting(log, |x| x > t),
                "end seek t={t}"
            );
        }
    }

    // A non-monotonic producer-timestamp sequence (delayed messages, #555): values in [1,50] that
    // rise and fall, spanning many small segments so the seek exercises coarse segment skipping,
    // within-segment prefix-max anchoring, and the active-segment tail.
    fn non_monotonic_timestamps() -> Vec<u64> {
        (0..48u64).map(|i| ((i * 31 + 7) % 50) + 1).collect()
    }

    fn build_time_log(config: LogConfig, timestamps: &[u64]) -> Log<InMemoryFs, ManualClock> {
        let mut log = open_mem(config);
        for (i, &ts) in timestamps.iter().enumerate() {
            log.append(&rec_at(ts, &[u8::try_from(i % 251).unwrap(); 16]))
                .unwrap();
        }
        log.sync().unwrap();
        log
    }

    fn time_config() -> LogConfig {
        // Small segments force many rolls (many sealed `.tindex` sidecars); a small stride gives
        // several anchors per segment so the within-segment bucket search is exercised.
        LogConfig {
            max_segment_bytes: 300,
            tindex_stride_records: 2,
            ..LogConfig::default()
        }
    }

    #[test]
    fn seek_by_time_matches_brute_force_scan_incl_non_monotonic() {
        let ts = non_monotonic_timestamps();
        let log = build_time_log(time_config(), &ts);
        let probes: Vec<u64> = (0..=52).collect();
        // 1) Live log: sealed segments resolve from the anchors cached on seal, the active segment
        //    from its in-memory append-seeded anchors.
        sweep_seek(&log, &probes);
        // 2) Drop the resident anchors so each sealed-segment seek RELOADS from its on-disk `.tindex`
        //    and proves the persisted sidecar resolves identically.
        log.clear_time_indexes();
        sweep_seek(&log, &probes);
    }

    #[test]
    fn seek_by_time_matches_after_reopen() {
        let ts = non_monotonic_timestamps();
        let log = build_time_log(time_config(), &ts);
        let fs = log.into_filesystem();
        // The `.tindex` sidecars are on disk beside the sealed segments; a reopen resolves across the
        // restart from them (the resumed active segment falls back to a bounded scan).
        let log = Log::open(fs, ManualClock::new(), time_config()).unwrap();
        sweep_seek(&log, &(0..=52).collect::<Vec<_>>());
    }

    #[test]
    // Test-controlled file names are always lowercase; the extension filter is exact by design.
    #[allow(clippy::case_sensitive_file_extension_comparisons)]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn seek_by_time_rebuilds_from_missing_or_torn_tindex_without_error() {
        for torn in [false, true] {
            let ts = non_monotonic_timestamps();
            let log = build_time_log(time_config(), &ts);
            // Seek across the log to trigger the LAZY persist of every sealed segment's `.tindex`
            // (the sidecar is written on the first time-seek, not on seal, #772).
            sweep_seek(&log, &(0..=52).collect::<Vec<_>>());
            let fs = log.into_filesystem();
            // A `.tindex` MUST be present beside at least one sealed segment before we damage it.
            let sidecars: Vec<String> = fs
                .list()
                .unwrap()
                .into_iter()
                .filter(|n| n.ends_with(".tindex"))
                .collect();
            assert!(
                !sidecars.is_empty(),
                "seal should have written `.tindex` sidecars"
            );
            for name in &sidecars {
                fs.remove(name).unwrap();
                if torn {
                    // Replace with garbage: a bad magic/CRC must be treated as absent, never trusted.
                    let f = fs.create_new(name).unwrap();
                    f.write_all_at(b"not-a-tindex-at-all-really-garbage!!", 0)
                        .unwrap();
                }
            }
            // A missing/torn sidecar must REBUILD from the frames — never fail the open, never a wrong
            // seek.
            let log = Log::open(fs, ManualClock::new(), time_config()).unwrap();
            sweep_seek(&log, &(0..=52).collect::<Vec<_>>());
        }
    }

    #[test]
    fn seek_by_time_active_segment_only() {
        // A single (unsealed, active) segment: the seek resolves via the in-memory append-seeded
        // anchors, still exactly matching a full scan for non-monotonic timestamps.
        let ts = vec![10u64, 5, 30, 2, 50, 1, 40, 25, 5, 60];
        let mut log = open_mem(LogConfig {
            max_segment_bytes: 64 * 1024, // large: no roll, everything stays in the active segment
            tindex_stride_records: 3,
            ..LogConfig::default()
        });
        for (i, &t) in ts.iter().enumerate() {
            log.append(&rec_at(t, &[u8::try_from(i).unwrap(); 8]))
                .unwrap();
        }
        log.sync().unwrap();
        assert!(log.segment_index_count() >= 1);
        sweep_seek(&log, &(0..=62).collect::<Vec<_>>());
    }

    #[test]
    fn seek_by_time_below_earliest_retained_clamps_to_earliest() {
        let ts = non_monotonic_timestamps();
        let mut log = build_time_log(time_config(), &ts);
        // Reap the oldest sealed segments so the earliest retained offset rises above 0.
        log.reap_oldest_forced().unwrap();
        log.reap_oldest_forced().unwrap();
        let earliest = log.earliest_offset().get();
        assert!(
            earliest > 0,
            "a reap should have raised the earliest offset"
        );
        // Seeking to a time older than (or at) every RETAINED record resolves to the earliest
        // retained offset — never below it — matching the brute-force scan over the retained window.
        let resolved = log.resolve_time_offset(0, true).unwrap().get();
        assert!(
            resolved >= earliest,
            "seek must never resolve below earliest retained"
        );
        // The full sweep still matches the brute-force scan over the RETAINED records (the reaped
        // `.tindex` sidecars were cleaned up; the survivors rebuild/serve correctly).
        sweep_seek(&log, &(0..=52).collect::<Vec<_>>());
    }

    #[test]
    fn seek_by_time_future_time_resolves_to_the_tail() {
        let ts = non_monotonic_timestamps();
        let log = build_time_log(time_config(), &ts);
        // No record has a timestamp > 1000, so a start seek to a future time resolves to the tail
        // (the flushed frontier), where a consumer awaits future matching records.
        let flushed = log.flushed_offset().get();
        assert_eq!(log.resolve_time_offset(1000, true).unwrap().get(), flushed);
    }

    #[test]
    fn seek_by_time_end_bound_defines_a_time_window() {
        // A `[start, end)` offset window resolved from `[start_time, end_time]` returns exactly the
        // records a full scan filtered by time would, under these MONOTONIC timestamps.
        let ts: Vec<u64> = (0..40u64).map(|i| i * 10).collect(); // 0,10,20,...,390 monotonic
        let log = build_time_log(time_config(), &ts);
        let start = log.resolve_time_offset(100, true).unwrap(); // first ts >= 100 -> offset 10
        let end = log.resolve_time_offset(250, false).unwrap(); // first ts > 250 -> offset 26
        assert_eq!(start.get(), 10);
        assert_eq!(end.get(), 26);
        // The window `[10, 26)` is exactly the records with 100 <= ts <= 250.
        let want = usize::try_from(end.get() - start.get()).unwrap();
        let records = log.read_range(start, want, None).unwrap();
        for r in &records {
            assert!(r.timestamp_ms >= 100 && r.timestamp_ms <= 250, "in-window");
        }
        assert_eq!(records.len(), 16); // offsets 10..=25
    }

    #[test]
    // Test-controlled file names are always lowercase; the extension filter is exact by design.
    #[allow(clippy::case_sensitive_file_extension_comparisons)]
    fn tindex_sidecars_sit_beside_sealed_segments_and_never_perturb_the_log() {
        let ts = non_monotonic_timestamps();
        // Seek by time so the LAZY `.tindex` sidecars are written (#772), then confirm each is a
        // SEPARATE file that segment enumeration ignores (byte-identity of the log is preserved).
        let log = build_time_log(time_config(), &ts);
        sweep_seek(&log, &(0..=52).collect::<Vec<_>>());
        let fs = log.into_filesystem();
        let names = fs.list().unwrap();
        let logs: Vec<&String> = names.iter().filter(|n| n.ends_with(".log")).collect();
        let tindexes: Vec<&String> = names.iter().filter(|n| n.ends_with(".tindex")).collect();
        assert!(
            !tindexes.is_empty(),
            "a seeked sealed segment must carry a `.tindex` sidecar"
        );
        // Segment enumeration matches ONLY `.log` files: a `.tindex` is never seen as a segment.
        let ids = segment_ids(&fs).unwrap();
        assert_eq!(ids.len(), logs.len());
        // Reopen and read the whole log: the records are byte-identical regardless of the sidecars.
        let log = Log::open(fs, ManualClock::new(), time_config()).unwrap();
        let all = log.read_range(Offset::ZERO, ts.len(), None).unwrap();
        assert_eq!(all.len(), ts.len());
        for (i, r) in all.iter().enumerate() {
            assert_eq!(r.timestamp_ms, ts[i]);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn tindex_density_config_bounds_the_sidecar_size() {
        // A LARGER stride yields FEWER anchors for the same records (a pure size/latency trade), and
        // the seek stays exact at every density.
        let ts: Vec<u64> = (0..64u64).map(|i| (i * 13) % 40).collect();
        for stride in [1u32, 4, 16, 1024] {
            let cfg = LogConfig {
                max_segment_bytes: 64 * 1024, // one segment, so one `.tindex` covers all records
                tindex_stride_records: stride,
                ..LogConfig::default()
            };
            let mut log = open_mem(cfg);
            for (i, &t) in ts.iter().enumerate() {
                log.append(&rec_at(t, &[u8::try_from(i).unwrap(); 8]))
                    .unwrap();
            }
            // Force a seal so the `.tindex` is written, then verify the anchor count is bounded by
            // ceil(record_count / stride) and the seek is still exact.
            log.seal_active_segment().unwrap();
            let anchors = log
                .segment_time_anchors(&log.segments[0])
                .unwrap()
                .expect("sealed ordinary segment has anchors");
            let expected_max = ts.len().div_ceil(stride as usize);
            assert!(
                anchors.len() <= expected_max,
                "stride={stride}: {} anchors exceeds ceil({}/{stride})={expected_max}",
                anchors.len(),
                ts.len()
            );
            sweep_seek(&log, &(0..=42).collect::<Vec<_>>());
        }
    }

    fn view(seq: u64, payload: &[u8]) -> RecordView<'_> {
        RecordView {
            seq: Seq::new(seq),
            timestamp_ms: seq,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        }
    }

    fn header_at(segment_id: u64, base: u64) -> SegmentHeader {
        SegmentHeader {
            segment_id,
            base_seq: Seq::new(base),
            base_offset: Offset::new(base),
            created_unix_ms: 0,
            flags: 0,
        }
    }

    #[test]
    fn open_empty_creates_the_first_segment() {
        let log = open_mem(LogConfig::default());
        assert_eq!(log.active_segment_id(), FIRST_SEGMENT_ID);
        assert_eq!(log.next_offset(), Offset::ZERO);
        assert_eq!(log.next_seq(), Seq::new(0));
        assert!(log.filesystem().exists(&segment_file_name(0)).unwrap());
    }

    #[test]
    fn append_within_one_segment_does_not_roll() {
        let mut log = open_mem(LogConfig::default());
        assert_eq!(log.append(&rec(b"a")).unwrap(), Offset::new(0));
        assert_eq!(log.append(&rec(b"b")).unwrap(), Offset::new(1));
        assert_eq!(log.active_segment_id(), 0);
        assert_eq!(log.next_offset(), Offset::new(2));
        log.sync().unwrap();
        assert_eq!(read_back(log.filesystem(), 0).len(), 2);
    }

    #[test]
    fn appending_past_the_cap_rolls_to_the_next_segment() {
        let mut log = open_mem(small_config());
        // Each record is well under 128 bytes but a few cross the cap.
        let mut offsets = Vec::new();
        for i in 0..6u8 {
            offsets.push(log.append(&rec(&[i; 16])).unwrap().get());
            log.sync().unwrap();
        }
        // Offsets stay globally monotonic across the roll.
        assert_eq!(offsets, vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(log.next_offset(), Offset::new(6));
        assert_eq!(log.next_seq(), Seq::new(6));
        // More than one segment now exists, and all records are accounted for across them.
        let mut total = 0usize;
        for id in 0..=log.active_segment_id() {
            total += read_back(log.filesystem(), id).len();
        }
        assert!(log.active_segment_id() >= 1, "should have rolled");
        assert_eq!(total, 6);
        // Sealed predecessors carry a footer; the active segment does not.
        let first = SegmentReader::open(log.filesystem().open(&segment_file_name(0)).unwrap())
            .unwrap()
            .scan()
            .unwrap();
        assert!(first.footer.is_some(), "segment 0 should be sealed");
    }

    #[test]
    fn segment_ids_increase_monotonically_and_are_never_recycled() {
        // #139 decision: v1 never recycles segments. A new segment always gets a fresh id higher
        // than any existing one, never reusing a lower id, across rolls AND a restart. This keeps
        // the at-rest nonce (#18) safe: a segment_id is never reused under a fixed key.
        let mut log = open_mem(small_config());
        for i in 0..16u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        let max_before = log.active_segment_id();
        assert!(max_before >= 2, "rolled multiple segments");
        // The on-disk ids are exactly 0..=max_before, a contiguous run, each used once.
        let ids = segment_ids(log.filesystem()).unwrap();
        assert_eq!(
            ids,
            (0..=max_before).collect::<Vec<_>>(),
            "segment ids are a contiguous run with no recycling"
        );

        // Restart on the same data dir and append more: the new segments get ids STRICTLY
        // GREATER than max_before; id 0 and every prior id is retained, never reused.
        let fs = log.into_filesystem();
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for i in 0..16u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(
            log.active_segment_id() > max_before,
            "after a restart, new segments use fresh ids, never recycling a lower one"
        );
        let ids_after = segment_ids(log.filesystem()).unwrap();
        for id in 0..=max_before {
            assert!(
                ids_after.contains(&id),
                "original segment {id} is retained, not recycled or overwritten"
            );
        }
        assert_eq!(
            ids_after,
            (0..=log.active_segment_id()).collect::<Vec<_>>(),
            "the whole id space stays a contiguous, monotonic, never-recycled run"
        );
    }

    #[test]
    fn segment_base_offset_and_seq_continue_across_a_roll() {
        let mut log = open_mem(small_config());
        for i in 0..8u8 {
            log.append(&rec(&[i; 20])).unwrap();
            log.sync().unwrap();
        }
        // The active segment's header base equals the count of records in all
        // predecessors, so global offsets are contiguous.
        let active_id = log.active_segment_id();
        let active = log
            .filesystem()
            .open(&segment_file_name(active_id))
            .unwrap();
        let header = *SegmentReader::open(active).unwrap().header();
        let predecessors: usize = (0..active_id)
            .map(|id| read_back(log.filesystem(), id).len())
            .sum();
        assert_eq!(header.base_offset.get(), predecessors as u64);
        assert_eq!(header.base_seq.get(), predecessors as u64);
    }

    #[test]
    fn reopen_recovers_across_multiple_segments() {
        let mut log = open_mem(small_config());
        for i in 0..7u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        let rolled_id = log.active_segment_id();
        assert!(rolled_id >= 1);
        let fs = log.into_filesystem();

        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.active_segment_id(), rolled_id);
        assert_eq!(log.next_offset(), Offset::new(7));
        assert_eq!(log.next_seq(), Seq::new(7));
        assert_eq!(log.append(&rec(b"next")).unwrap(), Offset::new(7));
    }

    #[test]
    fn reopen_after_a_seal_only_crash_rolls_forward() {
        // Simulate a crash that sealed segment 0 but never created segment 1: hand-build
        // a single sealed segment, then open. Recovery must create the next segment and
        // continue, not error or overwrite the footer.
        let fs = InMemoryFs::new();
        let file = fs.create_new(&segment_file_name(0)).unwrap();
        let mut w = SegmentWriter::create(file, header_at(0, 0)).unwrap();
        w.append(&view(0, b"a")).unwrap();
        w.append(&view(1, b"b")).unwrap();
        w.seal().unwrap();

        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.active_segment_id(), 1, "should roll to segment 1");
        assert_eq!(log.next_offset(), Offset::new(2));
        assert_eq!(log.next_seq(), Seq::new(2));
        // Segment 0's footer is intact (not overwritten).
        let seg0 = SegmentReader::open(log.filesystem().open(&segment_file_name(0)).unwrap())
            .unwrap()
            .scan()
            .unwrap();
        assert!(seg0.footer.is_some());
        assert_eq!(seg0.records.len(), 2);
        // The new active segment takes records starting at offset 2.
        assert_eq!(log.append(&rec(b"c")).unwrap(), Offset::new(2));
    }

    #[test]
    fn recovery_rolls_forward_over_a_bad_header_trailing_segment() {
        // #868: a crash during `start_segment` can leave the highest segment as an EMPTY unsealed
        // tail (the prior segment was sealed before this one was created, so it holds nothing
        // durable). Recovery must roll forward and recreate it, recording the abandonment in the loss
        // report, NOT abort the whole boot on `Segment(Truncated)` and wedge a restart loop. Four
        // empty shapes are covered: 0 bytes, a zeroed 64-byte header, a header + small all-zero
        // preallocated body, and a header + all-zero body LARGER than one `segment_body_is_all_zero`
        // chunk (4096), which exercises the multi-iteration cross-chunk scan path.
        for trailing_len in [
            0usize,
            SEGMENT_HEADER_LEN,
            SEGMENT_HEADER_LEN + 256,
            SEGMENT_HEADER_LEN + 4096 + 64,
        ] {
            let fs = InMemoryFs::new();
            // A valid sealed chain seg-0 (offsets 0,1) then seg-1 (offset 2).
            let f0 = fs.create_new(&segment_file_name(0)).unwrap();
            let mut w0 = SegmentWriter::create(f0, header_at(0, 0)).unwrap();
            w0.append(&view(0, b"a")).unwrap();
            w0.append(&view(1, b"b")).unwrap();
            w0.seal().unwrap();
            let f1 = fs.create_new(&segment_file_name(1)).unwrap();
            let mut w1 = SegmentWriter::create(f1, header_at(1, 2)).unwrap();
            w1.append(&view(2, b"c")).unwrap();
            w1.seal().unwrap();
            // The trailing seg-2 a crash left mid-`start_segment`: 0 bytes, a zeroed (undecodable)
            // 64-byte header, or a header + preallocated all-zero body. All are an empty bad-HEADER
            // tail, the pre-fix unskippable abort.
            let f2 = fs.create_new(&segment_file_name(2)).unwrap();
            f2.write_all_at(&vec![0u8; trailing_len], 0).unwrap();
            f2.sync_data().unwrap();
            assert!(
                matches!(
                    SegmentReader::open(fs.open(&segment_file_name(2)).unwrap()),
                    Err(StorageError::Segment(_))
                ),
                "len={trailing_len}: a direct reader rejects the trailing tail (the pre-fix abort)"
            );

            let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
            // Rolled forward: the recreated seg-2 is active, continuing past the 3 sealed records.
            assert_eq!(
                log.active_segment_id(),
                2,
                "len={trailing_len}: rolls forward to seg 2"
            );
            assert_eq!(log.next_offset(), Offset::new(3), "len={trailing_len}");
            assert_eq!(log.next_seq(), Seq::new(3), "len={trailing_len}");
            // The abandonment is a single ZERO-byte CorruptSegmentHeader event: visible to an
            // operator but adding no skipped/data-loss bytes, so it can never trip the I3 caps.
            let report = log.loss_report();
            assert_eq!(report.events.len(), 1, "len={trailing_len}");
            let e = report.events[0];
            assert_eq!(e.reason_code, crate::loss::ReasonCode::CorruptSegmentHeader);
            assert_eq!(e.segment_id, 2);
            assert_eq!(e.bytes_skipped, 0, "len={trailing_len}");
            assert_eq!(report.total_bytes_skipped(), 0, "len={trailing_len}");
            assert_eq!(report.data_loss_bytes(), 0, "len={trailing_len}");
            // The recovered log is appendable and the sealed predecessors are intact.
            assert_eq!(log.append(&rec(b"d")).unwrap(), Offset::new(3));
            log.sync().unwrap();
            assert_eq!(
                read_back(log.filesystem(), 0).len(),
                2,
                "len={trailing_len}"
            );
            assert_eq!(
                read_back(log.filesystem(), 1).len(),
                1,
                "len={trailing_len}"
            );
        }
    }

    #[test]
    fn recovery_still_hard_fails_a_bad_header_that_is_not_an_empty_trailing_tail() {
        // The #868 roll-forward is deliberately narrow: a bad header still fails closed unless it is a
        // genuinely-EMPTY trailing tail with a valid predecessor. Each case must fail closed, and a
        // populated segment must NOT be deleted.

        // (1) A bad header on a NON-final segment is real mid-chain corruption, not an empty tail:
        // seg-0 zeroed, seg-1 a valid sealed trailing segment. The trailing reap leaves seg-1 alone
        // (it decodes), and the strict chain scan then rejects seg-0.
        let fs = InMemoryFs::new();
        let f0 = fs.create_new(&segment_file_name(0)).unwrap();
        f0.write_all_at(&[0u8; SEGMENT_HEADER_LEN], 0).unwrap();
        f0.sync_data().unwrap();
        let f1 = fs.create_new(&segment_file_name(1)).unwrap();
        let mut w1 = SegmentWriter::create(f1, header_at(1, 0)).unwrap();
        w1.append(&view(0, b"a")).unwrap();
        w1.seal().unwrap();
        assert!(
            Log::open(fs, ManualClock::new(), small_config()).is_err(),
            "a bad header on a non-final segment must hard-fail"
        );

        // (2) A SOLE bad-header segment has no predecessor to roll forward from, so it fails closed
        // whether its id is 0 (a wholly-corrupt log is byte-indistinguishable from an empty one if there is
        // more than a header, see the corruption-corpus `*_fails_closed` contract) or > 0 (predecessors
        // retention-reaped, so the offset/seq space cannot be reconstructed from an unreadable header).
        for (sole_id, len) in [(0, SEGMENT_HEADER_LEN + 1), (5, SEGMENT_HEADER_LEN)] {
            let fs = InMemoryFs::new();
            let f = fs.create_new(&segment_file_name(sole_id)).unwrap();
            f.write_all_at(&vec![0; len], 0).unwrap();
            f.sync_data().unwrap();
            assert!(
                Log::open(fs, ManualClock::new(), small_config()).is_err(),
                "a sole bad-header segment (id {sole_id}) must hard-fail"
            );
        }

        // (3) The cardinal case (data-loss safety): a POPULATED trailing segment whose header rotted
        // holds sole-copy acked records. It must NOT be reaped. Its header is restored, and the record is
        // there. seg-0 sealed, seg-1 active with a real record, then seg-1's
        // magic is clobbered while the record frame after the header stays intact.
        let fs = InMemoryFs::new();
        let f0 = fs.create_new(&segment_file_name(0)).unwrap();
        let mut w0 = SegmentWriter::create(f0, header_at(0, 0)).unwrap();
        w0.append(&view(0, b"a")).unwrap();
        w0.seal().unwrap();
        let f1 = fs.create_new(&segment_file_name(1)).unwrap();
        let mut w1 = SegmentWriter::create(f1, header_at(1, 1)).unwrap();
        w1.append(&view(1, b"sole-copy-acked-record")).unwrap();
        w1.sync().unwrap();
        drop(w1);
        // Clobber only seg-1's magic at offset 0; the record frame past the 64-byte header is intact,
        // so the body is NOT all-zero and the reap must decline.
        let f1 = fs.open(&segment_file_name(1)).unwrap();
        f1.write_all_at(&[0u8; 8], 0).unwrap();
        f1.sync_data().unwrap();
        let log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.next_offset(), Offset::new(2));
        let records = read_back(log.filesystem(), 1);
        assert_eq!(records[0].payload.as_ref(), b"sole-copy-acked-record");
    }

    #[test]
    fn power_loss_drops_the_unsynced_tail_and_resumes() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"durable")).unwrap();
        log.sync().unwrap();
        log.append(&rec(b"lost")).unwrap(); // never synced
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();

        let mut log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        assert_eq!(log.next_offset(), Offset::new(1));
        assert_eq!(log.next_seq(), Seq::new(1));
        assert_eq!(log.append(&rec(b"after")).unwrap(), Offset::new(1));
        log.sync().unwrap();
        let records = read_back(log.filesystem(), 0);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].payload.as_ref(), b"durable");
        assert_eq!(records[1].payload.as_ref(), b"after");
    }

    #[test]
    fn a_segment_takes_up_to_a_quarter_of_the_limit() {
        let default = LogConfig::DEFAULT_MAX_SEGMENT_BYTES;
        for (limit, expected) in [
            (0, default),
            (8_000, 4_096),
            (400_000, 100_000),
            (4 * default, default),
            (u64::MAX, default),
        ] {
            let config = LogConfig::default().with_max_total_bytes(limit);
            assert_eq!(config.roll_bytes(), expected, "{limit}");
        }
    }

    /// How much space the segment `id` has reserved so far. Only the in-memory files tell.
    fn reserved(log: &Log<InMemoryFs, ManualClock>, id: u64) -> u64 {
        let file = log.filesystem().open(&segment_file_name(id)).unwrap();
        file.preallocated_to()
    }

    /// Each step is as much again as the log has already. So a log with few messages takes little space, and one
    /// that has filled a segment reserves the next one at once.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_segment_reserves_its_space_in_steps() {
        let config = LogConfig {
            max_segment_bytes: 400_000,
            ..LogConfig::default()
        };
        let limited = LogConfig::default().with_max_total_bytes(400_000);
        for (config, first, second) in [
            (
                config,
                &[0, 65_536, 131_736, 265_368, 400_000, 400_992][..],
                [400_000, 400_992],
            ),
            (
                limited,
                &[0, 65_536, 100_000, 100_320][..],
                [100_000, 100_320],
            ),
        ] {
            let mut log = open_mem(config);
            for id in 0..2 {
                let mut steps = vec![reserved(&log, id)];
                for _ in 0..500 {
                    log.append(&rec(&[7; 1_000])).unwrap();
                    if log.active_segment_id() > id {
                        break;
                    }
                    let step = reserved(&log, id);
                    let end = log.active().unwrap().write_pos();
                    assert!(end + SEGMENT_FOOTER_LEN as u64 <= step, "{end} of {step}");
                    if step != steps[steps.len() - 1] {
                        steps.push(step);
                    }
                }
                // The first message of the second segment has been there from the start.
                assert_eq!(steps, if id == 0 { first } else { &second });
            }
        }
    }

    #[test]
    fn a_preallocated_then_crashed_empty_segment_recovers_as_no_records() {
        // A freshly preallocated active segment is header + zeros. The active segment is created
        // and dir-synced on open, but no record was ever committed. A power loss (the zero tail is
        // not durable in the in-memory model, but even a durable header + zeros must recover empty)
        // then a reopen must recover ZERO records with no spurious record minted from the zero
        // region (the preallocated tail is the torn/zero tail recovery truncates). This is the
        // recovery-correctness-over-a-zero-region tooth.
        let cfg = LogConfig {
            max_segment_bytes: 4096,
            ..LogConfig::default()
        };
        let mut log = open_mem(cfg);
        // Confirm the segment was preallocated, then crash before the first commit.
        log.append(&rec(b"never committed")).unwrap();
        assert_eq!(reserved(&log, 0), 4096);
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();
        let mut log = Log::open(fs, ManualClock::new(), cfg).unwrap();
        assert_eq!(log.next_offset(), Offset::ZERO, "no record recovered");
        assert_eq!(log.next_seq(), Seq::new(0));
        assert_eq!(
            log.durable_record_count(),
            0,
            "zero region minted no record"
        );
        // The recovered log is fully appendable: the first record lands at offset 0.
        assert_eq!(log.append(&rec(b"first")).unwrap(), Offset::ZERO);
        log.sync().unwrap();
        assert_eq!(read_back(log.filesystem(), 0)[0].payload.as_ref(), b"first");
    }

    #[test]
    fn a_partially_written_preallocated_segment_recovers_its_longest_valid_prefix() {
        // With preallocation ON, a crash after some records but before the segment filled leaves a
        // header + records + a preallocated zero tail. Recovery must recover the longest valid
        // prefix (exactly the synced records) and truncate the zero tail, never inventing a record
        // from the zeros. This is the longest-valid-prefix tooth over a preallocated region.
        let cfg = LogConfig {
            max_segment_bytes: 64 * 1024, // big enough that several records never roll
            ..LogConfig::default()
        };
        let mut log = open_mem(cfg);
        for i in 0..5u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap(); // the five records are acked-durable
        log.append(&rec(b"unsynced-tail")).unwrap(); // never synced
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();

        let mut log = Log::open(fs, ManualClock::new(), cfg).unwrap();
        // Exactly the five synced records survive; the unsynced record and the zero tail are gone.
        assert_eq!(
            log.next_offset(),
            Offset::new(5),
            "longest valid prefix = 5"
        );
        assert_eq!(log.durable_record_count(), 5);
        let records = read_back(log.filesystem(), 0);
        assert_eq!(records.len(), 5, "no spurious record from the zero region");
        for (i, r) in (0u8..5).zip(&records) {
            assert_eq!(r.payload, vec![i; 8]);
        }
        // The recovered writer resumes cleanly at offset 5.
        assert_eq!(log.append(&rec(b"after")).unwrap(), Offset::new(5));
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_preallocated_logical_extension_zero_tail_recovers_silently_with_no_loss_event() {
        // The PRODUCTION preallocation (`StdFile`) advances the active segment's logical length to
        // the roll size, so a crash — or even a clean kill — leaves header + records + a large
        // all-zero tail (here a multi-MiB one, the hazard case: the scan must stop at the first
        // zero word, never walk the span frame-by-frame, and never classify it as loss). Recovery
        // must recover exactly the records and truncate the never-written zero tail SILENTLY: no
        // loss event, no quarantine, no recovered_truncated_bytes — those zeros were never acked
        // data, and reporting a roll-size span on every boot would trip the I3 caps for nothing.
        // The in-memory backend models the reservation only, so the test writes the logical
        // extension out for real with the same set_len-up the production preallocate performs.
        let cfg = LogConfig {
            max_segment_bytes: 8 * 1024 * 1024,
            ..LogConfig::default()
        };
        let mut log = open_mem(cfg);
        for i in 0..3u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        let file = log.filesystem().open(&segment_file_name(0)).unwrap();
        let valid_end = file.len().unwrap();
        file.set_len(cfg.max_segment_bytes).unwrap();
        file.sync_all().unwrap();
        let fs = log.into_filesystem();

        let mut log = Log::open(fs, ManualClock::new(), cfg).unwrap();
        assert_eq!(log.next_offset(), Offset::new(3), "the records survive");
        assert!(
            log.loss_report().events.is_empty(),
            "an all-zero preallocated tail is never-written space, not reported loss"
        );
        assert_eq!(
            log.recovered_truncated_bytes(),
            0,
            "no data byte was discarded"
        );
        assert_eq!(
            log.quarantined_bytes(),
            0,
            "never-written zeros are not forensic material"
        );
        assert_eq!(
            log.filesystem()
                .open(&segment_file_name(0))
                .unwrap()
                .len()
                .unwrap(),
            valid_end,
            "recovery truncated the unwritten extension back to the durable prefix"
        );
        // The resumed writer appends cleanly at the next offset.
        assert_eq!(log.append(&rec(b"after")).unwrap(), Offset::new(3));
    }

    #[test]
    fn a_torn_tail_inside_a_preallocated_extension_is_reported_bounded_to_its_written_span() {
        // Only a PROVABLY all-zero tail is silent. Any non-zero byte after the valid prefix means
        // real written bytes are being discarded, so the skip-and-report path runs, BOUNDED at one
        // past the tail's last non-zero byte, never at the extended file length: the loss event,
        // `recovered_truncated_bytes`, and the quarantined forensic blob all cover exactly the
        // written garbage bytes, not the ~64 KiB extension of never-written zeros behind them.
        // (Unbounded, one torn byte would quarantine a near-all-zero roll-size blob, four such
        // boots would evict every genuine forensic blob under the default 256 MiB store cap, and
        // the boot would fail outright on the I3 per-event cap for any `max_segment_bytes` above
        // 64 MiB.) No record is as short as 40 bytes, so that many are an unfinished write, which is
        // no data loss and not worth a forensic copy.
        for (garbage, reason, quarantined) in [
            (3, ReasonCode::TornTail, 0),
            (40, ReasonCode::TornTail, 0),
            (50, ReasonCode::CorruptRecordHeader, 50),
        ] {
            let cfg = LogConfig {
                max_segment_bytes: 64 * 1024,
                ..LogConfig::default()
            };
            let mut log = open_mem(cfg);
            log.append(&rec(b"durable")).unwrap();
            log.sync().unwrap();
            let file = log.filesystem().open(&segment_file_name(0)).unwrap();
            let valid_end = file.len().unwrap();
            // Garbage (not a valid frame magic) directly after the prefix, then the zero extension.
            file.write_all_at(&vec![0xAB; garbage], valid_end).unwrap();
            file.set_len(cfg.max_segment_bytes).unwrap();
            file.sync_all().unwrap();
            let fs = log.into_filesystem();

            let log = Log::open(fs, ManualClock::new(), cfg).unwrap();
            assert_eq!(
                log.next_offset(),
                Offset::new(1),
                "the durable record survives"
            );
            let garbage = garbage as u64;
            let expected = LossEvent::span(0, valid_end, valid_end + garbage, 1, reason);
            assert_eq!(
                log.loss_report().events,
                [expected],
                "the span is the written bytes, not the extension"
            );
            assert_eq!(log.recovered_truncated_bytes(), garbage);
            assert_eq!(
                log.quarantined_bytes(),
                quarantined,
                "the forensic blob is the real span: bytes, not the roll size"
            );
            assert_eq!(
                log.filesystem()
                    .open(&segment_file_name(0))
                    .unwrap()
                    .len()
                    .unwrap(),
                valid_end,
                "truncated back to the valid prefix"
            );
        }
    }

    /// Reserved space behind the damaged end of a log is no part of the loss. Here it is more than a single loss
    /// may be, so the log could not be opened any more.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn reserved_space_does_not_count_as_lost() {
        let max_segment_bytes = 2 * LossReport::PER_EVENT_BYTE_CAP;
        let config = LogConfig {
            max_segment_bytes,
            ..LogConfig::default()
        };
        let cases: [(&[u8], _); 2] = [
            (&[0xab], ReasonCode::TornTail),
            (&[0xff; 100], ReasonCode::CorruptRecordHeader),
        ];
        for (tail, reason) in cases {
            let mut log = open_mem(config);
            log.append(&rec(b"durable")).unwrap();
            log.sync().unwrap();
            let fs = log.into_filesystem();
            let file = fs.open(&segment_file_name(0)).unwrap();
            let start = file.len().unwrap();
            file.write_all_at(tail, start).unwrap();
            file.set_len(max_segment_bytes).unwrap();

            let log = Log::open(fs.clone(), ManualClock::new(), config).unwrap();
            let len = tail.len() as u64;
            let events = &log.loss_report().events;
            assert_eq!(
                events[..],
                [LossEvent::span(0, start, start + len, 1, reason)]
            );
            assert_eq!(log.recovered_truncated_bytes(), len);
            assert_eq!(log.quarantined_bytes() > 0, reason.is_data_loss());
            assert_eq!(read_back(&fs, 0).len(), 1);
            drop(log);
            let log = Log::open(fs, ManualClock::new(), config).unwrap();
            assert!(log.loss_report().is_empty());
        }
    }

    #[test]
    fn a_roll_seals_an_extended_active_segment_down_to_its_footer_end() {
        // Footer discovery reads the END of the file. If the active segment carries a preallocated
        // logical extension when it rolls, `seal` must truncate the zero tail so the sealed image
        // ends exactly at the footer — otherwise the seal would be invisible (zeros where the
        // footer is expected) and a reopen would refuse the chain with UnsealedPredecessor.
        let cfg = LogConfig {
            max_segment_bytes: 256,
            ..LogConfig::default()
        };
        let mut log = open_mem(cfg);
        log.append(&rec(b"first")).unwrap();
        log.sync().unwrap();
        // Extend segment 0 as the production preallocate would have at create time.
        log.filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .set_len(cfg.max_segment_bytes * 4)
            .unwrap();
        // Append past the cap so the extended segment 0 is sealed by a roll.
        for _ in 0..16 {
            log.append(&rec(b"payload-payload")).unwrap();
            log.sync().unwrap();
        }
        assert!(log.active_segment_id() >= 1, "the workload rolled");
        let total = log.durable_record_count();
        let seg0 = log.filesystem().open(&segment_file_name(0)).unwrap();
        let len = seg0.len().unwrap();
        assert!(
            len < cfg.max_segment_bytes * 4,
            "the extension was truncated at seal"
        );
        let scan = SegmentReader::open(seg0).unwrap().scan().unwrap();
        assert!(
            scan.footer.is_some(),
            "the footer is discoverable at the file end"
        );
        assert_eq!(
            scan.valid_end + SEGMENT_FOOTER_LEN as u64,
            len,
            "the sealed image ends exactly at the footer"
        );
        // A reopen recovers the sealed predecessor + the rest of the chain with no loss.
        let fs = log.into_filesystem();
        let log = Log::open(fs, ManualClock::new(), cfg).unwrap();
        assert_eq!(log.durable_record_count(), total);
        assert!(log.loss_report().events.is_empty());
    }

    /// A file whose `preallocate` always errors (an unsupported FS),
    /// counting each failure so a test can prove the failing path was genuinely taken; every other
    /// op delegates to the inner file.
    struct FailPreallocFile<G> {
        inner: G,
        fails: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl<G: RandomAccessFile> RandomAccessFile for FailPreallocFile<G> {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
            self.inner.read_at(buf, offset)
        }
        fn write_all_at(&self, buf: &[u8], offset: u64) -> std::io::Result<()> {
            self.inner.write_all_at(buf, offset)
        }
        fn sync_data(&self) -> std::io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> std::io::Result<()> {
            self.inner.sync_all()
        }
        fn len(&self) -> std::io::Result<u64> {
            self.inner.len()
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }
        fn preallocate(&self, _len: u64) -> std::io::Result<crate::io::Reservation> {
            self.fails.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(std::io::Error::other("preallocate unsupported on this fs"))
        }
    }

    /// A filesystem that hands out [`FailPreallocFile`]s, so every segment's preallocate fails.
    struct FailPreallocFs {
        inner: InMemoryFs,
        fails: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl Filesystem for FailPreallocFs {
        type File = FailPreallocFile<<InMemoryFs as Filesystem>::File>;
        fn open(&self, name: &str) -> std::io::Result<Self::File> {
            Ok(FailPreallocFile {
                inner: self.inner.open(name)?,
                fails: std::sync::Arc::clone(&self.fails),
            })
        }
        fn create_new(&self, name: &str) -> std::io::Result<Self::File> {
            Ok(FailPreallocFile {
                inner: self.inner.create_new(name)?,
                fails: std::sync::Arc::clone(&self.fails),
            })
        }
        fn remove(&self, name: &str) -> std::io::Result<()> {
            self.inner.remove(name)
        }
        fn list(&self) -> std::io::Result<Vec<String>> {
            self.inner.list()
        }
        fn exists(&self, name: &str) -> std::io::Result<bool> {
            self.inner.exists(name)
        }
        fn sync_dir(&self) -> std::io::Result<()> {
            self.inner.sync_dir()
        }
        fn subdir(&self, name: &str) -> std::io::Result<Self> {
            Ok(FailPreallocFs {
                inner: self.inner.subdir(name)?,
                fails: std::sync::Arc::clone(&self.fails),
            })
        }
        fn subdir_exists(&self, name: &str) -> std::io::Result<bool> {
            self.inner.subdir_exists(name)
        }
        fn list_subdirs(&self) -> std::io::Result<Vec<String>> {
            self.inner.list_subdirs()
        }
    }

    #[test]
    fn a_preallocate_failure_is_non_fatal_and_the_broker_still_starts_and_appends() {
        // A filesystem need not be able to reserve space: one whose `preallocate` ALWAYS
        // errors must NOT prevent the broker from opening or appending. The writer ignores the
        // error, and the records take their space when they are written. `FailPreallocFs` fails (and
        // counts) every segment's preallocate, so the test proves the failing path was genuinely taken
        // (no false pass) AND the broker still opens, rolls, and appends.
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;

        let fails = Arc::new(AtomicU64::new(0));
        let fs = FailPreallocFs {
            inner: InMemoryFs::new(),
            fails: Arc::clone(&fails),
        };
        // A small cap so the workload rolls (each roll re-attempts the failing preallocate).
        let cfg = LogConfig {
            max_segment_bytes: 256,
            ..LogConfig::default()
        };
        let mut log = Log::open(fs, ManualClock::new(), cfg)
            .expect("the broker opens even though every preallocate fails");
        // It appends, rolls, and the records are durable: grow-on-append fallback works end to end.
        for _ in 0..16 {
            log.append(&rec(b"payload-payload")).unwrap();
            log.sync().unwrap();
        }
        assert!(
            log.active_segment_id() >= 1,
            "the workload rolled despite failing preallocate"
        );
        assert!(
            fails.load(Ordering::SeqCst) > log.active_segment_id(),
            "every segment has tried it"
        );
        assert_eq!(
            read_back(log.filesystem(), 0)[0].payload.as_ref(),
            b"payload-payload"
        );
    }

    #[test]
    fn an_oversized_record_is_written_rather_than_rolling_forever() {
        // A record larger than the cap is written to its own (empty) segment instead of
        // triggering an endless roll.
        let mut log = open_mem(LogConfig {
            max_segment_bytes: 80,
            max_total_bytes: 0,
            ..LogConfig::default()
        });
        let big = vec![0xab; 4096];
        assert_eq!(log.append(&rec(&big)).unwrap(), Offset::new(0));
        log.sync().unwrap();
        // The next append rolls (the segment is now well past the cap).
        assert_eq!(log.append(&rec(b"small")).unwrap(), Offset::new(1));
        assert_eq!(log.active_segment_id(), 1);
    }

    // The durable RECORD bytes one `rec(payload)` append adds to the log: the framed record
    // size, measured against the running total so the cap tests never hardcode the codec's
    // frame overhead.
    fn record_bytes(payload: &[u8]) -> u64 {
        let mut log = open_mem(LogConfig::default());
        let before = log.durable_record_bytes();
        log.append(&rec(payload)).unwrap();
        log.durable_record_bytes() - before
    }

    #[test]
    fn unlimited_total_cap_preserves_unlimited_behavior() {
        // max_total_bytes == 0 is the default: the cap is OFF and many records append freely,
        // exactly as before this feature. This pins the no-regression requirement.
        let mut log = open_mem(LogConfig::default());
        assert_eq!(log.config.max_total_bytes, 0, "default is unlimited");
        for i in 0..200u32 {
            let payload = i.to_le_bytes();
            assert_eq!(
                log.append(&rec(&payload)).unwrap(),
                Offset::new(u64::from(i))
            );
        }
        log.sync().unwrap();
        assert_eq!(log.flushed_offset(), Offset::new(200));
    }

    #[test]
    fn durable_record_bytes_counts_records_across_a_roll() {
        // The running total equals exactly the sum of the framed record bytes, both within one
        // segment and across a roll (sealed predecessors plus the active segment), never the
        // segment headers or footers. This is the quantity the cap is measured against.
        let one = record_bytes(b"payload-xyz");
        let mut log = open_mem(small_config());
        let mut appended = 0u64;
        for i in 0..12u8 {
            log.append(&rec(&[i; 11])).unwrap();
            appended += 1;
            assert_eq!(
                log.durable_record_bytes(),
                appended * one,
                "total tracks each appended record (i={i})"
            );
        }
        assert!(log.active_segment_id() >= 1, "should have rolled");
        // After a reopen the running total is reconstructed to the same value (recovery sums
        // durable_bytes), so the cap is enforced consistently across a restart.
        log.sync().unwrap();
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.durable_record_bytes(), 12 * one);
    }

    #[test]
    fn write_amp_counters_track_logical_physical_and_imply_the_ratio() {
        // The write-amplification counters (#118): a known produce yields a known logical (the user
        // payload) and a known physical (the framed record plus the segment header). The frame is
        // larger than the payload (header + trailer + length fields), so physical > logical, i.e. the
        // amplification ratio is greater than 1. A test that pins the EXACT relationship fails if the
        // accounting regresses.
        let payload = b"payload-xyz"; // 11 bytes
        let frame = record_bytes(payload); // the exact framed length (header + body + trailer)
        let mut log = open_mem(LogConfig::default());
        // A fresh log has already charged its FIRST segment header to physical, nothing to logical.
        assert_eq!(
            log.logical_bytes_written(),
            0,
            "no logical bytes before any append"
        );
        assert_eq!(
            log.physical_bytes_written(),
            SEGMENT_HEADER_LEN as u64,
            "the first segment header is the only physical write before any append"
        );
        // Append three known records (no roll: the default segment cap is far larger).
        for _ in 0..3 {
            log.append(&rec(payload)).unwrap();
        }
        assert_eq!(
            log.logical_bytes_written(),
            3 * payload.len() as u64,
            "logical is exactly the sum of the user payloads"
        );
        assert_eq!(
            log.physical_bytes_written(),
            SEGMENT_HEADER_LEN as u64 + 3 * frame,
            "physical is the segment header plus the three framed records"
        );
        // The physical-minus-the-header equals the durable record bytes (the framed records), the
        // independent quantity the byte cap is measured against: a cross-check on the accounting.
        assert_eq!(
            log.physical_bytes_written() - SEGMENT_HEADER_LEN as u64,
            log.durable_record_bytes(),
            "physical minus the header equals the framed record bytes"
        );
        // Each frame is strictly larger than its payload, so the amplification ratio exceeds 1.
        assert!(
            log.physical_bytes_written() > log.logical_bytes_written(),
            "physical {} should exceed logical {} (amplification > 1)",
            log.physical_bytes_written(),
            log.logical_bytes_written()
        );
    }

    #[test]
    fn resident_estimate_adds_segment_framing_to_the_record_region_and_tracks_reaps() {
        // The honest resident estimate (#493): record region + every live segment's 64-byte header
        // + every SEALED segment's 32-byte footer (the active segment has no footer yet). Unlike
        // the byte cap (record region only) it counts the framing an operator's disk budget pays
        // for, and unlike `physical_bytes_written` (monotonic write-amp) it FALLS as retention
        // reaps segments — which is exactly why the cap basis stays the reap-tracked record region.

        // One segment, three records, no roll: estimate = record region + ONE header, no footer
        // (the lone segment is the active one).
        let payload = b"payload-xyz";
        let frame = record_bytes(payload);
        let mut log = open_mem(LogConfig::default());
        for _ in 0..3 {
            log.append(&rec(payload)).unwrap();
        }
        assert_eq!(
            log.segment_count(),
            1,
            "no roll under the default segment cap"
        );
        assert_eq!(
            log.resident_bytes_estimate(),
            log.durable_record_bytes() + SEGMENT_HEADER_LEN as u64,
            "single active segment: record region + one header, no footer"
        );
        assert_eq!(
            log.resident_bytes_estimate(),
            3 * frame + SEGMENT_HEADER_LEN as u64,
            "exact framed value"
        );
        // The estimate is strictly above the cap basis: that gap is the honesty fix.
        assert!(log.resident_bytes_estimate() > log.durable_record_bytes());

        // Roll several segments, then confirm the per-segment overhead is exactly
        // segments*header + (segments-1)*footer on top of the live record region.
        let mut log = open_mem(small_config());
        for i in 0..12u8 {
            log.append(&rec(&[i; 11])).unwrap();
        }
        let segs = log.segment_count() as u64;
        assert!(segs >= 2, "should have rolled to multiple segments");
        let expected = log.durable_record_bytes()
            + segs * SEGMENT_HEADER_LEN as u64
            + (segs - 1) * SEGMENT_FOOTER_LEN as u64;
        assert_eq!(
            log.resident_bytes_estimate(),
            expected,
            "estimate = record region + per-segment header/footer framing"
        );

        // After a size reap deletes old sealed segments, the estimate DROPS (record region AND
        // segment-framing terms both fall), proving it is live/reap-tracking, not monotonic.
        let before = log.resident_bytes_estimate();
        let before_segs = log.segment_count();
        // Protect nothing (all consumers past the head): the reaper is free to drop sealed segments
        // down to the byte bound. A tiny bound forces several reaps.
        let outcome = log.reap_to_size(frame, u64::MAX).unwrap();
        assert!(outcome.segments_reaped > 0, "the reap dropped segments");
        assert!(
            log.segment_count() < before_segs,
            "segment count fell after the reap"
        );
        assert!(
            log.resident_bytes_estimate() < before,
            "the resident estimate FELL after the reap (it is live, not a monotonic write-amp meter)"
        );
        // The estimate stays exactly the record region plus the surviving segments' framing.
        let segs_after = log.segment_count() as u64;
        assert_eq!(
            log.resident_bytes_estimate(),
            log.durable_record_bytes()
                + segs_after * SEGMENT_HEADER_LEN as u64
                + segs_after.saturating_sub(1) * SEGMENT_FOOTER_LEN as u64,
        );
    }

    #[test]
    fn the_daily_write_budget_sheds_when_today_exceeds_it() {
        // The opt-in daily physical write budget (#118): once today's physical writes reach the
        // budget, the next produce is shed with the distinct, FINAL DailyWriteBudgetExceeded (a clean
        // pre-write drop-new reject, NOT the byte-cap AtCapacity) and the shed counter ticks;
        // durability is never weakened (nothing is written). The first write of the day always goes
        // through (the at-or-over check requires a non-zero meter), so the broker always makes daily
        // progress. A budget just above one record's physical cost lets one record through, then sheds.
        let frame = record_bytes(b"abc");
        // Budget = the first segment header + one frame: after the first record the meter equals the
        // budget exactly, so the at-or-over check sheds the SECOND record. The first record is still
        // admitted (when it is checked the meter is only the header, below the budget).
        let budget = SEGMENT_HEADER_LEN as u64 + frame;
        let config = LogConfig {
            daily_physical_write_budget_bytes: budget,
            ..LogConfig::default()
        };
        let mut log = open_mem(config);
        // The first produce is admitted (the meter was below the budget when checked).
        log.append(&rec(b"abc")).unwrap();
        assert_eq!(log.daily_budget_sheds(), 0, "the first record is admitted");
        assert!(
            log.physical_bytes_written_today() >= budget,
            "after the first record today's physical writes reach the budget"
        );
        // The second produce is shed: at-or-over the budget, non-fatal, nothing written.
        let before_bytes = log.physical_bytes_written();
        let err = log.append(&rec(b"def")).unwrap_err();
        assert!(
            err.is_daily_write_budget_exceeded(),
            "an over-budget produce sheds with the distinct, final DailyWriteBudgetExceeded, got {err:?}"
        );
        assert!(
            !err.is_at_capacity(),
            "the budget shed is NOT the byte-cap AtCapacity (a reap can never relieve it), got {err:?}"
        );
        assert_eq!(
            log.daily_budget_sheds(),
            1,
            "the over-budget shed is counted"
        );
        assert_eq!(
            log.physical_bytes_written(),
            before_bytes,
            "the shed produce wrote nothing (durability is never weakened)"
        );
        // The writer is NOT frozen: a budget shed is non-fatal, so the log stays usable.
        assert!(
            log.flushed_offset().get() <= 1,
            "only the first record is durable after sync"
        );
    }

    #[test]
    fn the_daily_write_budget_resets_at_the_utc_day_boundary() {
        // The daily meter resets at the UTC day boundary on the clock seam (#118), so the budget
        // refreshes each day with no background timer. Drive the clock past midnight and the next
        // produce is admitted again even though yesterday hit the budget.
        let frame = record_bytes(b"abc");
        let budget = SEGMENT_HEADER_LEN as u64 + frame;
        let config = LogConfig {
            daily_physical_write_budget_bytes: budget,
            ..LogConfig::default()
        };
        // A shared ManualClock so the test can advance wall time across a UTC day boundary.
        let clock = std::sync::Arc::new(ManualClock::at_unix_millis(0));
        let mut log = Log::open(InMemoryFs::new(), std::sync::Arc::clone(&clock), config).unwrap();
        // Day 0: first record admitted, second shed.
        log.append(&rec(b"abc")).unwrap();
        assert!(
            log.append(&rec(b"def")).is_err(),
            "day 0 is over budget after one record"
        );
        assert_eq!(log.daily_budget_sheds(), 1);
        // Advance the wall clock to the next UTC day (86_400_000 ms): the meter rolls over, so the
        // first produce of the new day is admitted again.
        clock.set_unix_millis(24 * 60 * 60 * 1000);
        log.append(&rec(b"ghi")).unwrap();
        assert_eq!(
            log.physical_bytes_written_today(),
            frame,
            "the new day's meter starts fresh at one frame (the header was charged on day 0)"
        );
        assert_eq!(
            log.daily_budget_sheds(),
            1,
            "no new shed on the fresh day's first record"
        );
    }

    #[test]
    fn at_capacity_rejects_the_produce_writes_nothing_and_is_not_fatal() {
        // A cap that holds exactly two records: the third produce is at-or-over the cap and is
        // rejected with the non-fatal AtCapacity, nothing is written, and no offset/seq moves.
        let one = record_bytes(b"abc");
        let cap = 2 * one;
        let mut log = open_mem(LogConfig::default().with_max_total_bytes(cap));
        assert_eq!(log.append(&rec(b"abc")).unwrap(), Offset::new(0));
        assert_eq!(log.append(&rec(b"abc")).unwrap(), Offset::new(1));
        log.sync().unwrap();
        // The log is now AT the cap (2 records == cap), so the next produce is rejected.
        assert_eq!(log.durable_record_bytes(), cap);
        let next_offset = log.next_offset();
        let next_seq = log.next_seq();
        let err = log.append(&rec(b"abc")).unwrap_err();
        assert!(
            matches!(err, StorageError::AtCapacity { durable_bytes, cap: c } if durable_bytes == cap && c == cap),
            "got {err:?}"
        );
        // The rejection is NOT a fatal freeze: the writer stays live and reads keep serving.
        assert!(err.is_at_capacity(), "AtCapacity reports itself");
        assert!(log.is_writable(), "the shed does not freeze the writer");
        // Nothing advanced: no offset, no sequence, the durable head unchanged.
        assert_eq!(log.next_offset(), next_offset);
        assert_eq!(log.next_seq(), next_seq);
        assert_eq!(log.flushed_offset(), Offset::new(2));

        // Reopen and confirm the rejected record is absent (only the two durable records), so
        // nothing leaked to disk under a reserved id.
        log.sync().unwrap();
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        assert_eq!(
            reopened.flushed_offset(),
            Offset::new(2),
            "rejected record absent"
        );
        assert_eq!(reopened.next_offset(), Offset::new(2));
        let records = reopened.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len(), 2);
    }

    #[test]
    fn appends_under_the_cap_succeed_then_the_writer_stays_live_for_more() {
        // Under the cap every produce succeeds; once over, the writer is not frozen, so a later
        // produce (modeling space freed by retention, simulated here by raising the cap on a
        // fresh handle) succeeds again.
        let one = record_bytes(b"z");
        let cap = 3 * one;
        let mut log = open_mem(LogConfig::default().with_max_total_bytes(cap));
        for i in 0..3u8 {
            assert!(
                log.append(&rec(&[i])).is_ok(),
                "under-cap append {i} succeeds"
            );
        }
        log.sync().unwrap();
        // At the cap: rejected, writer still live.
        assert!(matches!(
            log.append(&rec(b"x")),
            Err(StorageError::AtCapacity { .. })
        ));
        assert!(log.is_writable());
        // The writer never froze: sync still works and a subsequent at-cap produce is still a
        // shed (not a WriterFrozen), proving the shed is repeatable and non-terminal.
        log.sync().unwrap();
        assert!(matches!(
            log.append(&rec(b"y")),
            Err(StorageError::AtCapacity { .. })
        ));
    }

    #[test]
    fn an_oversized_first_record_on_an_empty_log_is_always_written() {
        // The cap is far smaller than a single record, yet the FIRST record on an empty log is
        // still written (the empty-log exception), so an oversized first record is not wedged
        // out. The second produce, now over the cap, is rejected.
        let mut log = open_mem(LogConfig::default().with_max_total_bytes(8));
        let big = vec![0xcd; 4096];
        assert_eq!(
            log.append(&rec(&big)).unwrap(),
            Offset::new(0),
            "the first record is written despite exceeding the tiny cap"
        );
        log.sync().unwrap();
        assert!(
            log.durable_record_bytes() > 8,
            "the log is now over the cap"
        );
        // The log is no longer empty, so the next produce is rejected.
        assert!(matches!(
            log.append(&rec(b"more")),
            Err(StorageError::AtCapacity { .. })
        ));
    }

    #[test]
    fn rejects_a_segment_with_a_sequence_gap() {
        let fs = InMemoryFs::new();
        let file = fs.create_new(&segment_file_name(0)).unwrap();
        let mut w = SegmentWriter::create(file, header_at(0, 0)).unwrap();
        w.append(&view(0, b"a")).unwrap();
        w.append(&view(5, b"b")).unwrap();
        w.sync().unwrap();
        drop(w);
        let err = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap_err();
        assert!(matches!(
            err,
            StorageError::RecoveredSequenceMismatch {
                index: 1,
                expected: 1,
                found: 5
            }
        ));
    }

    /// A compacted segment does not have all records. It must never be taken for an ordinary one, because then
    /// those behind the first gap would count as damaged.
    #[test]
    fn only_an_ordinary_segment_tells_where_it_starts_without_its_header() {
        let mut log = open_mem(small_config());
        for i in 0..20u8 {
            let key = [i % 3];
            let record = Append {
                key: &key,
                ..rec(b"payload of 20 bytes.")
            };
            log.append(&record).unwrap();
        }
        log.sync().unwrap();
        let config = crate::compaction::CompactionConfig::enabled();
        let compacted = log.maybe_compact(&config).unwrap().compacted_segment_id;
        assert!(compacted.is_some());
        for i in 20..40 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        let ids: Vec<u64> = log.segments.iter().map(|slot| slot.id).collect();
        for slot in &log.segments {
            let expected = (Some(slot.id) != compacted).then_some(slot.base_offset);
            let start = Log::<_, ManualClock>::start_without_header(&log.fs, &ids, slot.id);
            assert_eq!(start.unwrap(), expected, "segment {}", slot.id);
        }
    }

    #[test]
    fn rejects_a_predecessor_segment_that_a_newer_version_has_written() {
        // It must fail recovery, not be discovered only when a reader later reaches it.
        let mut log = open_mem(small_config());
        for i in 0..7u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 1);
        let f = log.filesystem().open(&segment_file_name(0)).unwrap();
        let mut bytes = f.snapshot();
        bytes[segment_header_offsets::VERSION] = 3;
        let crc = segment_header_offsets::HEADER_CRC;
        let checksum = crc32c::crc32c(&bytes[..crc]).to_le_bytes();
        bytes[crc..crc + 4].copy_from_slice(&checksum);
        f.set_len(0).unwrap();
        f.write_all_at(&bytes, 0).unwrap();
        f.sync_data().unwrap();
        let fs = log.into_filesystem();

        let err = Log::open(fs, ManualClock::new(), small_config()).unwrap_err();
        assert!(matches!(
            err,
            StorageError::SegmentHeader {
                segment_id: 0,
                error: SegmentError::UnsupportedVersion(3)
            }
        ));
    }

    #[test]
    fn parallel_recovery_scan_is_deterministic_and_byte_identical_across_many_segments() {
        // #817/#821: recovery fans the per-segment scan+CRC across a bounded worker set, then folds
        // the chain deterministically in id order. Build a log with FAR more sealed segments than
        // the worker cap, so the parallel map actually fans out and its work-stealing completion
        // order is exercised, then assert every reopen recovers the identical chain (offsets,
        // sequence, record count, active id) AND leaves a byte-for-byte identical on-disk image.
        let cfg = LogConfig {
            max_segment_bytes: 256,
            max_total_bytes: 0,
            ..LogConfig::default()
        };
        // The whole durable directory image, as a sorted (name, bytes) list, so two recoveries can
        // be compared byte-for-byte.
        let dir_image = |fs: &InMemoryFs| -> Vec<(String, Vec<u8>)> {
            let mut names = fs.list().unwrap();
            names.sort();
            names
                .into_iter()
                .map(|n| {
                    let bytes = fs.open(&n).unwrap().snapshot();
                    (n, bytes)
                })
                .collect()
        };

        let fs = InMemoryFs::new();
        let mut log = Log::open(fs.clone(), ManualClock::new(), cfg).unwrap();
        // Roll well past the worker cap (RECOVERY_SCAN_MAX_WORKERS = 8): keep appending until the
        // active segment id is at least 30, i.e. ~30 sealed predecessors plus the active one.
        let mut appended = 0u64;
        while log.active_segment_id() < 30 {
            log.append(&rec(&[0xab; 40])).unwrap();
            appended += 1;
        }
        log.sync().unwrap();
        let expected_next_offset = log.next_offset();
        let expected_next_seq = log.next_seq();
        let expected_count = log.durable_record_count();
        let expected_active = log.active_segment_id();
        assert_eq!(expected_next_offset, Offset::new(appended));
        assert!(expected_active >= 30, "the log rolled into many segments");
        drop(log);

        let image0 = dir_image(&fs);
        // Every reopen re-runs the parallel scan; the recovered chain and the resulting on-disk
        // image must be identical across repeated recoveries, proving the reassembly is order-
        // independent and deterministic.
        for _ in 0..5 {
            let log = Log::open(fs.clone(), ManualClock::new(), cfg).unwrap();
            assert_eq!(log.next_offset(), expected_next_offset);
            assert_eq!(log.next_seq(), expected_next_seq);
            assert_eq!(log.durable_record_count(), expected_count);
            assert_eq!(log.active_segment_id(), expected_active);
            assert_eq!(log.segment_count() as u64, expected_active + 1);
            drop(log);
            assert_eq!(
                dir_image(&fs),
                image0,
                "a reopen must leave the on-disk image byte-for-byte identical"
            );
        }
    }

    #[test]
    fn rejects_a_segment_chain_with_a_base_gap() {
        // seg0: two records, sealed, base 0.
        let fs = InMemoryFs::new();
        let f0 = fs.create_new(&segment_file_name(0)).unwrap();
        let mut w0 = SegmentWriter::create(f0, header_at(0, 0)).unwrap();
        w0.append(&view(0, b"a")).unwrap();
        w0.append(&view(1, b"b")).unwrap();
        w0.seal().unwrap();
        // seg1: base 999 instead of the expected 2.
        let f1 = fs.create_new(&segment_file_name(1)).unwrap();
        let mut w1 = SegmentWriter::create(f1, header_at(1, 999)).unwrap();
        w1.append(&view(999, b"c")).unwrap();
        w1.sync().unwrap();
        drop(w1);

        let err = Log::open(fs, ManualClock::new(), small_config()).unwrap_err();
        assert!(matches!(
            err,
            StorageError::SegmentChainBroken {
                segment_id: 1,
                expected_base_offset: 2,
                found_base_offset: 999,
                ..
            }
        ));
    }

    #[test]
    fn restores_a_lost_footer_only_if_the_next_segment_fits() {
        // Segment 0 has one record and no footer. The next one must be there and start right behind it.
        let open = |id: u64, base: u64| {
            let fs = InMemoryFs::new();
            for (id, base) in [(0, 0), (id, base)] {
                let file = fs.create_new(&segment_file_name(id)).unwrap();
                let mut writer = SegmentWriter::create(file, header_at(id, base)).unwrap();
                writer.append(&view(base, b"a")).unwrap();
                writer.sync().unwrap();
            }
            let config = small_config().with_damaged_segments(DamagedSegments::Accept);
            let opened = Log::open(fs.clone(), ManualClock::new(), config);
            let file = fs.open(&segment_file_name(0)).unwrap();
            let footer = SegmentReader::open(file).unwrap().scan().unwrap().footer;
            (opened, footer)
        };

        let (log, footer) = open(1, 1);
        assert_eq!(log.unwrap().next_offset(), Offset::new(2));
        assert_eq!(footer.unwrap().record_count, 1);
        for (id, base) in [(2, 1), (1, 0)] {
            let (error, footer) = open(id, base);
            assert!(matches!(
                error.unwrap_err(),
                StorageError::UnsealedPredecessor { segment_id: 0 }
            ));
            assert_eq!(footer, None, "a refusal must not change anything");
        }
    }

    /// A disk may write a block to the wrong place. The record in it is intact, but not the one that belongs there.
    #[test]
    fn a_record_in_the_place_of_another_one_is_damaged() {
        let fs = InMemoryFs::new();
        let file = fs.create_new(&segment_file_name(0)).unwrap();
        let mut writer = SegmentWriter::create(file, header_at(0, 0)).unwrap();
        for seq in 0..3 {
            writer.append(&view(seq, b"a")).unwrap();
        }
        writer.seal().unwrap();
        let file = fs.open(&segment_file_name(0)).unwrap();
        let mut record = vec![0; usize::try_from(file.len().unwrap() - 64 - 32).unwrap() / 3];
        file.read_exact_at(&mut record, 64).unwrap();
        file.write_all_at(&record, 64 + record.len() as u64)
            .unwrap();
        let file = fs.create_new(&segment_file_name(1)).unwrap();
        let mut writer = SegmentWriter::create(file, header_at(1, 3)).unwrap();
        writer.sync().unwrap();

        let config = small_config();
        let error = Log::open(fs.clone(), ManualClock::new(), config).unwrap_err();
        let StorageError::Damaged(range) = error else {
            panic!("{error}");
        };
        assert_eq!((range.from, range.to), (1, 2));
        let config = config.with_damaged_segments(DamagedSegments::Accept);
        let log = Log::open(fs, ManualClock::new(), config).unwrap();
        assert_eq!(log.next_offset(), Offset::new(3));
        assert_eq!(log.loss_report().total_records_lost_estimate(), 1);
    }

    /// Damage does not explain why two segments do not fit each other. The records in between are in neither of
    /// them, so giving up the damaged ones must not cover that up.
    #[test]
    fn a_damaged_segment_that_does_not_fit_the_next_one_is_refused() {
        let open = |next_base: u64, setting: DamagedSegments| {
            let fs = InMemoryFs::new();
            let file = fs.create_new(&segment_file_name(0)).unwrap();
            let mut writer = SegmentWriter::create(file, header_at(0, 0)).unwrap();
            for seq in 0..3 {
                writer.append(&view(seq, b"a")).unwrap();
            }
            writer.seal().unwrap();
            // The last byte of the second record's payload, before its trailer of 8 bytes.
            let file = fs.open(&segment_file_name(0)).unwrap();
            let record = (file.len().unwrap() - 64 - 32) / 3;
            file.write_all_at(b"b", 64 + 2 * record - 9).unwrap();
            let file = fs.create_new(&segment_file_name(1)).unwrap();
            let mut writer = SegmentWriter::create(file, header_at(1, next_base)).unwrap();
            writer.sync().unwrap();
            let config = small_config().with_damaged_segments(setting);
            Log::open(fs, ManualClock::new(), config)
        };

        for setting in [DamagedSegments::Refuse, DamagedSegments::Accept] {
            for next_base in [2, 4] {
                let error = open(next_base, setting).unwrap_err();
                assert!(
                    matches!(error, StorageError::SegmentChainBroken { .. }),
                    "{error}"
                );
            }
        }
        let error = open(3, DamagedSegments::Refuse).unwrap_err();
        assert!(matches!(error, StorageError::Damaged(_)), "{error}");
        let log = open(3, DamagedSegments::Accept).unwrap();
        assert_eq!(log.next_offset(), Offset::new(3));
        assert_eq!(log.loss_report().total_records_lost_estimate(), 1);
    }

    #[test]
    fn recovery_resumes_an_empty_active_segment_after_a_completed_roll() {
        // Crash point (e): seg0 sealed, seg1 created (empty, base 2) and durable.
        let fs = InMemoryFs::new();
        let f0 = fs.create_new(&segment_file_name(0)).unwrap();
        let mut w0 = SegmentWriter::create(f0, header_at(0, 0)).unwrap();
        w0.append(&view(0, b"a")).unwrap();
        w0.append(&view(1, b"b")).unwrap();
        w0.seal().unwrap();
        let f1 = fs.create_new(&segment_file_name(1)).unwrap();
        let mut w1 = SegmentWriter::create(f1, header_at(1, 2)).unwrap();
        w1.sync().unwrap();
        drop(w1);

        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.active_segment_id(), 1);
        assert_eq!(log.next_offset(), Offset::new(2));
        assert_eq!(log.next_seq(), Seq::new(2));
        assert_eq!(log.append(&rec(b"c")).unwrap(), Offset::new(2));
    }

    /// If only the broker was killed, the system still has to write the newest messages. Consumers get them after the
    /// start, so that a power loss must not take them away any more.
    #[test]
    fn what_a_start_has_read_is_durable() {
        let mut compactions = 0;
        for records in 0..10u8 {
            for is_compacted in [false, true] {
                let fs = InMemoryFs::new();
                let open = || Log::open(fs.clone(), ManualClock::new(), small_config()).unwrap();
                let mut log = open();
                for number in 0..records {
                    log.append(&Append {
                        key: b"key",
                        ..rec(&[number])
                    })
                    .unwrap();
                }
                log.flush_no_sync().unwrap();
                if is_compacted {
                    let compacted = log.maybe_compact(&CompactionConfig::enabled()).unwrap();
                    compactions += u32::from(compacted.compacted_segment_id.is_some());
                }
                drop(log);

                let log = open();
                let start = log.earliest_offset();
                let messages = log.read_range(start, 100, None).unwrap();
                drop(log);
                fs.simulate_power_loss();
                let log = open();
                assert!(log.loss_report().is_empty());
                assert_eq!(log.next_offset().get(), u64::from(records));
                assert_eq!(log.read_range(start, 100, None).unwrap(), messages);
            }
        }
        assert!(compactions > 2, "{compactions}");
    }

    /// The broker can be killed when it has just created a segment. Until the directory is synced, a power loss takes
    /// the file away, whatever is written into it.
    #[test]
    fn a_segment_created_right_before_a_kill_does_not_vanish() {
        for syncs in 1..20 {
            let fs = InMemoryFs::new();
            let (faulty, control) = crate::fault::FaultFs::new(fs.clone());
            control.fail_sync_dir_after(syncs);
            let killed =
                Log::open(faulty, ManualClock::new(), small_config()).and_then(|mut log| {
                    for _ in 0..10 {
                        log.append(&rec(b"old"))?;
                        log.sync()?;
                    }
                    Ok(())
                });
            let mut log = Log::open(fs.clone(), ManualClock::new(), small_config()).unwrap();
            let newest = log.append(&rec(b"new")).unwrap();
            log.sync().unwrap();
            drop(log);
            fs.simulate_power_loss();
            let log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
            assert_eq!(log.next_offset().get(), newest.get() + 1, "{syncs}");
            if killed.is_ok() {
                assert!(syncs > 3, "only {syncs}");
                return;
            }
        }
        panic!("too many segments");
    }

    /// As soon as the older segments are deleted, only the header of the newest one says at which offset the log goes on. If the
    /// broker was killed right after it had written that, the system may still have to put it on the disk.
    #[test]
    fn a_header_written_right_before_a_kill_does_not_vanish() {
        let is_done = (0..200).any(|changes| {
            let fs = InMemoryFs::new();
            let (faulty, control) = crate::fault::FaultFs::new(fs.clone());
            let mut log = Log::open(faulty, ManualClock::new(), small_config()).unwrap();
            control.stop_after(control.change_count() + changes);
            let is_done = (0..10).all(|_| log.append(&rec(b"old")).is_ok() && log.sync().is_ok());
            drop(log);

            let mut log = Log::open(fs.clone(), ManualClock::new(), small_config()).unwrap();
            let next = log.next_offset();
            let bounds = RetentionBounds {
                max_bytes: 1,
                max_age_ms: 0,
                max_messages: 0,
            };
            log.reap(bounds, u64::MAX).unwrap();
            assert_eq!(log.segment_count(), 1);
            drop(log);
            fs.simulate_power_loss();
            let log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
            assert_eq!(log.next_offset(), next, "{changes}");
            is_done
        });
        assert!(is_done);
    }

    /// The last deletion before the start may not be durable yet. If the next one overtook it, a power loss could leave
    /// a hole in the log.
    #[test]
    fn the_first_deletion_after_a_start_waits_for_the_last_one_before_it() {
        for is_compacted in [false, true] {
            let mut log = open_mem(small_config());
            for number in 0..10u8 {
                log.append(&Append {
                    key: b"key",
                    ..rec(&[number])
                })
                .unwrap();
            }
            log.sync().unwrap();
            if is_compacted {
                let compacted = log.maybe_compact(&CompactionConfig::enabled()).unwrap();
                assert!(compacted.compacted_segment_id.is_some());
            }
            let (fs, control) = crate::fault::FaultFs::new(log.into_filesystem());
            control.set_fail_sync_dir(true);
            let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
            let segments = segment_ids(log.filesystem()).unwrap();
            assert!(segments.len() > 1);
            assert!(log.reap_oldest_forced().is_err());
            assert_eq!(segment_ids(log.filesystem()).unwrap(), segments);
            control.set_fail_sync_dir(false);
            assert!(log.reap_oldest_forced().unwrap().is_some());
            let left = segment_ids(log.filesystem()).unwrap();
            assert_eq!(left.len(), segments.len() - 1);
        }
    }

    /// Nobody may get messages that cannot be made durable.
    #[test]
    fn a_start_fails_if_the_newest_messages_cannot_be_made_durable() {
        let (fs, control) = crate::fault::FaultFs::new(InMemoryFs::new());
        let open = || Log::open(fs.clone(), ManualClock::new(), small_config());
        let mut log = open().unwrap();
        log.append(&rec(b"a")).unwrap();
        log.flush_no_sync().unwrap();
        drop(log);
        control.set_fail_sync(true);
        assert!(open().is_err());
        control.set_fail_sync(false);
        assert_eq!(open().unwrap().next_offset().get(), 1);
    }

    /// Some systems notice only at a sync that there is no space for what they have accepted, APFS and NFS for example.
    /// Consumers can still read the messages, and then there can be space again.
    #[test]
    fn a_start_does_not_need_space_for_the_newest_messages() {
        let memory = InMemoryFs::new();
        let (fs, disk) = LimitedFs::new(memory.clone(), 1 << 20);
        disk.set_reservation(crate::io::Reservation::Nothing);
        disk.set_found_by_sync(true);
        let open = || Log::open(fs.clone(), ManualClock::new(), LogConfig::default()).unwrap();
        let mut log = open();
        disk.set_claimed(Some(u64::MAX));
        disk.set_free(0);
        log.append(&rec(b"a")).unwrap();
        log.flush_no_sync().unwrap();
        drop(log);

        let events = logged(|| assert_eq!(open().next_offset().get(), 1));
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(events[0].contains("the disk is full"), "{events:?}");
        disk.set_free(1 << 20);
        let mut log = open();
        log.append(&rec(b"b")).unwrap();
        log.sync().unwrap();
        drop(log);
        memory.simulate_power_loss();
        assert_eq!(open().next_offset().get(), 2);
    }

    #[test]
    fn power_loss_after_a_roll_recovers_the_synced_prefix() {
        let mut log = open_mem(small_config());
        for i in 0..7u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 1, "should have rolled");
        log.append(&rec(b"lost")).unwrap(); // never synced
        log.filesystem().simulate_power_loss();
        let fs = log.into_filesystem();

        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.next_offset(), Offset::new(7));
        let total: usize = segment_ids(log.filesystem())
            .unwrap()
            .iter()
            .map(|id| read_back(log.filesystem(), *id).len())
            .sum();
        assert_eq!(total, 7);
        assert_eq!(log.append(&rec(b"after")).unwrap(), Offset::new(7));
    }

    #[test]
    fn a_transient_create_fault_at_a_roll_defers_and_resumes_the_writer() {
        use crate::fault::FaultFs;
        // #867: a momentary EMFILE / short ENOSPC failing `create_new` at a roll boundary must NOT
        // permanently freeze the writer. The roll's predecessor is already durably sealed, so the
        // create is DEFERRED (a non-fatal error) and retried on the next write, which succeeds once
        // the fault clears — instead of the old behaviour that killed write availability until restart.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();

        // Fill the first segment (syncing each record) until the next append would roll it.
        let mut durable = 0u64;
        while !log.active_segment_at_or_over_cap().unwrap() {
            assert_eq!(log.append(&rec(&[7u8; 20])).unwrap(), Offset::new(durable));
            log.sync().unwrap();
            durable += 1;
        }

        // Arm a one-shot transient create fault; the next append triggers a roll whose `create_new`
        // fails. The roll seals the predecessor (durable) and then DEFERS the create.
        control.fail_create_new(1);
        let err = log.append(&rec(&[8u8; 20])).unwrap_err();
        assert!(
            !matches!(err, StorageError::WriterFrozen),
            "a transient create fault must NOT freeze the writer: {err:?}"
        );
        assert!(matches!(err, StorageError::Io(_)), "got {err:?}");
        // The predecessor was durably sealed by the roll, so its records survive; the failed produce
        // consumed no offset (the reservation happens after the roll).
        assert_eq!(log.flushed_offset(), Offset::new(durable));

        // The fault has cleared: the NEXT append completes the deferred roll and succeeds, proving the
        // writer resumed rather than freezing until restart. The resumed produce takes the offset the
        // deferred one did not consume.
        assert_eq!(log.append(&rec(&[9u8; 20])).unwrap(), Offset::new(durable));
        log.sync().unwrap();
        assert_eq!(
            log.active_segment_id(),
            1,
            "the deferred roll completed to segment 1"
        );

        // Everything is durable across a reopen: the predecessor's records plus the resumed one.
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset(), Offset::new(durable + 1));
    }

    /// The new segment takes the place of the old one, and it takes another file for a moment to sync the directory.
    #[test]
    fn a_roll_without_a_free_file_is_put_off() {
        for free in 0..2 {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
            let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
            disk.set_max_open_files(disk.open_files() + free);
            let mut stored = 0u8;
            let mut refused = 0;
            for _ in 0..10 {
                match log.append(&rec(&[stored; 20])) {
                    Ok(offset) => {
                        assert_eq!(offset.get(), u64::from(stored));
                        log.sync().unwrap();
                        stored += 1;
                    }
                    Err(e) => {
                        assert!(e.is_too_many_files(), "{e}");
                        refused += 1;
                    }
                }
            }
            assert_eq!(refused > 0, free == 0, "{refused} records were refused");
            assert!(stored > 0);

            disk.set_max_open_files(usize::MAX);
            log.append(&rec(&[stored; 20])).unwrap();
            log.sync().unwrap();
            assert!(log.active_segment_id() > 0);
            let log = Log::open(log.into_filesystem(), ManualClock::new(), small_config()).unwrap();
            let records = log.read_range(Offset::ZERO, 100, None).unwrap();
            let payloads = records.iter().map(|record| record.payload[0]);
            assert!(payloads.eq(0..=stored));
        }
    }

    #[test]
    fn a_durability_barrier_fault_at_a_roll_freezes_the_writer() {
        use crate::fault::FaultFs;
        // #867: a TRANSIENT create fault defers, but a genuine DURABILITY-BARRIER fault — the new
        // segment's directory-publish fsync — is a real durability failure and must still FREEZE the
        // writer fail-stop, so a dead disk surfaces to health instead of being retried forever.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        while !log.active_segment_at_or_over_cap().unwrap() {
            log.append(&rec(&[7u8; 20])).unwrap();
            log.sync().unwrap();
        }
        // Fail the new segment's directory-publish fsync during the roll (the seal of the predecessor
        // fsyncs the FILE, not the directory, so it still succeeds — only the create's barrier fails).
        control.set_fail_sync_dir(true);
        let err = log.append(&rec(&[8u8; 20])).unwrap_err();
        assert!(
            matches!(err, StorageError::WriterFrozen),
            "a durability-barrier fault at a roll must freeze: {err:?}"
        );
        // The freeze is permanent even after the fault clears: further writes refuse, getters stay
        // sane (no panic).
        control.set_fail_sync_dir(false);
        assert!(matches!(
            log.append(&rec(b"x")),
            Err(StorageError::WriterFrozen)
        ));
        assert!(matches!(log.sync(), Err(StorageError::WriterFrozen)));
        let _ = log.next_offset();
        let _ = log.next_seq();
        let _ = log.active_segment_id();
    }

    #[test]
    fn a_roll_republishes_the_just_sealed_segment_to_the_off_actor_read_plane() {
        // #867 review finding 1: the roll must republish the #539 read plane AFTER installing the new
        // active segment, so the just-sealed predecessor is served lock-free off-actor rather than
        // forced through the actor. Build the plane FIRST (so the roll republishes it), roll, then
        // read a predecessor offset and assert it completes off-plane (no fallback).
        let mut log = open_mem(small_config());
        let _ = log.read_plane().unwrap(); // cache the plane so the next roll REPUBLISHES it
        let mut durable = 0u64;
        while log.active_segment_id() == 0 {
            log.append(&rec(&[7u8; 20])).unwrap();
            log.sync().unwrap();
            durable += 1;
        }
        assert!(log.active_segment_id() >= 1, "a roll happened");
        let plane = log.read_plane().unwrap();
        let read = plane.read_one(Offset::ZERO).unwrap();
        assert_eq!(
            read.records.len(),
            1,
            "the just-sealed predecessor's record is served"
        );
        assert!(
            read.fallback_from.is_none(),
            "the just-sealed segment is served off-actor, not via the through-actor fallback"
        );
        let _ = durable;
    }

    #[test]
    fn a_persistent_transient_create_fault_keeps_deferring_then_resumes() {
        use crate::fault::FaultFs;
        // #867 review finding 5: a transient create fault that persists across several writes must
        // keep DEFERRING (each write non-fatal, the writer never frozen and reported writable) and
        // then resume cleanly once the fault clears — no data lost, no offset skipped.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        let mut durable = 0u64;
        while !log.active_segment_at_or_over_cap().unwrap() {
            assert_eq!(log.append(&rec(&[7u8; 20])).unwrap(), Offset::new(durable));
            log.sync().unwrap();
            durable += 1;
        }
        // The next 3 create_new calls fail: the roll defers, and the next two writes RE-defer.
        control.fail_create_new(3);
        for attempt in 0..3 {
            let err = log.append(&rec(&[8u8; 20])).unwrap_err();
            assert!(
                !matches!(err, StorageError::WriterFrozen),
                "attempt {attempt} must not freeze: {err:?}"
            );
            assert!(
                log.is_writable(),
                "attempt {attempt}: a deferred roll is resumable, reported writable (#867 finding 2)"
            );
            assert_eq!(
                log.flushed_offset(),
                Offset::new(durable),
                "attempt {attempt}: no durable data lost while deferring"
            );
        }
        // The fault has cleared: the next write completes the roll at the un-consumed offset.
        assert_eq!(log.append(&rec(&[9u8; 20])).unwrap(), Offset::new(durable));
        log.sync().unwrap();
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset(), Offset::new(durable + 1));
    }

    #[test]
    fn a_deferred_roll_is_completed_by_a_later_sync() {
        use crate::fault::FaultFs;
        // #867 review finding 5: a deferred roll is completed by ANY write entry point, not just
        // append — here a `sync` finishes it via `ensure_writable`.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        let mut durable = 0u64;
        while !log.active_segment_at_or_over_cap().unwrap() {
            log.append(&rec(&[7u8; 20])).unwrap();
            log.sync().unwrap();
            durable += 1;
        }
        control.fail_create_new(1);
        let err = log.append(&rec(&[8u8; 20])).unwrap_err();
        assert!(!matches!(err, StorageError::WriterFrozen), "got {err:?}");
        // A `sync` (not an append) completes the deferred roll; the fault has already cleared.
        log.sync().unwrap();
        assert!(log.is_writable(), "the roll completed, the writer is live");
        assert_eq!(log.append(&rec(&[9u8; 20])).unwrap(), Offset::new(durable));
    }

    #[test]
    fn many_segments_hold_every_record_in_global_offset_order() {
        let mut log = open_mem(small_config());
        let n: usize = 20;
        for i in 0..n {
            let b = u8::try_from(i).unwrap();
            log.append(&rec(&[b; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(
            log.active_segment_id() >= 2,
            "should span three or more segments"
        );
        // Concatenating records across all segments in id order yields a contiguous
        // global offset and sequence run 0..n, the end-to-end continuity invariant.
        let mut all = Vec::new();
        for id in segment_ids(log.filesystem()).unwrap() {
            all.extend(read_back(log.filesystem(), id));
        }
        assert_eq!(all.len(), n);
        for (i, r) in all.iter().enumerate() {
            assert_eq!(r.offset, Offset::new(i as u64));
            assert_eq!(r.seq, Seq::new(i as u64));
        }
    }

    #[test]
    fn read_within_a_single_segment() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"a")).unwrap();
        log.append(&rec(b"b")).unwrap();
        log.append(&rec(b"c")).unwrap();
        log.sync().unwrap();
        let records = log.read_from(Offset::ZERO, 10).unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].offset, Offset::new(0));
        assert_eq!(records[0].payload.as_ref(), b"a");
        assert_eq!(records[2].payload.as_ref(), b"c");
    }

    #[test]
    fn read_only_returns_flushed_records() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"durable")).unwrap();
        log.sync().unwrap();
        log.append(&rec(b"pending")).unwrap(); // appended but not synced
        assert_eq!(log.flushed_offset(), Offset::new(1));
        let records = log.read_from(Offset::ZERO, 10).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].payload.as_ref(), b"durable");
        // After sync the pending record becomes visible.
        log.sync().unwrap();
        assert_eq!(log.read_from(Offset::ZERO, 10).unwrap().len(), 2);
    }

    #[test]
    fn read_from_a_middle_offset() {
        let mut log = open_mem(LogConfig::default());
        for i in 0..5u8 {
            log.append(&rec(&[i; 4])).unwrap();
        }
        log.sync().unwrap();
        let records = log.read_from(Offset::new(2), 10).unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].offset, Offset::new(2));
        assert_eq!(records[2].offset, Offset::new(4));
    }

    #[test]
    fn read_honors_the_max_batch_size() {
        let mut log = open_mem(LogConfig::default());
        for i in 0..5u8 {
            log.append(&rec(&[i; 4])).unwrap();
        }
        log.sync().unwrap();
        let records = log.read_from(Offset::ZERO, 2).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].offset, Offset::new(1));
    }

    #[test]
    fn read_at_or_past_the_flushed_offset_is_empty() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"a")).unwrap();
        log.sync().unwrap();
        assert!(log.read_from(Offset::new(1), 10).unwrap().is_empty()); // == flushed
        assert!(log.read_from(Offset::new(5), 10).unwrap().is_empty()); // past flushed
        assert!(log.read_from(Offset::ZERO, 0).unwrap().is_empty()); // max 0
    }

    #[test]
    fn read_spans_multiple_segments_in_order() {
        let mut log = open_mem(small_config());
        let n: usize = 12;
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i).unwrap(); 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 1, "should have rolled");
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len(), n);
        for (i, r) in records.iter().enumerate() {
            assert_eq!(r.offset, Offset::new(i as u64));
            assert_eq!(r.seq, Seq::new(i as u64));
        }
        // A mid-stream read that begins inside a later segment, with a batch limit.
        let from5 = log.read_from(Offset::new(5), 4).unwrap();
        assert_eq!(from5.len(), 4);
        assert_eq!(from5[0].offset, Offset::new(5));
        assert_eq!(from5[3].offset, Offset::new(8));
    }

    // ---- #483 resident seek index: equivalence + eviction correctness ----

    /// A REFERENCE read that bypasses the resident #483 seek index entirely: it reads each
    /// ORDINARY segment with a full `SegmentReader::scan()` (the pre-#483 behavior) and applies the
    /// exact same bounds/start/flushed/max filter `read_from` does, so any divergence between this
    /// and `read_from` is a seek-index bug. A compacted (sparse) segment routes through the v2 scan
    /// exactly as the production path does (the index never touches it).
    fn read_from_by_full_scan<G: Filesystem, K: Clock>(
        log: &Log<G, K>,
        start: u64,
        max: usize,
    ) -> Vec<OwnedRecord> {
        let flushed = log.flushed_offset().get();
        if max == 0 || start >= flushed {
            return Vec::new();
        }
        let oldest = log
            .segments
            .first()
            .map_or(0, SegmentSlot::covered_base_offset);
        assert!(start >= oldest, "test only covers in-range starts");
        let mut out = Vec::new();
        for slot in &log.segments[log.segment_index_for(start)..] {
            if slot.covered_base_offset() >= flushed {
                break;
            }
            let reader =
                SegmentReader::open(log.fs.open(&segment_file_name(slot.id)).unwrap()).unwrap();
            let records = if slot.compacted_covered.is_some() {
                reader.scan_compacted().unwrap().unwrap().records
            } else {
                reader.scan().unwrap().records
            };
            for record in records {
                let offset = record.offset.get();
                if offset < start {
                    continue;
                }
                if offset >= flushed || out.len() >= max {
                    return out;
                }
                out.push(record);
            }
        }
        out
    }

    #[test]
    fn read_from_via_the_index_is_byte_identical_to_a_full_scan_over_every_window() {
        // A multi-segment dense log (the tiny cap forces several rolls), then a final UNSYNCED tail
        // so `flushed` sits mid-active-segment (exercising the flushed-clamped read end). Sweep every
        // (start, max) window and require the index-driven `read_from` to equal the full-scan
        // reference EXACTLY (offset, seq, payload — full `OwnedRecord` equality).
        let mut log = open_mem(small_config());
        let n: u64 = 25;
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        log.sync().unwrap();
        // Append a few MORE without syncing so the active segment has visible (rolled) + invisible
        // (unsynced) records, putting `flushed` strictly inside the active segment's range.
        for i in n..n + 3 {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        assert!(
            log.active_segment_id() >= 2,
            "should have rolled several times"
        );
        let flushed = log.flushed_offset().get();

        let sweep = |log: &Log<InMemoryFs, ManualClock>| {
            for start in 0..=flushed + 2 {
                for max in [0usize, 1, 2, 3, 7, 1000] {
                    let via_index = log.read_from(Offset::new(start), max).unwrap();
                    let via_scan = read_from_by_full_scan(log, start, max);
                    assert_eq!(
                        via_index, via_scan,
                        "index vs scan mismatch at start={start} max={max}"
                    );
                }
            }
        };

        // First with the append-SEEDED active index and lazily-built sealed indexes in place...
        sweep(&log);
        // ...then after DROPPING every index, so the next reads rebuild from the durable frames and
        // the freshly-BUILT index path is proven byte-identical too.
        log.clear_segment_indexes();
        sweep(&log);
    }

    // ---- #538 single-pass contiguous read_range: differential + byte cap + boundaries ----

    /// A multi-segment dense log with `n` synced records (the tiny `small_config` cap forces several
    /// rolls), plus a few UNSYNCED tail records so `flushed` sits mid-active-segment. The shared
    /// fixture for the `read_range` tests below.
    fn rolled_log_unsynced_tail(n: u64) -> Log<InMemoryFs, ManualClock> {
        let mut log = open_mem(small_config());
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        log.sync().unwrap();
        for i in n..n + 3 {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        assert!(
            log.active_segment_id() >= 2,
            "should have rolled several times"
        );
        log
    }

    /// The disk-backed twin of [`rolled_log_unsynced_tail`]: same shape (a synced multi-segment prefix
    /// plus a 3-record unsynced active tail) but over a REAL [`StdFs`] so the sealed segments are
    /// buffered `StdFile`s with an OS descriptor — the only backend the fd (`sendfile`) path serves.
    /// The `TempDir` is returned so the caller keeps the data directory alive for the log's lifetime.
    #[cfg(unix)]
    fn rolled_disk_log_unsynced_tail(
        n: u64,
    ) -> (tempfile::TempDir, Log<crate::fs::StdFs, ManualClock>) {
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::open(
            StdFs::new(dir.path().to_path_buf()),
            ManualClock::new(),
            small_config(),
        )
        .unwrap();
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        log.sync().unwrap();
        for i in n..n + 3 {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        assert!(
            log.active_segment_id() >= 2,
            "should have rolled several times"
        );
        (dir, log)
    }

    #[test]
    fn read_range_equals_n_single_record_reads_over_every_window() {
        // The core differential: a single-pass `read_range(start, max, None)` must return the EXACT
        // same records (full `OwnedRecord` equality) as gluing together N successive single-record
        // `read_from(off, 1)` reads from `start` — across segment boundaries, the anchor stride, the
        // flushed clamp, and the empty/partial-tail edges. Anything else is a single-pass bug.
        let n: u64 = 25;
        let log = rolled_log_unsynced_tail(n);
        let flushed = log.flushed_offset().get();

        let differential = |log: &Log<InMemoryFs, ManualClock>| {
            for start in 0..=flushed + 2 {
                for max in [0usize, 1, 2, 3, 7, 1000] {
                    let batch = log.read_range(Offset::new(start), max, None).unwrap();
                    // The reference: read records one at a time, advancing the offset, up to `max`.
                    let mut piecewise = Vec::new();
                    let mut off = start;
                    while piecewise.len() < max {
                        let one = log.read_from(Offset::new(off), 1).unwrap();
                        let Some(record) = one.into_iter().next() else {
                            break; // hit the flushed end
                        };
                        off = record.offset.get() + 1;
                        piecewise.push(record);
                    }
                    assert_eq!(
                        batch, piecewise,
                        "read_range != N x read_from(off,1) at start={start} max={max}"
                    );
                }
            }
        };

        // With the seeded/lazy indexes, then after dropping them so the rebuilt path is proven too.
        differential(&log);
        log.clear_segment_indexes();
        differential(&log);
    }

    /// Decodes a [`RawByteRun`]'s bytes front-to-back into `(RecordView, offset)` pairs the way a
    /// `DeliverBatch` client does: positional offset reconstruction (`first_offset + i`), each frame
    /// fully CRC-validated by `codec::decode`. Asserts the run is EXACTLY `record_count` whole frames.
    fn decode_raw_run(run: &RawByteRun) -> Vec<(RecordView<'_>, u64)> {
        let mut out = Vec::new();
        let mut cursor = 0usize;
        let mut offset = run.first_offset.get();
        while cursor < run.bytes.len() {
            let (view, consumed) =
                ironbus_core::codec::decode(&run.bytes[cursor..]).expect("raw run frame decodes");
            out.push((view, offset));
            offset = offset.saturating_add(1);
            cursor += consumed;
        }
        assert_eq!(cursor, run.bytes.len(), "raw run is exactly whole frames");
        assert_eq!(
            out.len() as u64,
            run.record_count,
            "count matches the frames"
        );
        let flags = out.iter().map(|(view, _)| view.flags);
        assert_eq!(flags.fold(RecordFlags::EMPTY, RecordFlags::with), run.flags);
        out
    }

    #[test]
    fn read_range_raw_is_byte_identical_to_read_range_and_chains_the_whole_prefix() {
        // #541: the through-actor raw read (the DeliverBatch source) decodes to the SAME records as the
        // materialize path, with offsets reconstructed POSITIONALLY, and chaining each raw run's
        // `tail_from` through `read_range` reconstructs the WHOLE flushed prefix with no gaps/overlaps —
        // across the anchor stride, segment boundaries, and the sealed/active boundary.
        let n: u64 = 25;
        let log = rolled_log_unsynced_tail(n);
        let flushed = log.flushed_offset().get();
        assert!(log.active_segment_id() >= 2, "must span several segments");

        let differential = |log: &Log<InMemoryFs, ManualClock>| {
            // Per-window: a single raw run is byte-identical to the prefix `read_range` returns over the
            // same single segment, and its records start exactly at `start`.
            for start in 0..flushed {
                for max in [1usize, 2, 3, 7, 1000] {
                    let (run, _tail) = log.read_range_raw(Offset::new(start), max, None).unwrap();
                    let materialized = log.read_range(Offset::new(start), max, None).unwrap();
                    let decoded = decode_raw_run(&run);
                    for ((view, off), owned) in decoded.iter().zip(materialized.iter()) {
                        assert_eq!(*off, owned.offset.get(), "offset at start={start}");
                        assert_eq!(view.seq, owned.seq, "seq at start={start}");
                        assert_eq!(view.timestamp_ms, owned.timestamp_ms);
                        assert_eq!(view.flags, owned.flags);
                        assert_eq!(view.key, &owned.key[..]);
                        assert_eq!(view.headers, &owned.headers[..]);
                        assert_eq!(view.payload, &owned.payload[..]);
                    }
                    if let Some((_, off)) = decoded.first() {
                        assert_eq!(*off, start, "raw run starts at the requested offset");
                    }
                }
            }
            // Chaining: follow each run's `tail_from` (serving it raw when possible, else materialized)
            // to walk the whole flushed prefix exactly once, in order.
            let mut next = 0u64;
            let mut seen: Vec<u64> = Vec::new();
            let mut guard = 0u32;
            while next < flushed {
                guard += 1;
                assert!(guard < 10_000, "raw-read chain did not terminate");
                let (run, tail_from) = log.read_range_raw(Offset::new(next), 1_000, None).unwrap();
                for (_, off) in decode_raw_run(&run) {
                    seen.push(off);
                }
                match tail_from {
                    // A raw-served-then-resume boundary (segment edge): continue from the run's end. When
                    // the raw run was EMPTY (the start landed on the active tail the raw path doesn't
                    // serve), drain that remainder via the materialize path so the chain advances.
                    Some(off) => {
                        if run.record_count == 0 {
                            for record in log.read_range(off, 1_000, None).unwrap() {
                                seen.push(record.offset.get());
                            }
                            // The active tail is the last region below flushed; the chain ends here.
                            break;
                        }
                        next = off.get();
                    }
                    None => break,
                }
            }
            let expected: Vec<u64> = (0..flushed).collect();
            assert_eq!(
                seen, expected,
                "raw chain covers the whole prefix once, in order"
            );
        };

        differential(&log);
        log.clear_segment_indexes();
        differential(&log);
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn read_range_fd_range_byte_range_is_identical_to_read_range_raw() {
        // #1034 / #658 HEADLINE GATE: the fd (`sendfile`) run for a window names the EXACT same bytes
        // the copy-path raw read returns — proven over a REAL on-disk (spliceable) segment. For every
        // window and every record/byte cap, `read_range_fd_range`'s `[file_offset, file_offset + len)`
        // byte range EQUALS `read_range_raw`'s `bytes` byte-for-byte, with the same first_offset /
        // record_count / next_offset / tail_from. Those bytes then decode (each frame CRC-validated) to
        // the SAME records the materialize path returns, so the body a later DeliverBatch splices is
        // identical to today's — and the header-only walk produced the range without ever reading a body.
        let n: u64 = 25;
        let (_dir, log) = rolled_disk_log_unsynced_tail(n);
        let flushed = log.flushed_offset().get();
        assert!(log.active_segment_id() >= 2, "must span several segments");

        let differential = |log: &Log<crate::fs::StdFs, ManualClock>| {
            for start in 0..flushed {
                for max in [1usize, 2, 3, 7, 1000] {
                    for cap in [None, Some(1usize), Some(64), Some(4096)] {
                        let (raw, raw_tail) =
                            log.read_range_raw(Offset::new(start), max, cap).unwrap();
                        let (fd, fd_tail) = log
                            .read_range_fd_range(Offset::new(start), max, cap)
                            .unwrap();
                        let ctx = format!("start={start} max={max} cap={cap:?}");
                        // The resume point matches, so a caller can chain fd and copy paths freely.
                        assert_eq!(fd_tail, raw_tail, "tail_from matches at {ctx}");
                        match fd {
                            Some(run) => {
                                // The named byte range EQUALS the copy path's bytes, byte for byte.
                                let fd_bytes = run.read_bytes().unwrap();
                                assert_eq!(
                                    &fd_bytes[..],
                                    &raw.bytes[..],
                                    "fd byte range == raw bytes at {ctx}"
                                );
                                assert_eq!(run.len(), raw.bytes.len(), "len matches at {ctx}");
                                assert_eq!(
                                    run.first_offset(),
                                    raw.first_offset,
                                    "first_offset at {ctx}"
                                );
                                assert_eq!(
                                    run.record_count(),
                                    raw.record_count,
                                    "record_count at {ctx}"
                                );
                                assert_eq!(
                                    run.next_offset(),
                                    raw.next_offset,
                                    "next_offset at {ctx}"
                                );
                                assert!(
                                    run.record_count() >= 1,
                                    "a Some run is non-empty at {ctx}"
                                );
                                // The `RawFdRun` splice view names the same range and a live fd.
                                let view = run.run();
                                assert_eq!(
                                    view.file_offset,
                                    run.file_offset(),
                                    "view offset {ctx}"
                                );
                                assert_eq!(view.len, run.len(), "view len at {ctx}");
                                assert_eq!(view.record_count, run.record_count());
                                // The fd bytes decode (each frame CRC-checked) to the SAME records the
                                // materialize path returns — the spliced body is valid and identical.
                                let decoded = decode_raw_run(&raw);
                                let materialized =
                                    log.read_range(Offset::new(start), max, cap).unwrap();
                                // A raw/fd run is bounded to ONE segment, so it is a PREFIX of what the
                                // (possibly segment-crossing) materialize path returns — never more.
                                assert!(
                                    decoded.len() <= materialized.len(),
                                    "fd run is a prefix of materialize at {ctx}"
                                );
                                for ((view, off), owned) in decoded.iter().zip(materialized.iter())
                                {
                                    assert_eq!(*off, owned.offset.get(), "offset at {ctx}");
                                    assert_eq!(
                                        view.payload,
                                        &owned.payload[..],
                                        "payload at {ctx}"
                                    );
                                }
                                if let Some((_, off)) = decoded.first() {
                                    assert_eq!(
                                        *off, start,
                                        "fd run starts at the requested offset {ctx}"
                                    );
                                }
                            }
                            None => {
                                // No spliceable run here: the copy-path read must also be empty, so the
                                // caller loses nothing by taking the copy path from `tail_from`.
                                assert_eq!(
                                    raw.record_count, 0,
                                    "fd fallback (None) implies an empty raw run at {ctx}"
                                );
                            }
                        }
                    }
                }
            }
        };

        // With the append-seeded / lazily-built indexes, then after dropping them so the freshly
        // REBUILT seek path is proven byte-identical too.
        differential(&log);
        log.clear_segment_indexes();
        differential(&log);
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    #[allow(clippy::too_many_lines)]
    fn fd_range_byte_range_is_identical_for_compressed_subject_and_stream_tag_frames() {
        // #1034 / #658 — the headline gate above
        // (`read_range_fd_range_byte_range_is_identical_to_read_range_raw`) exercises only plain
        // EMPTY-flag records. This pins the SAME fd (`sendfile`) range == copy-path raw byte-range
        // equality for the FLAGGED frame types that actually SHIP in production and drive the
        // header-only walk down its flag-dependent branches:
        //   (a) a stored-COMPRESSED frame — an extra content flag in the header; framing is unchanged
        //       (the body is stored verbatim, the storage read path never decompresses), so
        //       `decoded_len` must size it exactly like a plain record;
        //   (b) a HAS_SUBJECT (#594) frame and (c) a HAS_STREAM_TAG (#597) frame — each carries a `u16`
        //       length prefix immediately after the record header, so the header-only `frame_len_at`
        //       reads `RECORD_HEADER_LEN + RECORD_SUBJECT_LEN_PREFIX` (HDR_MAX) and `decoded_len` sizes
        //       the frame from that prefix.
        // Proving the header-only fd walk names byte-for-byte the same range the in-buffer `decoded_len`
        // walk does for these frames means a `DeliverBatch` that splices their bodies ships bytes
        // identical to the copy path — which is exactly what the session-level
        // `socket_bytes_are_byte_identical_to_the_copy_path` wire differential rests on. Safe by
        // construction today; this pins it. (HAS_STREAM_TAG is a storage-internal demux key cleared
        // before a record materializes to the wire, so the fd/copy byte-range identity is the natural
        // place to pin it.)
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::open(
            StdFs::new(dir.path().to_path_buf()),
            ManualClock::new(),
            small_config(),
        )
        .unwrap();

        // Interleave the three flagged frame types with plain records so the header-only walk crosses
        // each flag branch mid-run and at a segment boundary (the tiny `small_config` cap rolls often).
        // A subject and a stream tag share the fixed post-header slot (mutually exclusive), so they go on
        // separate records.
        let subject: &[u8] = b"orders.eu.payments";
        let stream_tag: &[u8] = b"orders";
        for i in 0..24u64 {
            let body = [u8::try_from(i % 256).unwrap(); 16];
            match i % 4 {
                0 => {
                    log.append(&rec(&body)).unwrap();
                }
                1 => {
                    // The COMPRESSED content flag is preserved in the header; the body is stored verbatim
                    // (the read path never decompresses), so the frame is sized like a plain record.
                    let mut r = rec(&body);
                    r.flags = RecordFlags::COMPRESSED;
                    log.append(&r).unwrap();
                }
                2 => {
                    log.append_with_subject(&rec(&body), subject).unwrap();
                }
                _ => {
                    log.append_with_stream_tag(&rec(&body), stream_tag).unwrap();
                }
            }
        }
        log.sync().unwrap();
        // A short un-synced active tail, exactly as the plain fixture leaves it (the fd path serves only
        // the sealed, spliceable prefix below `flushed`).
        for i in 24..27u64 {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        let flushed = log.flushed_offset().get();
        assert!(
            log.active_segment_id() >= 2,
            "the small cap must have sealed several segments"
        );

        // Guard against a vacuous test: confirm each flagged frame type actually reached the header-only
        // fd walk in the sealed prefix. `codec::decode` derives HAS_SUBJECT/HAS_STREAM_TAG from the
        // stored field's presence and preserves COMPRESSED, so seeing a flag on a decoded fd byte proves
        // `frame_len_at`/`decoded_len` sized that frame from its header correctly. Reading a run at every
        // start makes each sealed frame the head of some run, so every flag is observed.
        let mut seen = RecordFlags::EMPTY;
        for start in 0..flushed {
            let start = Offset::new(start);
            let (fd, _) = log.read_range_fd_range(start, 1_000, None).unwrap();
            if fd.is_some() {
                // This has the same records, as the differential below shows.
                let (raw, _) = log.read_range_raw(start, 1_000, None).unwrap();
                seen = seen.with(raw.flags);
            }
        }
        assert!(
            seen.contains(RecordFlags::COMPRESSED),
            "a stored-COMPRESSED frame reached the sealed fd walk"
        );
        assert!(
            seen.contains(RecordFlags::HAS_SUBJECT),
            "a HAS_SUBJECT (#594) frame reached the sealed fd walk"
        );
        assert!(
            seen.contains(RecordFlags::HAS_STREAM_TAG),
            "a HAS_STREAM_TAG (#597) frame reached the sealed fd walk"
        );

        // The differential: for every window and cap, the fd (`sendfile`) byte range EQUALS the copy-path
        // raw bytes byte-for-byte, with the same run metadata, and the fd bytes decode (each frame
        // CRC-checked) to whole frames — for the flagged frames as much as the plain ones.
        let differential = |log: &Log<StdFs, ManualClock>| {
            for start in 0..flushed {
                for max in [1usize, 2, 3, 7, 1000] {
                    for cap in [None, Some(1usize), Some(64), Some(4096)] {
                        let (raw, raw_tail) =
                            log.read_range_raw(Offset::new(start), max, cap).unwrap();
                        let (fd, fd_tail) = log
                            .read_range_fd_range(Offset::new(start), max, cap)
                            .unwrap();
                        let ctx = format!("start={start} max={max} cap={cap:?}");
                        assert_eq!(fd_tail, raw_tail, "tail_from matches at {ctx}");
                        match fd {
                            Some(run) => {
                                let fd_bytes = run.read_bytes().unwrap();
                                assert_eq!(
                                    &fd_bytes[..],
                                    &raw.bytes[..],
                                    "fd byte range == raw bytes at {ctx}"
                                );
                                assert_eq!(run.len(), raw.bytes.len(), "len matches at {ctx}");
                                assert_eq!(
                                    run.first_offset(),
                                    raw.first_offset,
                                    "first_offset at {ctx}"
                                );
                                assert_eq!(
                                    run.record_count(),
                                    raw.record_count,
                                    "record_count at {ctx}"
                                );
                                assert_eq!(
                                    run.next_offset(),
                                    raw.next_offset,
                                    "next_offset at {ctx}"
                                );
                                // The fd bytes are whole, CRC-valid frames tiling the run exactly
                                // (`decode_raw_run` asserts the tiling and the count).
                                let decoded = decode_raw_run(&raw);
                                if let Some((_, off)) = decoded.first() {
                                    assert_eq!(
                                        *off, start,
                                        "fd run starts at the requested offset {ctx}"
                                    );
                                }
                            }
                            None => {
                                assert_eq!(
                                    raw.record_count, 0,
                                    "fd fallback (None) implies an empty raw run at {ctx}"
                                );
                            }
                        }
                    }
                }
            }
        };

        // With the append-seeded indexes, then after dropping them so the freshly REBUILT seek path is
        // proven byte-identical for the flagged frames too.
        differential(&log);
        log.clear_segment_indexes();
        differential(&log);
    }

    #[test]
    fn read_range_raw_honors_max_records_and_max_bytes_like_read_range() {
        // The raw read applies the SAME record-count and byte caps (first-frame-always rule) as
        // read_range, so a capped raw run decodes to the same records the capped materialize path does.
        let mut log = open_mem(LogConfig::default());
        for i in 0..50u32 {
            log.append(&rec(&i.to_le_bytes())).unwrap();
        }
        log.sync().unwrap();
        let one_frame = log.read_range(Offset::ZERO, 1, None).unwrap()[0].encoded_len();
        for k in 1..=8usize {
            let cap = k * one_frame;
            let (run, _) = log
                .read_range_raw(Offset::ZERO, usize::MAX, Some(cap))
                .unwrap();
            let materialized = log.read_range(Offset::ZERO, usize::MAX, Some(cap)).unwrap();
            let decoded = decode_raw_run(&run);
            assert_eq!(
                decoded.len(),
                materialized.len(),
                "raw byte-capped count matches materialize at cap={cap}"
            );
            for ((_, off), owned) in decoded.iter().zip(materialized.iter()) {
                assert_eq!(*off, owned.offset.get());
            }
        }
        // max_records == 0 serves nothing; a start at/past the flushed head serves nothing and resumes
        // nowhere.
        let (empty, tail) = log.read_range_raw(Offset::ZERO, 0, None).unwrap();
        assert_eq!(empty.record_count, 0);
        assert_eq!(tail, None);
        let head = log.flushed_offset();
        let (caught_up, tail) = log.read_range_raw(head, 100, None).unwrap();
        assert_eq!(caught_up.record_count, 0);
        assert_eq!(tail, None);
    }

    /// A raw run that ends at a limit is all that the caller wants. Only one that ends with its segment, before the limits
    /// are reached, is continued.
    #[test]
    fn a_raw_run_is_continued_only_after_the_end_of_its_segment() {
        let log = rolled_log_unsynced_tail(25);
        let flushed = log.flushed_offset().get();
        let (_, finished) = log.segments.split_last().unwrap();
        let ends = finished
            .iter()
            .map(|slot| slot.base_offset + slot.record_count);
        let ends: Vec<_> = ends.filter(|end| *end < flushed).collect();
        let mut continued = 0;
        for start in 0..flushed {
            for max in [1, 2, 3, 1_000] {
                for max_bytes in [None, Some(1), Some(50), Some(100), Some(1_000)] {
                    let window = (start, max, max_bytes);
                    let (run, rest) = log
                        .read_range_raw(Offset::new(start), max, max_bytes)
                        .unwrap();
                    assert!(run.record_count > 0, "{window:?}");
                    let next = run.next_offset.get();
                    let is_continued = ends.contains(&next) && run.record_count < max as u64;
                    let expected = is_continued.then_some(run.next_offset);
                    assert_eq!(rest, expected, "{window:?}");
                    continued += usize::from(is_continued);
                }
            }
        }
        assert!(continued > 100, "{continued}");
    }

    #[test]
    fn read_range_crosses_the_anchor_stride_and_segment_boundaries_in_one_call() {
        // A batch spanning many segments (small_config rolls every ~2 records) returns the whole
        // contiguous run in ONE call, identical to the per-record reference, proving the single pass
        // crosses both the index anchor stride and the physical segment boundaries.
        let n: u64 = 25;
        let log = rolled_log_unsynced_tail(n);
        let flushed = log.flushed_offset().get();
        assert!(log.active_segment_id() >= 2, "must span several segments");

        let batch = log.read_range(Offset::ZERO, usize::MAX, None).unwrap();
        // Every visible record, in order, exactly once.
        assert_eq!(batch.len() as u64, flushed);
        for (i, record) in batch.iter().enumerate() {
            assert_eq!(record.offset, Offset::new(i as u64));
        }
        // Equals the read_from full read (same single-pass machinery, no byte cap).
        assert_eq!(batch, log.read_from(Offset::ZERO, usize::MAX).unwrap());
    }

    #[test]
    fn read_range_honors_max_bytes_and_always_returns_at_least_one() {
        // Uniform 16-byte-payload records, so every frame has the same encoded length. A `max_bytes`
        // budget then admits a predictable record count, and a budget BELOW one frame still returns
        // exactly one record (the "at least one" fetch rule), never an empty stall.
        let n: u64 = 12;
        let mut log = open_mem(LogConfig {
            max_segment_bytes: 8 * 1024,
            max_total_bytes: 0,
            ..LogConfig::default()
        });
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 16]))
                .unwrap();
        }
        log.sync().unwrap();
        let one_frame = log.read_range(Offset::ZERO, 1, None).unwrap()[0].encoded_len();

        // A budget of exactly K frames yields exactly K records (the K+1th would exceed it).
        for k in 1..=6usize {
            let got = log
                .read_range(Offset::ZERO, usize::MAX, Some(k * one_frame))
                .unwrap();
            assert_eq!(
                got.len(),
                k,
                "max_bytes for {k} frames should yield {k} records"
            );
            let total: usize = got.iter().map(OwnedRecord::encoded_len).sum();
            assert!(total <= k * one_frame, "byte total {total} over the cap");
        }
        // A budget smaller than one frame (even zero) still returns exactly one record.
        for cap in [0usize, 1, one_frame - 1] {
            let got = log.read_range(Offset::ZERO, usize::MAX, Some(cap)).unwrap();
            assert_eq!(
                got.len(),
                1,
                "a sub-frame cap of {cap} must still return one record"
            );
            assert_eq!(got[0].offset, Offset::ZERO);
        }
        // max_records still bounds the read independently of max_bytes.
        let got = log
            .read_range(Offset::ZERO, 2, Some(100 * one_frame))
            .unwrap();
        assert_eq!(
            got.len(),
            2,
            "max_records caps below the generous byte budget"
        );
    }

    #[test]
    fn read_range_max_bytes_budget_accumulates_across_segment_boundaries() {
        // The byte budget is a WHOLE-READ bound, not per-segment: with a tiny cap that rolls every
        // ~2 records, a byte budget spanning several segments must stop at the same record count it
        // would on a single segment, and never reset its accounting at a segment boundary.
        let n: u64 = 20;
        let log = rolled_log_unsynced_tail(n);
        let one_frame = log.read_range(Offset::ZERO, 1, None).unwrap()[0].encoded_len();
        // Budget for 5 frames; small_config rolls within that span, so this crosses boundaries.
        let got = log
            .read_range(Offset::ZERO, usize::MAX, Some(5 * one_frame))
            .unwrap();
        assert_eq!(got.len(), 5, "byte budget must not reset per segment");
        // Contiguous from 0.
        for (i, record) in got.iter().enumerate() {
            assert_eq!(record.offset, Offset::new(i as u64));
        }
    }

    #[test]
    fn read_range_respects_the_torn_tail_and_flushed_boundary() {
        // Records appended but NOT synced sit in the active segment's pending buffer, past `flushed`,
        // and must never be returned, even with an unbounded record/byte budget — the same durable-
        // prefix safety `read_from` enforces. A roomy cap keeps the unsynced tail in ONE active
        // segment (no roll, which would flush), so it stays genuinely beyond the flushed boundary.
        let mut log = open_mem(LogConfig {
            max_segment_bytes: 8 * 1024,
            max_total_bytes: 0,
            ..LogConfig::default()
        });
        for i in 0..6u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        // Append more WITHOUT syncing: these are not durable and do not roll at this cap.
        for i in 6..10u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        let flushed = log.flushed_offset().get();
        assert_eq!(
            flushed, 6,
            "only the synced prefix is flushed; the tail is pending"
        );
        let got = log.read_range(Offset::ZERO, usize::MAX, None).unwrap();
        assert_eq!(
            got.len() as u64,
            flushed,
            "only the flushed prefix is visible"
        );
        assert!(got.iter().all(|r| r.offset.get() < flushed));
        // It matches read_from exactly (same durable-prefix bound).
        assert_eq!(got, log.read_from(Offset::ZERO, usize::MAX).unwrap());
        // A read AT the flushed offset is empty (nothing durable beyond it).
        assert!(log
            .read_range(Offset::new(flushed), usize::MAX, None)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn read_range_empty_and_partial_edges() {
        let n: u64 = 8;
        let log = rolled_log_unsynced_tail(n);
        let flushed = log.flushed_offset().get();
        // max_records == 0 is empty regardless of byte budget.
        assert!(log
            .read_range(Offset::ZERO, 0, Some(usize::MAX))
            .unwrap()
            .is_empty());
        // start at/past flushed is empty.
        assert!(log
            .read_range(Offset::new(flushed), 100, None)
            .unwrap()
            .is_empty());
        assert!(log
            .read_range(Offset::new(flushed + 5), 100, None)
            .unwrap()
            .is_empty());
        // A partial read near the tail returns just the remaining records.
        let tail = log.read_range(Offset::new(flushed - 2), 100, None).unwrap();
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].offset, Offset::new(flushed - 2));
        assert_eq!(tail[1].offset, Offset::new(flushed - 1));
        // An out-of-range (below oldest) start errors, like read_from. (oldest is 0 here, so use a
        // reaped scenario is overkill; instead assert read_from and read_range agree on the error
        // surface by reading from 0 on a non-empty log — both succeed.)
        assert_eq!(
            log.read_range(Offset::ZERO, 100, None).unwrap(),
            log.read_from(Offset::ZERO, 100).unwrap()
        );
    }

    #[test]
    fn the_seeded_active_index_matches_a_rebuild_after_a_reopen() {
        // The append-seeded active index (extended record-by-record) must agree with the index a
        // fresh reopen rebuilds from the durable frames: same records for every window.
        let mut log = open_mem(small_config());
        for i in 0..14u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        let seeded: Vec<_> = (0..14)
            .map(|s| log.read_from(Offset::new(s), 100).unwrap())
            .collect();
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for (s, expected) in seeded.iter().enumerate() {
            let got = reopened.read_from(Offset::new(s as u64), 100).unwrap();
            assert_eq!(&got, expected, "rebuilt index diverged at start={s}");
        }
    }

    #[test]
    fn a_reap_evicts_the_seek_index_so_no_stale_entry_survives_retirement() {
        // Build several sealed segments, POISON the oldest sealed segment's resident index (every
        // entry points at the first record — a wrong-data index), then reap it. The eviction on
        // retirement must drop the poisoned entry; a subsequent read of the surviving log is correct.
        let mut log = open_mem(small_config());
        for i in 0..18u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.segments.len() >= 3, "need several sealed segments");

        let oldest = log.segments[0];
        // Build the real index first (a read), then overwrite it with a poisoned one bound to the
        // SAME id, proving that without eviction a seek would serve wrong data.
        let _ = log.read_from(Offset::new(oldest.base_offset), 1).unwrap();
        log.poison_segment_index(
            oldest.id,
            oldest.base_offset,
            usize::try_from(oldest.record_count.max(1)).unwrap(),
            // A large valid_end is fine; the poisoned positions are what would mislead a seek.
            u64::MAX,
        );
        assert!(log.has_segment_index(oldest.id));

        // Reap the oldest segment: the protect floor is above its whole range (fully consumed), and a
        // tiny byte bound makes it eligible.
        let next_base = log.segments[1].base_offset;
        let outcome = log
            .reap(
                RetentionBounds {
                    max_bytes: 1,
                    ..RetentionBounds::default()
                },
                next_base,
            )
            .unwrap();
        assert!(
            outcome.segments_reaped >= 1,
            "the oldest should have reaped"
        );
        // The retirement EVICTED the poisoned index: it is gone, not serving stale data.
        assert!(
            !log.has_segment_index(oldest.id),
            "the reaped segment's index must be evicted"
        );

        // The surviving log still reads correctly across every window (a fresh, correct index is
        // rebuilt for the new oldest segment on demand).
        let flushed = log.flushed_offset().get();
        for start in next_base..flushed {
            let via_index = log.read_from(Offset::new(start), 100).unwrap();
            let via_scan = read_from_by_full_scan(&log, start, 100);
            assert_eq!(
                via_index, via_scan,
                "post-reap read diverged at start={start}"
            );
        }
    }

    #[test]
    fn forced_reap_evicts_the_seek_index() {
        let mut log = open_mem(small_config());
        for i in 0..16u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.segments.len() >= 2);
        let oldest = log.segments[0];
        let _ = log.read_from(Offset::new(oldest.base_offset), 1).unwrap();
        log.poison_segment_index(
            oldest.id,
            oldest.base_offset,
            usize::try_from(oldest.record_count.max(1)).unwrap(),
            u64::MAX,
        );
        assert!(log.has_segment_index(oldest.id));
        let out = log.reap_oldest_forced().unwrap();
        assert!(out.is_some(), "a force-reap should remove the oldest");
        assert!(
            !log.has_segment_index(oldest.id),
            "the force-reaped segment's index must be evicted"
        );
    }

    #[test]
    fn repeated_read_from_opens_a_sealed_segment_once() {
        // #808: the through-actor consume hot path (Tier-W polls `read_from(off, 1)` per delivered
        // message) reuses one opened reader per SEALED segment, so N reads of one sealed segment do ONE
        // open, not N. Without the cache the open-count delta would equal the number of reads.
        use crate::fault::FaultFs;
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for i in 0..16u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        assert!(
            log.segments.len() >= 2,
            "the tiny cap sealed several segments"
        );
        let oldest = log.segments[0];
        let base = oldest.base_offset;
        // Read the first sealed segment's base offset many times; it is opened on the first read and the
        // opened reader is reused for the rest.
        let baseline = control.open_count();
        for _ in 0..20 {
            let recs = log.read_from(Offset::new(base), 1).unwrap();
            assert_eq!(recs.len(), 1, "each read served the sealed record");
        }
        assert_eq!(
            control.open_count() - baseline,
            1,
            "20 reads of one sealed segment opened it ONCE (#808), not 20 times"
        );
        assert!(
            log.has_sealed_reader(oldest.id),
            "the sealed reader is cached"
        );
    }

    #[test]
    fn a_log_keeps_only_so_many_segments_open() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for number in 0..30 {
            log.append(&rec(&[number])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() > 5);
        log.sealed_readers = SealedReaderCache::new(3);
        let written = disk.open_files();
        for number in 0..30 {
            let records = log.read_range(Offset::new(number.into()), 1, None).unwrap();
            assert_eq!(records[0].payload[..], [number]);
        }
        assert_eq!(disk.open_files() - written, 3);
    }

    #[test]
    fn a_force_reap_evicts_the_cached_sealed_reader() {
        // #808: a retired segment's cached reader (and its fd) is dropped in lockstep with its seek index
        // via `evict_segment_index`, so a reaped segment never leaves a leaked fd behind.
        let mut log = open_mem(small_config());
        for i in 0..16u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.segments.len() >= 2);
        let oldest = log.segments[0];
        // Warm the cache for the oldest sealed segment.
        let _ = log.read_from(Offset::new(oldest.base_offset), 1).unwrap();
        assert!(
            log.has_sealed_reader(oldest.id),
            "the oldest sealed segment's reader is cached after a read"
        );
        let out = log.reap_oldest_forced().unwrap();
        assert!(out.is_some(), "a force-reap removes the oldest");
        assert!(
            !log.has_sealed_reader(oldest.id),
            "the force-reaped segment's cached reader (and its fd) must be evicted (#808)"
        );
    }

    #[test]
    fn compaction_install_evicts_the_source_segment_seek_indexes() {
        use crate::compaction::CompactionConfig;
        // A keyed, multi-version log across several sealed segments, so a compaction pass retires a
        // run of ORDINARY source segments and replaces them with one compacted segment. The source
        // indexes (poisoned to prove the point) must be evicted on install; the post-compaction read
        // serves the correct sparse survivors at their original offsets.
        let mut log = open_mem(small_config());
        for v in 0..6u8 {
            for (k, base) in [(&b"alpha"[..], 0u8), (&b"beta"[..], 100u8)] {
                log.append(&Append {
                    timestamp_ms: 0,
                    flags: RecordFlags::EMPTY,
                    key: k,
                    headers: b"",
                    payload: &[v + base; 12],
                })
                .unwrap();
                log.sync().unwrap();
            }
        }
        // A keyless carry-through and a one-shot key so survivors include verbatim records.
        log.append(&rec(b"keyless")).unwrap();
        log.sync().unwrap();
        let active = log.active_segment_id();
        let source_ids: Vec<u64> = (0..active).collect();
        assert!(
            source_ids.len() >= 2,
            "need adjacent sealed sources to compact"
        );

        // Build + poison each source segment's resident index, so a surviving entry would mislead.
        let before = read_from_by_full_scan(&log, 0, 10_000);
        for &id in &source_ids {
            let slot = *log.segments.iter().find(|s| s.id == id).unwrap();
            let _ = log.read_from(Offset::new(slot.base_offset), 1).unwrap();
            log.poison_segment_index(
                id,
                slot.base_offset,
                usize::try_from(slot.record_count.max(1)).unwrap(),
                u64::MAX,
            );
        }

        let out = log.maybe_compact(&CompactionConfig::enabled()).unwrap();
        assert!(
            out.compacted_segment_id.is_some(),
            "a dirty keyed log should compact"
        );
        // EVERY retired source index is evicted; the new compacted (sparse) segment is never indexed.
        for &id in &source_ids {
            assert!(
                !log.has_segment_index(id),
                "compaction must evict source segment {id}'s seek index"
            );
        }
        assert!(
            !log.has_segment_index(out.compacted_segment_id.unwrap()),
            "a compacted (sparse) segment is not seek-indexed"
        );

        // The post-compaction read (sparse survivors at original offsets) is correct and matches a
        // full scan; the surviving latest-per-key set is a subset of the pre-compaction records.
        let after_index = {
            let head = log.flushed_offset().get();
            log.read_from(Offset::ZERO, usize::try_from(head).unwrap())
                .unwrap()
        };
        let after_scan = read_from_by_full_scan(&log, 0, 10_000);
        assert_eq!(
            after_index, after_scan,
            "post-compaction index vs scan mismatch"
        );
        assert!(
            after_index.len() < before.len(),
            "compaction dropped superseded versions"
        );
    }

    // ---- #481 compacted (sparse) seek index: equivalence over windows + holes + eviction ----

    /// Builds a keyed, multi-version log, runs a compaction pass so a real COMPACTED (v2, sparse)
    /// segment with COMPACTION HOLES exists, and returns the log. The survivors are the
    /// latest-per-key set, so their offsets are sparse: the superseded earlier versions leave
    /// absent (hole) offsets between the survivors. Used by the seek-equivalence tests below.
    fn log_with_a_sparse_compacted_segment() -> Log<InMemoryFs, ManualClock> {
        use crate::compaction::CompactionConfig;
        let mut log = open_mem(small_config());
        // Several versions of each of a few keys, each synced so they land in sealed segments a
        // compaction pass can pick up. Interleaving keys + versions makes the survivor offsets
        // genuinely sparse (the latest of each key sits at a scattered original offset).
        for v in 0..6u8 {
            for (k, base) in [
                (&b"alpha"[..], 0u8),
                (&b"beta"[..], 50u8),
                (&b"gamma"[..], 100u8),
            ] {
                log.append(&Append {
                    timestamp_ms: 0,
                    flags: RecordFlags::EMPTY,
                    key: k,
                    headers: b"",
                    payload: &[v + base; 12],
                })
                .unwrap();
                log.sync().unwrap();
            }
        }
        let out = log.maybe_compact(&CompactionConfig::enabled()).unwrap();
        assert!(
            out.compacted_segment_id.is_some(),
            "the keyed log must compact into a v2 segment"
        );
        assert!(
            log.segments.iter().any(|s| s.compacted_covered.is_some()),
            "a compacted (sparse) slot must be present"
        );
        log
    }

    #[test]
    fn compacted_read_via_the_seek_is_byte_identical_to_the_full_scan_over_every_window() {
        // The #481 contract: reading a COMPACTED segment by SEEKING to `start` and materializing
        // <= `max` survivors must equal the pre-#481 whole-region full scan for EVERY (start, max)
        // window — including starts that land on a compaction HOLE (an absent offset, which must
        // advance to the next present survivor) and starts below/above the survivor range.
        let log = log_with_a_sparse_compacted_segment();
        let flushed = log.flushed_offset().get();

        // Confirm the segment really is sparse (has holes): the survivor count is below the covered
        // span, so some offsets in `[0, flushed)` are absent — the case this test must cover.
        let all = read_from_by_full_scan(&log, 0, 10_000);
        assert!(
            (all.len() as u64) < flushed,
            "the compacted segment must have holes for this test to mean anything"
        );
        // And there is at least one genuine hole offset to start a read ON.
        let present: std::collections::HashSet<u64> = all.iter().map(|r| r.offset.get()).collect();
        assert!(
            (0..flushed).any(|o| !present.contains(&o)),
            "expected at least one compaction-hole offset"
        );

        let sweep = |log: &Log<InMemoryFs, ManualClock>| {
            // `..=flushed + 2` so starts AT and PAST the durable end are exercised too.
            for start in 0..=flushed + 2 {
                for max in [0usize, 1, 2, 3, 5, 1000] {
                    let via_seek = log.read_from(Offset::new(start), max).unwrap();
                    let via_scan = read_from_by_full_scan(log, start, max);
                    assert_eq!(
                        via_seek, via_scan,
                        "compacted seek vs full-scan mismatch at start={start} max={max}"
                    );
                }
            }
        };

        // First with the lazily-built compacted index in place...
        sweep(&log);
        // ...then after DROPPING it, so the next reads rebuild the sparse index from the durable
        // survivor frames and the freshly-BUILT seek path is proven byte-identical too.
        log.clear_compacted_indexes();
        sweep(&log);
    }

    #[test]
    fn read_range_over_a_compacted_segment_matches_per_record_and_honors_max_bytes() {
        // The single-pass batch read crosses the SPARSE compacted survivor region too (#538): a
        // `read_range` over a compacted segment must equal the per-record reference (so the sparse
        // seek + forward scan is the same set), and a `max_bytes` budget bounds the survivors it
        // returns while still always returning at least one.
        let log = log_with_a_sparse_compacted_segment();
        let flushed = log.flushed_offset().get();
        let all = read_from_by_full_scan(&log, 0, 10_000);
        assert!(
            (all.len() as u64) < flushed,
            "the segment must be sparse for this test"
        );

        // Differential vs N single-record reads, over every window (including hole starts).
        for start in 0..=flushed + 1 {
            for max in [0usize, 1, 2, 3, 1000] {
                let batch = log.read_range(Offset::new(start), max, None).unwrap();
                let mut piecewise = Vec::new();
                let mut off = start;
                while piecewise.len() < max && off < flushed {
                    let one = log.read_from(Offset::new(off), 1).unwrap();
                    let Some(record) = one.into_iter().next() else {
                        break;
                    };
                    off = record.offset.get() + 1;
                    piecewise.push(record);
                }
                assert_eq!(
                    batch, piecewise,
                    "compacted read_range != per-record at start={start} max={max}"
                );
            }
        }

        // A max_bytes budget bounds the survivors returned (and always returns at least one).
        let one_frame = log.read_range(Offset::ZERO, 1, None).unwrap()[0].encoded_len();
        let two = log
            .read_range(Offset::ZERO, usize::MAX, Some(2 * one_frame))
            .unwrap();
        assert!(
            two.len() <= 2 && !two.is_empty(),
            "a 2-frame byte budget returns 1 or 2 survivors, never zero (got {})",
            two.len()
        );
        let sub = log.read_range(Offset::ZERO, usize::MAX, Some(0)).unwrap();
        assert_eq!(
            sub.len(),
            1,
            "a zero byte budget still returns one survivor"
        );
    }

    #[test]
    fn a_reap_evicts_the_compacted_seek_index_so_no_stale_entry_survives_retirement() {
        // The compacted-segment leg of the evict-on-retirement guarantee (#481, mirroring #483's
        // dense leg). Build a sparse compacted segment, POISON its resident sparse index (every
        // survivor entry points at the FIRST survivor — a wrong-data index that would serve the
        // lowest survivor for every offset), then reap it. The eviction on retirement must drop the
        // poisoned entry, and a read of the surviving log is correct (a fresh index is rebuilt).
        let mut log = log_with_a_sparse_compacted_segment();
        // The compacted slot is the oldest (it covers the lowest range). Append + roll a couple more
        // ORDINARY records so a later segment exists and the compacted one is reapable (never the
        // active segment).
        for i in 0..6u8 {
            log.append(&rec(&[200 + i; 16])).unwrap();
            log.sync().unwrap();
        }
        let compacted = *log
            .segments
            .iter()
            .find(|s| s.compacted_covered.is_some())
            .expect("a compacted slot");
        assert_eq!(
            compacted.id, log.segments[0].id,
            "the compacted slot is the oldest, hence reapable"
        );

        // Build the real sparse index (a read touches it), then overwrite it with a poisoned one
        // bound to the SAME id, proving that without eviction a seek would serve wrong data.
        let _ = log
            .read_from(Offset::new(compacted.covered_base_offset()), 1)
            .unwrap();
        assert!(log.has_compacted_index(compacted.id));
        let survivor_offsets: Vec<u64> = read_from_by_full_scan(&log, 0, 10_000)
            .iter()
            .map(|r| r.offset.get())
            .filter(|&o| o < log.segments[1].covered_base_offset())
            .collect();
        log.poison_compacted_index(compacted.id, &survivor_offsets, u64::MAX);
        assert!(log.has_compacted_index(compacted.id));

        // Reap the oldest (compacted) segment: the protect floor is above its whole covered range
        // (fully consumed) and a tiny byte bound makes it eligible.
        let next_base = log.segments[1].covered_base_offset();
        let outcome = log
            .reap(
                RetentionBounds {
                    max_bytes: 1,
                    ..RetentionBounds::default()
                },
                next_base,
            )
            .unwrap();
        assert!(outcome.segments_reaped >= 1, "the compacted oldest reaped");
        // The retirement EVICTED the poisoned compacted index: it is gone, not serving stale data.
        assert!(
            !log.has_compacted_index(compacted.id),
            "the reaped compacted segment's sparse index must be evicted"
        );

        // The surviving log still reads correctly across every window.
        let flushed = log.flushed_offset().get();
        for start in next_base..flushed {
            let via_seek = log.read_from(Offset::new(start), 100).unwrap();
            let via_scan = read_from_by_full_scan(&log, start, 100);
            assert_eq!(
                via_seek, via_scan,
                "post-reap read diverged at start={start}"
            );
        }
    }

    #[test]
    fn the_resident_index_set_stays_bounded_to_open_segments() {
        // After reaping old segments, the resident index map holds no entry for a gone segment, so
        // RAM is bounded to the working set, not a permanent dense vector per cold sealed segment.
        let mut log = open_mem(small_config());
        for i in 0..20u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        // Touch every segment so each gets a resident index built.
        let flushed = log.flushed_offset().get();
        for s in 0..flushed {
            let _ = log.read_from(Offset::new(s), 1).unwrap();
        }
        let segs_before = log.segments.len();
        assert_eq!(
            log.segment_index_count(),
            segs_before,
            "one resident index per open segment after reads"
        );
        // Reap as much as retention allows (everything consumed), then assert the index count fell to
        // exactly the surviving segment count — no orphaned entries for reaped ids.
        let protect = log.flushed_offset().get();
        log.reap(
            RetentionBounds {
                max_bytes: 1,
                ..RetentionBounds::default()
            },
            protect,
        )
        .unwrap();
        assert!(log.segments.len() < segs_before, "some segments reaped");
        assert_eq!(
            log.segment_index_count(),
            log.segments.len(),
            "no stale index entry survives a reap"
        );
    }

    /// #537 BOUNDED MEMORY: a single segment packed with MANY small records has a resident SPARSE
    /// index whose anchor count is `O(region_bytes / stride)` — far below one-per-record — so the
    /// per-segment index RAM does not scale with the record count. This is the property that keeps a
    /// slow/replaying consumer's resident footprint inside the tiny-profile RAM budget; a dense index
    /// would hold one entry per record here.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_sparse_index_holds_far_fewer_anchors_than_records() {
        // One big segment (no rolling) packed with many tiny records, so the dense count is large.
        let mut log = open_mem(LogConfig::new(8 * 1024 * 1024).unwrap());
        let n: u64 = 4000;
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 4]))
                .unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.segment_count(), 1, "all records in one segment");
        // A read builds/extends the resident index; read everything so it is fully populated.
        let all = log.read_from(Offset::ZERO, usize::MAX).unwrap();
        assert_eq!(all.len() as u64, n, "all records read back");
        // The 4 KiB-stride anchor count is bounded by region_bytes / stride. A 4-byte-payload frame
        // is 48 bytes, so n records ≈ 192 KiB of frames ≈ ~48 anchors at a 4 KiB stride — far below
        // the n records a dense index would hold.
        let anchors = log
            .segment_indexes
            .borrow()
            .get(&log.active_segment_id())
            .map(|idx| idx.anchors.len())
            .unwrap();
        let frame_bytes = log.durable_record_bytes();
        let bound = (frame_bytes / crate::segment::SEGMENT_INDEX_STRIDE_BYTES) as usize + 2;
        assert!(
            anchors <= bound,
            "anchors {anchors} exceed the stride bound {bound}"
        );
        assert!(
            (anchors as u64) * 8 < n,
            "the sparse index ({anchors} anchors) is far smaller than a dense one ({n} records)"
        );
    }

    /// #537 LOCATE CORRECTNESS through a BUILT (not append-seeded) sparse index: a reopen rebuilds
    /// the index from the durable frames, and a read of EVERY offset in a many-record segment returns
    /// exactly the record at that offset — proving the anchor-then-bounded-forward-scan locates the
    /// right byte range across the sparse gaps.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_built_sparse_index_locates_every_offset_in_a_packed_segment() {
        let mut log = open_mem(LogConfig::new(8 * 1024 * 1024).unwrap());
        let n: u64 = 500;
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i % 256).unwrap(); 7]))
                .unwrap();
        }
        log.sync().unwrap();
        // Reopen so the index is BUILT from disk (the sparse walk), not the append-seeded one.
        let fs = log.into_filesystem();
        let log = Log::open(
            fs,
            ManualClock::new(),
            LogConfig::new(8 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        for start in 0..n {
            let got = log.read_from(Offset::new(start), 3).unwrap();
            let want_len = 3.min(usize::try_from(n - start).unwrap());
            assert_eq!(got.len(), want_len, "count at start={start}");
            for (k, r) in got.iter().enumerate() {
                assert_eq!(
                    r.offset,
                    Offset::new(start + k as u64),
                    "offset at start={start} k={k}"
                );
                assert_eq!(
                    r.payload.as_ref(),
                    &[u8::try_from((start + k as u64) % 256).unwrap(); 7],
                    "payload at start={start} k={k}"
                );
            }
        }
    }

    #[test]
    fn read_after_reopen_returns_all_durable_records() {
        let mut log = open_mem(small_config());
        for i in 0..9u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        let fs = log.into_filesystem();

        let log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.flushed_offset(), Offset::new(9));
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len(), 9);
        for (i, r) in records.iter().enumerate() {
            assert_eq!(r.offset, Offset::new(i as u64));
        }
    }

    #[test]
    fn read_before_the_oldest_offset_is_out_of_range() {
        // A single segment whose first record is at offset 5 (as if earlier segments had
        // been reaped); reading from 0 must report the offset as out of range.
        let fs = InMemoryFs::new();
        let f0 = fs.create_new(&segment_file_name(0)).unwrap();
        let mut w0 = SegmentWriter::create(f0, header_at(0, 5)).unwrap();
        w0.append(&view(5, b"a")).unwrap();
        w0.sync().unwrap();
        drop(w0);

        let log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        let err = log.read_from(Offset::ZERO, 10).unwrap_err();
        assert!(matches!(
            err,
            StorageError::OffsetOutOfRange {
                requested: 0,
                oldest: 5
            }
        ));
    }

    #[test]
    fn a_roll_makes_records_readable_without_an_explicit_sync() {
        // A roll seals (fsyncs) the old segment, so its records become durable and
        // readable even though the caller never called sync.
        let mut log = open_mem(small_config());
        for i in 0..8u8 {
            log.append(&rec(&[i; 20])).unwrap(); // no sync anywhere
        }
        assert!(log.active_segment_id() >= 1, "should have rolled");
        let flushed = log.flushed_offset().get();
        assert!(flushed > 0, "the roll advanced the flush mark");
        assert!(
            flushed < 8,
            "records appended after the roll are not yet synced"
        );
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len() as u64, flushed);
        for (i, r) in records.iter().enumerate() {
            assert_eq!(r.offset, Offset::new(i as u64));
        }
    }

    #[test]
    fn read_skips_an_unsynced_tail_in_the_active_segment() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"a")).unwrap();
        log.append(&rec(b"b")).unwrap();
        log.sync().unwrap();
        log.append(&rec(b"c")).unwrap(); // synced...
                                         // ...not yet: only a and b are durable.
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].payload.as_ref(), b"b");
    }

    #[test]
    fn reads_serve_the_durable_prefix_from_a_frozen_writer() {
        use crate::fault::FaultFs;
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        let mut durable = 0u64;
        while !log.active_segment_at_or_over_cap().unwrap() {
            log.append(&rec(&[7u8; 20])).unwrap();
            log.sync().unwrap();
            durable += 1;
        }
        // Freeze the writer with a durability-barrier fault at the roll (the new segment's dir fsync).
        control.set_fail_sync_dir(true);
        assert!(matches!(
            log.append(&rec(b"x")),
            Err(StorageError::WriterFrozen)
        ));
        // Reads ignore the writer and still serve the flushed prefix.
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert!(!records.is_empty());
        assert_eq!(records.len() as u64, durable);
        assert_eq!(records.len() as u64, log.flushed_offset().get());
    }

    #[test]
    fn a_spill_flush_io_error_mid_append_does_not_corrupt_offsets_or_lose_acked_data() {
        use crate::fault::FaultFs;
        // #859 regression: a write error on the 256 KiB spill flush mid-append must NOT leave the writer
        // TORN (write_pos advanced, record_count not bumped) - which would reuse this offset/seq on the
        // next append and, when a later flush succeeds, write both frames under one count, corrupting the
        // log and silently losing the acked record. A single > 256 KiB record makes its own pending
        // buffer cross the spill cap, so its in-append flush fires; armed with a write fault it fails.
        // After clearing the fault the next record must take the SAME offset (the failed one consumed
        // none and left no torn frame), and the dense log must survive a reopen.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let probe = fs.inner().clone();
        {
            let mut log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
            // Three durable records (offsets 0..=2, fsync clean).
            for i in 0..3u64 {
                assert_eq!(log.append(&rec(b"durable")).unwrap(), Offset::new(i));
            }
            log.sync().unwrap();
            assert_eq!(log.flushed_offset(), Offset::new(3));

            // A single record larger than the 256 KiB spill cap: its in-append flush fails under the
            // armed write fault, so the append errors. Pre-fix this left the writer torn at offset 3.
            let big = vec![b'x'; 300 * 1024];
            control.set_fail_write(true);
            assert!(
                log.append(&rec(&big)).is_err(),
                "the > 256 KiB record's spill flush fails under the armed write fault"
            );

            // Clear the fault and append the next record: with the roll-back fix it takes offset 3 (the
            // failed append consumed NO offset and left no torn frame), not a skipped or reused one.
            control.set_fail_write(false);
            let after = log.append(&rec(b"survivor")).unwrap();
            assert_eq!(
                after,
                Offset::new(3),
                "after a rolled-back spill failure the next append reuses no offset and skips none"
            );
            log.sync().unwrap();

            // Dense and no-duplicate in the live log.
            let recs = log.read_from(Offset::ZERO, 1000).unwrap();
            assert_eq!(
                recs.len(),
                4,
                "record_count matches the frames on disk: no duplicate or skipped offset"
            );
            assert_eq!(&recs.last().unwrap().payload[..], &b"survivor"[..]);
        }

        // Reopen over the surviving disk: the post-fault record is durable and recovery finds a
        // consistent, dense log (the torn-writer bug would have made dense-seq recovery truncate it).
        let reopened = Log::open(probe, ManualClock::new(), LogConfig::default()).unwrap();
        let recs = reopened.read_from(Offset::ZERO, 1000).unwrap();
        assert_eq!(
            recs.len(),
            4,
            "the dense log (incl. the post-fault record) survives reopen"
        );
        assert_eq!(
            &recs.last().unwrap().payload[..],
            &b"survivor"[..],
            "the post-fault record survives a reopen"
        );
    }

    #[test]
    fn a_partial_spill_flush_write_mid_append_still_recovers_a_dense_consistent_log() {
        use crate::fault::FaultFs;
        // #859, the partial-write case: the clean-fail variant above proves the IN-MEMORY roll back; a
        // real `write_all_at` can persist a PREFIX of the spill buffer and THEN error, leaving garbage
        // on disk past the durable head. This asserts the fix is sound there too: after the roll back the
        // next successful flush rewrites from the unchanged `pending_base`, overwriting the partial bytes,
        // so the reopened log is dense and consistent with no torn-frame corruption and no lost ack.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let probe = fs.inner().clone();
        // A large survivor (4 KiB) whose frame dwarfs the 64-byte torn prefix, so its flush fully
        // overwrites the persisted partial bytes - the recovered log carries no leftover garbage.
        let survivor = vec![0xABu8; 4096];
        {
            let mut log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
            for i in 0..3u64 {
                assert_eq!(log.append(&rec(b"durable")).unwrap(), Offset::new(i));
            }
            log.sync().unwrap();

            // The > 256 KiB record's spill flush persists 64 bytes then errors (a torn write).
            let big = vec![b'x'; 300 * 1024];
            control.arm_torn_write(64);
            assert!(
                log.append(&rec(&big)).is_err(),
                "the > 256 KiB record's spill flush tears (persists a prefix, then errors)"
            );

            // The roll back restored the writer; the survivor takes offset 3 and its flush overwrites the
            // 64 torn bytes at the unchanged pending_base.
            let after = log.append(&rec(&survivor)).unwrap();
            assert_eq!(
                after,
                Offset::new(3),
                "no offset reuse or skip after a torn spill flush"
            );
            log.sync().unwrap();

            let recs = log.read_from(Offset::ZERO, 1000).unwrap();
            assert_eq!(
                recs.len(),
                4,
                "dense, no duplicate frame from the torn write"
            );
            assert_eq!(&recs.last().unwrap().payload[..], &survivor[..]);
        }

        // Reopen over the disk that carried the partial bytes: recovery yields exactly the dense log, the
        // big record's torn prefix never resurfaces as a record, and the acked survivor is durable.
        let reopened = Log::open(probe, ManualClock::new(), LogConfig::default()).unwrap();
        let recs = reopened.read_from(Offset::ZERO, 1000).unwrap();
        assert_eq!(
            recs.len(),
            4,
            "the dense log survives reopen after a partial spill-flush write"
        );
        assert_eq!(
            &recs.last().unwrap().payload[..],
            &survivor[..],
            "the post-fault record survives a reopen even when the failed flush left partial bytes"
        );
        assert!(
            recs.iter().all(|r| r.payload.len() != 300 * 1024),
            "the torn big record (the only 300 KiB payload) never becomes a readable record"
        );
    }

    #[test]
    fn a_fatal_fsync_freezes_the_writer_and_reads_keep_serving_the_flushed_prefix() {
        use crate::fault::FaultFs;
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        // One durable record (its sync succeeds).
        log.append(&rec(b"durable")).unwrap();
        log.sync().unwrap();
        assert!(log.is_writable());
        let flushed = log.flushed_offset();
        assert_eq!(flushed, Offset::new(1));

        // Append another, then arm a fatal fsync: the freezing sync surfaces the fatal
        // WriterFrozen (not a soft IO error), so the in-flight produce ends its session.
        log.append(&rec(b"unsynced")).unwrap();
        control.set_fail_sync(true);
        assert!(
            matches!(log.sync(), Err(StorageError::WriterFrozen)),
            "the freezing fsync surfaces the fatal WriterFrozen, not a soft IO error"
        );

        // The writer is now frozen: it refuses every further write and is not writable, so a
        // health check (is_writable) sees the degraded state.
        assert!(!log.is_writable(), "a fatal fsync freezes the writer");
        assert!(matches!(
            log.append(&rec(b"x")),
            Err(StorageError::WriterFrozen)
        ));
        assert!(matches!(log.sync(), Err(StorageError::WriterFrozen)));

        // The in-process flush mark is unchanged (the unsynced record was never flushed), so
        // an in-process reader keeps serving exactly the acked prefix. This is the live-handle
        // property; durability across a restart is covered by the recovery tests.
        assert_eq!(log.flushed_offset(), flushed);
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len() as u64, flushed.get());
    }

    #[test]
    fn a_frozen_writer_says_why_exactly_once() {
        use crate::fault::FaultFs;
        type Step = fn(&mut Log<FaultFs<InMemoryFs>, ManualClock>);
        let steps: [(&str, Step); 5] = [
            ("sync", |log| assert!(log.sync().is_err())),
            ("data sync", |log| {
                log.flush_no_sync().unwrap();
                assert!(log.sync_data_only().is_err());
            }),
            ("roll", |log| {
                assert!((0..100).any(|_| log.append(&rec(&[7; 40])).is_err()));
            }),
            ("external sync", |log| {
                log.freeze_after_external_failure("syncing failed", &"injected");
            }),
            ("truncation", |log| {
                log.flush_no_sync().unwrap();
                let refused = log.truncate_to(Offset::new(0));
                assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
            }),
        ];
        for (name, step) in steps {
            let events = logged(|| {
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
                log.append(&rec(b"unsynced")).unwrap();
                assert_eq!(log.freeze_reason(), None, "{name}");
                control.set_fail_sync(true);
                step(&mut log);
                assert!(!log.is_writable(), "{name}");
                let reason = log.freeze_reason().unwrap().to_string();
                assert!(reason.contains("injected"), "{name}: {reason}");
                // Later failures only follow from the first.
                assert!(log.sync().is_err() && log.append(&rec(b"x")).is_err());
                log.freeze_after_external_failure("syncing failed", &"something else");
                assert_eq!(log.freeze_reason(), Some(reason.as_str()), "{name}");
            });
            assert_eq!(events.len(), 1, "{name}: {events:?}");
            assert!(
                events[0].contains("writes to this log have stopped"),
                "{name}: {events:?}"
            );
            assert!(events[0].contains("injected"), "{name}: {events:?}");
        }
    }

    #[test]
    fn recovery_logs_damage_but_not_an_unfinished_write() {
        let written = || {
            let fs = InMemoryFs::new();
            let mut log = Log::open(fs.clone(), ManualClock::new(), LogConfig::default()).unwrap();
            for payload in [b"first", b"other"] {
                log.append(&rec(payload)).unwrap();
            }
            log.sync().unwrap();
            fs
        };
        let reopen = |fs, losses| {
            logged(|| {
                let log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
                assert_eq!(log.loss_report().events.len(), losses);
            })
        };
        // Where the last record's bytes end; the file itself is longer.
        let end_of = |file: &crate::io::InMemoryFile| {
            crate::io::last_nonzero_end(file, 0, file.len().unwrap()).unwrap()
        };

        let frame = 44 + 5;
        for is_torn in [false, true] {
            let damaged = written();
            let file = damaged.open(&segment_file_name(0)).unwrap();
            // The upper three bytes of the length at its end are zero, and the checksum before that takes four.
            let mut at = end_of(&file) - 6;
            if is_torn {
                file.set_len(end_of(&file) - 3).unwrap();
                at -= frame;
            }
            let mut payload_byte = [0];
            file.read_exact_at(&mut payload_byte, at).unwrap();
            assert_eq!(payload_byte, if is_torn { *b"t" } else { *b"r" });
            file.write_all_at(&[payload_byte[0] ^ 1], at).unwrap();
            let events = reopen(damaged, 1 + usize::from(is_torn));
            let expected = ["found damaged records", "recovery dropped damaged records"];
            assert_eq!(events.len(), expected.len(), "{events:?}");
            for (event, message) in events.iter().zip(expected) {
                assert!(event.contains(message), "{events:?}");
            }
            let bytes = format!("bytes={frame} ");
            assert!(events[1].contains(&bytes), "{events:?}");
        }

        let torn = written();
        let file = torn.open(&segment_file_name(0)).unwrap();
        file.set_len(end_of(&file) - 3).unwrap();
        assert_eq!(reopen(torn, 1), Vec::<String>::new());

        // A crash right after a new segment was created leaves it empty: nothing was in it.
        let empty = written();
        let mut log = Log::open(empty.clone(), ManualClock::new(), LogConfig::default()).unwrap();
        log.seal_active_segment().unwrap();
        let file = empty.open(&segment_file_name(1)).unwrap();
        file.set_len(0).unwrap();
        assert_eq!(reopen(empty, 1), Vec::<String>::new());
    }

    /// Neither thousands of damaged places nor many starts may bury the rest of the log.
    #[test]
    fn a_start_logs_the_damage_once_per_segment() {
        let fs = InMemoryFs::new();
        let config = LogConfig::default();
        let mut log = Log::open(fs.clone(), ManualClock::new(), config).unwrap();
        for i in 0..20 {
            log.append(&rec(b"eighteen bytes and")).unwrap();
            if i % 10 == 9 {
                log.seal_active_segment().unwrap();
            }
        }
        drop(log);
        for segment in 0..2 {
            let file = fs.open(&segment_file_name(segment)).unwrap();
            for record in [2, 5, 6] {
                let at = SEGMENT_HEADER_LEN as u64 + record * 62 + 50;
                file.write_all_at(&[0xFF], at).unwrap();
            }
        }

        let (found, dropped) = ("found damaged records", "recovery dropped damaged records");
        let accept = config.with_damaged_segments(DamagedSegments::Accept);
        for (config, messages) in [
            (config, &[found][..]),
            (accept, &[found, dropped]),
            (config, &[]),
        ] {
            let events = logged(|| drop(Log::open(fs.clone(), ManualClock::new(), config)));
            let expected = messages.iter().flat_map(|m| [(m, 0), (m, 1)]);
            assert_eq!(events.len(), 2 * messages.len(), "{events:?}");
            for (event, (message, segment)) in events.iter().zip(expected) {
                let segment = format!("segment={segment} ");
                for part in [message, &segment[..], "records=3 ", "bytes=186 "] {
                    assert!(event.contains(part), "{part}: {event}");
                }
            }
        }
    }

    #[test]
    fn damage_is_logged_once_when_a_read_finds_it() {
        let mut log = open_mem(small_config());
        for _ in 0..7 {
            log.append(&rec(b"eighteen bytes and")).unwrap();
        }
        log.sync().unwrap();
        // One record is 62 bytes long, and a segment holds two of them.
        assert_eq!(log.active_segment_id(), 3);
        let flip = |segment, record: u64, byte| {
            let file = log.fs.open(&segment_file_name(segment)).unwrap();
            let at = SEGMENT_HEADER_LEN as u64 + record * 62 + byte;
            file.write_all_at(&[0xFF], at).unwrap();
        };
        flip(1, 1, 50);
        flip(3, 0, 10);
        let events = logged(|| {
            for _ in 0..2 {
                assert_eq!(log.read_from(Offset::ZERO, 100).unwrap().len(), 3);
                for (damaged, behind) in [(3, 4), (6, 7)] {
                    let error = log.read_from(Offset::new(damaged), 100).unwrap_err();
                    let StorageError::Damaged(range) = error else {
                        panic!("{error}");
                    };
                    assert_eq!((range.from, range.to), (damaged, behind));
                }
                assert_eq!(log.read_from(Offset::new(4), 100).unwrap().len(), 2);
            }
        });
        assert_eq!(events.len(), 2, "{events:?}");
        for (event, fields) in events.iter().zip([
            [
                "segment=1",
                "corrupt_record_body",
                "first_offset=3",
                "last_offset=3",
            ],
            [
                "segment=3",
                "corrupt_record_header",
                "first_offset=6",
                "last_offset=6",
            ],
        ]) {
            for part in fields {
                assert!(event.contains(part), "{part}: {event}");
            }
            for part in [
                "found damaged records",
                "log=\"memory\"",
                "records=1",
                "bytes=62",
            ] {
                assert!(event.contains(part), "{part}: {event}");
            }
        }
    }

    /// What reading the whole log twice reports: the damaged ranges, and the number of damaged records in
    /// each log event.
    fn damage_and_events(log: &Log<InMemoryFs, ManualClock>) -> (Vec<(u64, u64)>, Vec<u64>) {
        let mut damaged = Vec::new();
        let events = logged(|| {
            for _ in 0..2 {
                damaged.clear();
                let mut next = 0;
                while next < log.flushed_offset().get() {
                    match log.read_from(Offset::new(next), 1) {
                        Ok(records) => next = records[0].offset.get() + 1,
                        Err(StorageError::Damaged(range)) => {
                            assert!(range.to > next);
                            damaged.push((range.from, range.to));
                            next = range.to;
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
            }
        });
        let records = |event: &String| {
            let (_, records) = event.split_once(" records=").unwrap();
            records.split(' ').next().unwrap().parse().unwrap()
        };
        (damaged, events.iter().map(records).collect())
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn every_damaged_record_is_logged_once_however_it_is_found() {
        let config = || LogConfig {
            max_segment_bytes: 64 * 1024,
            ..small_config()
        };
        let mut log = open_mem(config());
        for _ in 0..1_500 {
            log.append(&rec(b"eighteen bytes and")).unwrap();
        }
        log.sync().unwrap();
        let flip = |log: &Log<InMemoryFs, ManualClock>, record: u64| {
            let file = log.fs.open(&segment_file_name(0)).unwrap();
            let at = SEGMENT_HEADER_LEN as u64 + record * 62 + 50;
            file.write_all_at(&[0xFF], at).unwrap();
        };
        // The seek index has a place every 4 KiB: records 0, 67, 134 and so on. Damage that goes on over
        // one of them is a single stretch.
        for record in 65..69 {
            flip(&log, record);
        }
        assert_eq!(damage_and_events(&log), (vec![(65, 69)], vec![4]));
        // More damage close by does not bring up the old one again.
        flip(&log, 75);
        flip(&log, 80);
        assert_eq!(
            damage_and_events(&log),
            (vec![(65, 69), (75, 76), (80, 81)], vec![2])
        );
        // Not even if it lies behind the new one.
        flip(&log, 72);
        assert_eq!(
            damage_and_events(&log),
            (vec![(65, 69), (72, 73), (75, 76), (80, 81)], vec![1])
        );

        // A finished segment that this process did not write gets its index when it is first read.
        let mut log = open_mem(config());
        for _ in 0..1_500 {
            log.append(&rec(b"eighteen bytes and")).unwrap();
        }
        log.sync().unwrap();
        let log = Log::open(log.fs.clone(), ManualClock::new(), config()).unwrap();
        assert!(log.active_segment_id() > 0);
        flip(&log, 65);
        assert_eq!(damage_and_events(&log), (vec![(65, 66)], vec![1]));
    }

    #[test]
    fn damage_in_a_compacted_segment_is_logged_once() {
        for read_before in [true, false] {
            let mut log = open_mem(small_config());
            for i in 0..12u8 {
                log.append(&Append {
                    key: &[i % 5],
                    ..rec(b"payload")
                })
                .unwrap();
            }
            log.sync().unwrap();
            let id = log
                .maybe_compact(&crate::compaction::CompactionConfig::enabled())
                .unwrap()
                .compacted_segment_id
                .unwrap();
            if read_before {
                assert_eq!(damage_and_events(&log), (Vec::new(), Vec::new()));
            }
            let file = log.fs.open(&segment_file_name(id)).unwrap();
            file.write_all_at(&[0xFF], SEGMENT_HEADER_LEN as u64 + 40)
                .unwrap();
            let (damaged, events) = damage_and_events(&log);
            assert_eq!((damaged.len(), events.len()), (1, 1), "{damaged:?}");
        }
    }

    /// A disk that fails to read says nothing about the records on it. They may be back in a moment.
    #[test]
    fn a_failed_read_is_not_taken_for_damage() {
        use crate::fault::FaultFs;
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for _ in 0..20 {
            log.append(&rec(b"eighteen bytes and")).unwrap();
        }
        log.sync().unwrap();
        let events = logged(|| {
            for start in 0..20 {
                control.set_fail_read(true);
                let read = log.read_from(Offset::new(start), 100);
                assert!(matches!(read, Err(StorageError::Io(_))), "{read:?}");
                control.set_fail_read(false);
                let read = log.read_from(Offset::new(start), 100).unwrap();
                assert_eq!(read.len() as u64, 20 - start);
            }
        });
        assert_eq!(events, Vec::<String>::new());
    }

    #[test]
    fn a_fatal_fsync_during_a_roll_freezes_the_writer() {
        use crate::fault::FaultFs;
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        // Arm the sync failure, then append (never calling sync) until the active segment
        // fills and the next append must roll. The roll seals the old segment, whose fsync
        // now faults, freezing the writer from inside the roll path (not an explicit sync).
        control.set_fail_sync(true);
        let mut froze = false;
        for i in 0..30u8 {
            match log.append(&rec(&[i; 20])) {
                Ok(_) => {}
                Err(StorageError::WriterFrozen) => {
                    froze = true;
                    break;
                }
                Err(other) => panic!("a freezing roll must be fatal, got {other:?}"),
            }
        }
        assert!(froze, "a roll's seal fsync should have frozen the writer");
        // Frozen: not writable, and every further write and sync is the fatal WriterFrozen.
        assert!(!log.is_writable());
        assert!(matches!(
            log.append(&rec(b"x")),
            Err(StorageError::WriterFrozen)
        ));
        assert!(matches!(log.sync(), Err(StorageError::WriterFrozen)));
        // The only fsync attempt was the roll's, and it faulted, so nothing became durable:
        // the flush mark is unchanged at the start.
        assert_eq!(log.flushed_offset(), Offset::ZERO);
    }

    // --- The pipelined-sync-tier staging API (#1040): prepare/complete/freeze ---

    #[test]
    fn prepare_async_sync_on_a_frozen_writer_is_an_error_never_a_clean_none() {
        use crate::fault::FaultFs;
        // Freeze the writer through a REAL failed barrier (the exact state a dead disk leaves).
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        log.append(&rec(b"unsynced")).unwrap();
        control.set_fail_sync(true);
        assert!(matches!(log.sync(), Err(StorageError::WriterFrozen)));
        assert!(!log.is_writable());
        // The L1 conflation this API kills: a frozen writer also reports
        // `has_unsynced_records() == false`, so a clean-check-first implementation would return
        // `Ok(None)` here and the caller would treat a dead writer as a clean log — its parked
        // producers would never be fataled. Frozen MUST be a DISTINCT error outcome.
        assert!(!log.has_unsynced_records());
        assert!(
            matches!(log.prepare_async_sync(), Err(StorageError::WriterFrozen)),
            "a frozen writer must be Err, never a clean Ok(None)"
        );
        // The external-failure freeze reaches the same terminal state and stays an error too.
        log.freeze_after_external_failure("syncing failed", &"injected");
        assert!(matches!(
            log.prepare_async_sync(),
            Err(StorageError::WriterFrozen)
        ));
    }

    #[test]
    fn prepare_async_sync_on_a_clean_log_is_none() {
        let mut log = open_mem(LogConfig::default());
        // A fresh, never-appended log owes no barrier.
        assert!(log.prepare_async_sync().unwrap().is_none());
        // A fully-synced log owes no barrier either (clean, NOT frozen: the writer is live).
        log.append(&rec(b"payload")).unwrap();
        log.sync().unwrap();
        assert!(log.is_writable());
        assert!(log.prepare_async_sync().unwrap().is_none());
        // And a dirtied log owes exactly one: the three outcomes are distinct.
        log.append(&rec(b"more")).unwrap();
        assert!(log.prepare_async_sync().unwrap().is_some());
    }

    #[test]
    fn stage_then_complete_advances_both_heads_to_the_target_and_publishes_the_frontier() {
        let mut log = open_mem(LogConfig::default());
        // Build the off-actor read plane FIRST so the completion's frontier publish is observable.
        let plane = log.read_plane().unwrap();
        log.append(&rec(b"aaaa")).unwrap();
        log.append(&rec(b"bbbb")).unwrap();
        let meter_before = log.unsynced_bytes();
        assert_eq!(meter_before, 8, "two 4-byte payloads are at risk");

        let (file, ticket) = log.prepare_async_sync().unwrap().unwrap();
        // Staging touches NEITHER head (contrast `flush_no_sync`): nothing is visible or durable
        // until the external barrier RETURNS, and the byte meter still carries the exposure.
        assert_eq!(log.flushed_offset(), Offset::ZERO);
        assert_eq!(log.synced_offset(), Offset::ZERO);
        assert_eq!(log.unsynced_bytes(), meter_before);
        assert!(log.has_unsynced_records());
        assert_eq!(plane.flushed(), 0, "no frontier before the barrier returns");
        assert!(log.read_from(Offset::ZERO, 10).unwrap().is_empty());

        // The external covering barrier (what the flusher thread does), then the completion.
        file.sync_data().unwrap();
        log.complete_async_sync(&ticket);

        // Both heads advance EXACTLY to the snapshotted target, the meter retires the covered
        // bytes, the frontier is published, and the records are readable.
        assert_eq!(log.flushed_offset(), Offset::new(2));
        assert_eq!(log.synced_offset(), Offset::new(2));
        assert_eq!(log.unsynced_bytes(), 0);
        assert!(!log.has_unsynced_records());
        assert_eq!(
            plane.flushed(),
            2,
            "completion publishes the flushed frontier"
        );
        assert_eq!(log.read_from(Offset::ZERO, 10).unwrap().len(), 2);
        // Nothing further owed: the next prepare is a clean None.
        assert!(log.prepare_async_sync().unwrap().is_none());
    }

    #[test]
    fn the_byte_meter_stays_exact_across_overlapping_stage_complete_cycles() {
        let mut log = open_mem(LogConfig::default());
        // Cycle 1 stages record A (7 logical bytes)...
        log.append(&rec(b"aaaaaaa")).unwrap();
        assert_eq!(log.unsynced_bytes(), 7);
        let (_file1, t1) = log.prepare_async_sync().unwrap().unwrap();
        // ...record B (11 bytes) lands DURING the flight: the meter keeps accumulating and B is
        // outside t1's snapshot (dirty-at-sync-start).
        log.append(&rec(b"bbbbbbbbbbb")).unwrap();
        assert_eq!(log.unsynced_bytes(), 18);
        log.complete_async_sync(&t1);
        // t1 retires EXACTLY its own 7 covered bytes: B's 11 stay at risk until ITS barrier.
        assert_eq!(log.unsynced_bytes(), 11);
        assert_eq!(log.synced_offset(), Offset::new(1));
        assert_eq!(log.flushed_offset(), Offset::new(1));
        assert!(log.has_unsynced_records(), "B is still unsynced");
        // Cycle 2 covers B; after its completion the meter is exactly zero — no drift in either
        // direction across the overlapped cycles.
        let (_file2, t2) = log.prepare_async_sync().unwrap().unwrap();
        log.complete_async_sync(&t2);
        assert_eq!(log.unsynced_bytes(), 0);
        assert_eq!(log.synced_offset(), Offset::new(2));
        assert!(!log.has_unsynced_records());
    }

    #[test]
    fn a_stale_completion_after_an_intervening_inline_sync_is_a_full_no_op() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"aaaa")).unwrap();
        let (_file, stale) = log.prepare_async_sync().unwrap().unwrap();
        // An INLINE barrier (a Run job's `commit_batch`, a quiesce) overtakes the flight: it
        // covers everything, including a record appended after the stage.
        log.append(&rec(b"bbbb")).unwrap();
        log.sync().unwrap();
        assert_eq!(log.synced_offset(), Offset::new(2));
        assert_eq!(log.unsynced_bytes(), 0);
        // The late completion is a FULL no-op — applying it would REWIND the durable head to the
        // stale target and rewind is exactly what the all-or-nothing guard forbids.
        log.complete_async_sync(&stale);
        assert_eq!(log.synced_offset(), Offset::new(2), "no rewind");
        assert_eq!(log.flushed_offset(), Offset::new(2));
        assert_eq!(log.unsynced_bytes(), 0);
    }

    #[test]
    fn a_stale_completion_after_an_intervening_roll_is_a_full_no_op_including_the_byte_meter() {
        // The L2 regression: a mid-flight roll's seal is itself a covering barrier that advances
        // the heads and ZEROES the meter; the stale completion must then touch NOTHING — a
        // half-applied ticket subtracting its covered bytes on top would UNDERCOUNT the new
        // segment's live exposure forever.
        let mut log = open_mem(small_config());
        log.append(&rec(b"first")).unwrap();
        let (file, stale) = log.prepare_async_sync().unwrap().unwrap();
        // Force rolls while the barrier is "in flight": the 128-byte cap rolls within a few
        // 20-byte records, and each roll's seal advances both heads past the stale target.
        for i in 0..10u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        assert!(
            log.synced_offset() > Offset::new(1),
            "a roll's seal advanced the durable head past the stale target"
        );
        let synced_after_rolls = log.synced_offset();
        let flushed_after_rolls = log.flushed_offset();
        let meter_after_rolls = log.unsynced_bytes();
        assert!(
            meter_after_rolls > 0,
            "the new active segment carries live unsynced exposure the stale ticket must not touch"
        );
        let index_flushed_end = log
            .segment_indexes
            .borrow()
            .get(&log.active_id)
            .unwrap()
            .flushed_end;
        // The stray fdatasync on the SEALED old fd is harmless (the Arc kept it alive)...
        file.sync_data().unwrap();
        // ...and its completion is a FULL no-op: heads, byte meter, and index all untouched.
        log.complete_async_sync(&stale);
        assert_eq!(log.synced_offset(), synced_after_rolls);
        assert_eq!(log.flushed_offset(), flushed_after_rolls);
        assert_eq!(
            log.unsynced_bytes(),
            meter_after_rolls,
            "the meter must keep the NEW segment's exposure intact (no stale subtract)"
        );
        assert_eq!(
            log.segment_indexes
                .borrow()
                .get(&log.active_id)
                .unwrap()
                .flushed_end,
            index_flushed_end,
            "the new active index's flushed bound is untouched by the stale completion"
        );
        // The log is fully live afterwards: appends and real barriers keep working.
        log.append(&rec(b"after")).unwrap();
        log.sync().unwrap();
        assert_eq!(log.unsynced_bytes(), 0);
    }

    #[test]
    fn a_spill_during_the_flight_never_raises_flushed_end_past_the_staged_snapshot() {
        // The #1040 prep-review mutation gap: a record appended DURING a flight that crosses the
        // writer's 256 KiB spill bound flushes its bytes into the FILE (raising the resident
        // index's `valid_end`) while still un-fsynced. The late completion must raise the index's
        // flushed read bound to the ticket's SNAPSHOTTED `staged_valid_end` — never the current
        // `valid_end`, whose spilled tail the returned barrier did NOT cover. A mutant that reads
        // the live `valid_end` at completion instead of the snapshot fails here.
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"covered")).unwrap();
        let (file, ticket) = log.prepare_async_sync().unwrap().unwrap();
        let staged_end = log
            .segment_indexes
            .borrow()
            .get(&log.active_id)
            .unwrap()
            .valid_end;
        // The in-flight append: bigger than the spill bound, so its frame lands IN THE FILE now.
        let spill_payload = vec![0x7a_u8; 300 * 1024];
        log.append(&rec(&spill_payload)).unwrap();
        let valid_end_after_spill = log
            .segment_indexes
            .borrow()
            .get(&log.active_id)
            .unwrap()
            .valid_end;
        assert!(
            valid_end_after_spill > staged_end,
            "the spilled frame extended the appended prefix during the flight"
        );
        // The external barrier returns; the completion applies the SNAPSHOT, not the live end.
        file.sync_data().unwrap();
        log.complete_async_sync(&ticket);
        let idx_flushed_end = log
            .segment_indexes
            .borrow()
            .get(&log.active_id)
            .unwrap()
            .flushed_end;
        assert_eq!(
            idx_flushed_end, staged_end,
            "flushed_end raises to the ticket's dirty-at-sync-start snapshot ONLY (#537, INV-5)"
        );
        assert!(
            idx_flushed_end < valid_end_after_spill,
            "the spilled-but-unsynced tail stays outside the flushed read bound"
        );
        // Heads track the ticket target exactly: the spilled record is still unsynced.
        assert_eq!(log.synced_offset(), Offset::new(1));
        assert!(log.has_unsynced_records());
        // Its own barrier then covers the spilled tail and raises the bound to the full prefix.
        let (file2, t2) = log.prepare_async_sync().unwrap().unwrap();
        file2.sync_data().unwrap();
        log.complete_async_sync(&t2);
        assert_eq!(log.synced_offset(), Offset::new(2));
        assert_eq!(
            log.segment_indexes
                .borrow()
                .get(&log.active_id)
                .unwrap()
                .flushed_end,
            valid_end_after_spill,
            "the second completion raises the bound to the spilled frame's end"
        );
        assert_eq!(log.unsynced_bytes(), 0);
    }

    #[test]
    fn a_completion_on_a_frozen_writer_is_a_full_no_op() {
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"payload")).unwrap();
        let (_file, ticket) = log.prepare_async_sync().unwrap().unwrap();
        let meter_before = log.unsynced_bytes();
        // The barrier FAILED on the flusher: the caller freezes the writer, then (in a race) the
        // completion for an earlier Ok could still arrive — it must be a full no-op, because no
        // ack may ever be released past a failed barrier and a frozen writer's heads are final.
        log.freeze_after_external_failure("syncing failed", &"injected");
        assert!(!log.is_writable());
        log.complete_async_sync(&ticket);
        assert_eq!(log.synced_offset(), Offset::ZERO);
        assert_eq!(log.flushed_offset(), Offset::ZERO);
        assert_eq!(log.unsynced_bytes(), meter_before);
        // And the pipeline can never re-arm against the frozen writer.
        assert!(matches!(
            log.prepare_async_sync(),
            Err(StorageError::WriterFrozen)
        ));
    }

    #[test]
    fn a_ticket_with_a_mismatched_segment_id_skips_the_index_raise() {
        // The release-mode defensive arm of the completion's index raise: a ticket staged against
        // a DIFFERENT segment id must never touch the current active segment's resident index
        // (the heads/meter half still applies under the guard — this pins ONLY the index skip).
        let mut log = open_mem(LogConfig::default());
        log.append(&rec(b"aaaa")).unwrap();
        log.append(&rec(b"bbbb")).unwrap();
        let (_file, ticket) = log.prepare_async_sync().unwrap().unwrap();
        let mut mismatched = ticket;
        mismatched.segment_id = ticket.segment_id + 1;
        let index_flushed_end_before = log
            .segment_indexes
            .borrow()
            .get(&log.active_id)
            .unwrap()
            .flushed_end;
        log.complete_async_sync(&mismatched);
        // Heads and meter applied (the ticket is not stale)...
        assert_eq!(log.synced_offset(), Offset::new(2));
        assert_eq!(log.unsynced_bytes(), 0);
        // ...but the active index's flushed bound was NOT raised by a foreign-segment ticket.
        assert_eq!(
            log.segment_indexes
                .borrow()
                .get(&log.active_id)
                .unwrap()
                .flushed_end,
            index_flushed_end_before
        );
    }

    #[test]
    fn a_shared_file_handle_held_across_rolls_and_a_freeze_stays_harmless() {
        // The Arc'd-writer property the flusher relies on (#1040): a staged handle that outlives
        // the segment it was staged against (rolled away mid-flight) still accepts a barrier
        // call, never resurrects the writer, and never disturbs the successor segment.
        let mut log = open_mem(small_config());
        log.append(&rec(b"first")).unwrap();
        let (file, _ticket) = log.prepare_async_sync().unwrap().unwrap();
        for i in 0..10u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        // The clone still points at the (long-sealed) old fd: a stray barrier is a no-op Ok.
        file.sync_data().unwrap();
        // The log keeps operating normally on the successor segments.
        log.append(&rec(b"tail")).unwrap();
        log.sync().unwrap();
        assert!(log.is_writable());
        assert_eq!(log.unsynced_bytes(), 0);
        let total = log.read_from(Offset::ZERO, 100).unwrap().len();
        assert_eq!(total, 12);
    }

    #[test]
    fn read_three_segments_crossing_two_boundaries() {
        let mut log = open_mem(small_config());
        let n: usize = 20;
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i).unwrap(); 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 2, "three or more segments");
        let all = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(all.len(), n);
        // A read starting in an early segment and spanning into a later one.
        let mid = log.read_from(Offset::new(3), 12).unwrap();
        assert_eq!(mid.len(), 12);
        assert_eq!(mid[0].offset, Offset::new(3));
        assert_eq!(mid[11].offset, Offset::new(14));
    }

    #[test]
    fn recovery_reports_the_truncated_tail_bytes() {
        let mut log = open_mem(LogConfig::default());
        for i in 0..4u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        let fs = log.into_filesystem();

        // A clean reopen reports zero loss.
        let clean = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        assert_eq!(clean.recovered_truncated_bytes(), 0);
        assert!(
            clean.loss_report().is_empty(),
            "a clean recovery reports no loss"
        );
        assert_eq!(clean.flushed_offset(), Offset::new(4));
        let fs = clean.into_filesystem();

        // Tear three bytes off the last record: recovery drops the partial tail and reports
        // exactly the number of bytes it discarded (the pre-recovery length minus the
        // post-recovery length).
        let file = fs.open(&segment_file_name(0)).unwrap();
        let torn_len = file.len().unwrap() - 3;
        file.set_len(torn_len).unwrap();
        file.sync_data().unwrap();
        let torn = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        assert_eq!(
            torn.flushed_offset(),
            Offset::new(3),
            "the torn record is dropped"
        );
        let post_len = torn
            .filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .len()
            .unwrap();
        assert!(torn.recovered_truncated_bytes() > 0);
        assert_eq!(torn.recovered_truncated_bytes(), torn_len - post_len);

        // The same loss is also reported structurally (#120): one torn-tail event in segment
        // 0 whose byte span is exactly the dropped region and whose bytes agree with the raw
        // counter.
        let report = torn.loss_report();
        assert!(!report.is_empty());
        assert_eq!(report.events.len(), 1);
        let e = report.events[0];
        assert_eq!(e.reason_code, crate::loss::ReasonCode::TornTail);
        assert_eq!(e.segment_id, 0);
        assert_eq!(e.byte_offset_start, post_len);
        assert_eq!(e.byte_offset_end, torn_len);
        assert_eq!(e.bytes_skipped, torn.recovered_truncated_bytes());
        assert_eq!(
            report.total_bytes_skipped(),
            torn.recovered_truncated_bytes()
        );
        assert!(e.records_lost_estimate >= 1);
    }

    #[test]
    fn recovery_reports_a_corrupt_body_in_the_loss_report() {
        let mut log = open_mem(LogConfig::default());
        for i in 0..4u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        let fs = log.into_filesystem();

        // Flip the last byte of the segment (inside the last record's frame) so its body CRC
        // fails. The length is unchanged, so this is a corrupt body, not a torn tail.
        let file = fs.open(&segment_file_name(0)).unwrap();
        let mut bytes = file.snapshot();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();

        let recovered = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        // The three intact records survive. The damaged one keeps its offset and its bytes.
        assert_eq!(recovered.flushed_offset(), Offset::new(4));
        assert_eq!(recovered.read_from(Offset::ZERO, 9).unwrap().len(), 3);
        let report = recovered.loss_report();
        assert_eq!(report.events.len(), 1, "one event for the record");
        assert_eq!(
            report.events[0].reason_code,
            crate::loss::ReasonCode::CorruptRecordBody
        );
        assert_eq!(report.events[0].segment_id, 0);
        assert_eq!(report.events[0].records_lost_estimate, 1);
        assert_eq!(report.events[0].byte_offset_end, bytes.len() as u64);
        assert_eq!(recovered.recovered_truncated_bytes(), 0);
    }

    /// The file stays as it is, so that the next start and the offline tools still see what has happened.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn recovery_fails_closed_when_loss_exceeds_the_per_event_cap() {
        let cap = LossReport::PER_EVENT_BYTE_CAP;
        let mut log = open_mem(LogConfig::default());
        for i in 0..3u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        let end = log.active.as_ref().unwrap().write_pos();
        let fs = log.into_filesystem();
        let file = fs.open(&segment_file_name(0)).unwrap();
        let open = || Log::open(fs.clone(), ManualClock::new(), LogConfig::default());

        // No record begins like that, so nobody can say that a crash has left it there.
        let garbage = vec![0xff; usize::try_from(cap).unwrap() + 1];
        file.write_all_at(&garbage, end).unwrap();
        for _ in 0..2 {
            let Err(error) = open() else {
                panic!("the loss must be refused");
            };
            assert!(
                matches!(
                    error,
                    StorageError::ExcessiveRecoveryLoss(crate::loss::CapViolation::PerEvent {
                        bytes_skipped,
                        cap: over,
                    }) if (bytes_skipped, over) == (cap + 1, cap)
                ),
                "{error:?}"
            );
            assert_eq!(file.len().unwrap(), end + cap + 1);
        }

        file.set_len(end + cap).unwrap();
        assert_eq!(open().unwrap().next_offset(), Offset::new(3));
    }

    /// One percent of a small log is less than a single message.
    #[test]
    fn a_small_log_can_lose_a_message() {
        let mut log = open_mem(LogConfig::default());
        for i in 0..4u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        let fs = log.into_filesystem();
        let file = fs.open(&segment_file_name(0)).unwrap();
        let last_payload = file.len().unwrap() - (RECORD_TRAILER_LEN + 8) as u64;
        file.write_all_at(&[0xff], last_payload).unwrap();

        let log = Log::open(fs, ManualClock::new(), LogConfig::default()).unwrap();
        assert!(log.loss_report().data_loss_bytes() > 0);
        assert_eq!(log.next_offset(), Offset::new(4));
        assert_eq!(log.read_from(Offset::new(0), 10).unwrap().len(), 3);
    }

    #[test]
    fn read_exactly_at_the_flushed_minus_one_offset() {
        let mut log = open_mem(LogConfig::default());
        for i in 0..3u8 {
            log.append(&rec(&[i; 4])).unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.flushed_offset(), Offset::new(3));
        let records = log.read_from(Offset::new(2), 10).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].offset, Offset::new(2));
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn stdfs_read_across_segments() {
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::open(
            StdFs::new(dir.path().to_path_buf()),
            ManualClock::new(),
            small_config(),
        )
        .unwrap();
        let n: usize = 10;
        for i in 0..n {
            log.append(&rec(&[u8::try_from(i).unwrap(); 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 1);
        let records = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(records.len(), n);
        for (i, r) in records.iter().enumerate() {
            assert_eq!(r.offset, Offset::new(i as u64));
        }
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn rolling_and_recovery_on_a_real_directory() {
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();

        let mut log =
            Log::open(StdFs::new(root.clone()), ManualClock::new(), small_config()).unwrap();
        for i in 0..8u8 {
            log.append(&rec(&[i; 20])).unwrap();
            log.sync().unwrap();
        }
        let rolled_id = log.active_segment_id();
        assert!(rolled_id >= 1);
        drop(log);

        let mut log =
            Log::open(StdFs::new(root.clone()), ManualClock::new(), small_config()).unwrap();
        assert_eq!(log.active_segment_id(), rolled_id);
        assert_eq!(log.next_offset(), Offset::new(8));
        assert_eq!(log.append(&rec(b"more")).unwrap(), Offset::new(8));
        log.sync().unwrap();

        // Count across every segment that exists (the final append may have rolled
        // again, since the recovered active segment was already past the cap).
        let fs = StdFs::new(root.clone());
        let total: usize = segment_ids(&fs)
            .unwrap()
            .iter()
            .map(|id| read_back(&fs, *id).len())
            .sum();
        assert_eq!(total, 9);
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn stdfs_preallocation_extends_the_active_segment_and_recovery_is_silent() {
        // The PRODUCTION path end to end: `StdFile::preallocate` reserves blocks and advances the
        // active segment's LOGICAL length to the roll size (so the per-commit fdatasync is a pure
        // data flush), a kill + reopen recovers the records and truncates the unwritten zero tail
        // SILENTLY (no loss event, nothing quarantined), and the log keeps working.
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let cfg = LogConfig {
            max_segment_bytes: 64 * 1024,
            ..LogConfig::default()
        };
        let mut log = Log::open(StdFs::new(root.clone()), ManualClock::new(), cfg).unwrap();
        log.append(&rec(b"one")).unwrap();
        log.append(&rec(b"two")).unwrap();
        log.sync().unwrap();
        let seg0_len = StdFs::new(root.clone())
            .open(&segment_file_name(0))
            .unwrap()
            .len()
            .unwrap();
        assert_eq!(
            seg0_len, cfg.max_segment_bytes,
            "the active segment is logically extended to the roll size"
        );
        // A kill + reopen: the crash shape every preallocated broker leaves behind.
        drop(log);
        let mut log = Log::open(StdFs::new(root.clone()), ManualClock::new(), cfg).unwrap();
        assert_eq!(log.next_offset(), Offset::new(2), "both records recovered");
        assert!(
            log.loss_report().events.is_empty(),
            "the unwritten zero tail is not loss"
        );
        assert_eq!(log.recovered_truncated_bytes(), 0);
        assert!(
            StdFs::new(root.clone())
                .open(&segment_file_name(0))
                .unwrap()
                .len()
                .unwrap()
                < cfg.max_segment_bytes,
            "the zero tail was truncated at recovery"
        );
        // The resumed writer appends and syncs cleanly.
        assert_eq!(log.append(&rec(b"three")).unwrap(), Offset::new(2));
        log.sync().unwrap();
        assert_eq!(read_back(log.filesystem(), 0).len(), 3);
    }

    // ---- direct io-mode (the SAFE T1 O_DIRECT tier), end to end over a real StdFs ----
    // These run on every unix target (macOS included): `DirectFile`'s bytes are platform-independent
    // (only the O_DIRECT cache-bypass is Linux-specific, and it does not change the recovered image),
    // so the whole segment/roll/seal/recovery machinery is exercised over the direct backend here;
    // the physical-device durability + the actual O_DIRECT flag are validated by the t4g step.

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn direct_io_mode_recovers_every_acked_record_across_rolls() {
        // The crash-consistency tooth: append+sync a record stream that ROLLS across several
        // segments in direct mode (so the written pre-format + O_DIRECT appends + seal all run), then
        // kill + reopen (still direct) and assert every acked record recovered, in order, with NO
        // loss event and no torn block.
        use crate::fs::StdFs;
        use crate::substrate::ResolvedIoMode;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let open = |root: std::path::PathBuf| {
            Log::open(
                StdFs::with_io_mode(root, ResolvedIoMode::Direct),
                ManualClock::new(),
                small_config(),
            )
            .unwrap()
        };
        let mut log = open(root.clone());
        let n = 24u8;
        for i in 0..n {
            log.append(&rec(&[i; 20])).unwrap();
            log.sync().unwrap();
        }
        assert!(
            log.active_segment_id() >= 2,
            "the stream rolled across several segments"
        );
        drop(log); // an unclean kill (the segment files stay as the O_DIRECT writes left them)

        let log = open(root.clone());
        assert_eq!(
            log.next_offset(),
            Offset::new(u64::from(n)),
            "every acked record recovered"
        );
        assert!(
            log.loss_report().events.is_empty(),
            "no loss on a clean direct-mode restart"
        );
        assert_eq!(log.recovered_truncated_bytes(), 0);
        let records = log.read_from(Offset::ZERO, 1000).unwrap();
        assert_eq!(records.len(), usize::from(n));
        for (i, r) in records.iter().enumerate() {
            assert_eq!(r.offset, Offset::new(i as u64));
            assert_eq!(&r.payload[..], &[u8::try_from(i).unwrap(); 20][..]);
        }
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn direct_and_buffered_produce_identical_sealed_bytes_and_recovered_state() {
        // The metamorphic byte-identity proof (spec §7): the SAME record stream through a BUFFERED
        // log and a DIRECT log yields byte-identical SEALED segment images and identical recovered
        // records. If the bytes are identical, recovery (and the conformance gate) are mode-agnostic
        // by construction.
        use crate::fs::StdFs;
        use crate::substrate::ResolvedIoMode;
        let base = tempfile::tempdir().unwrap();
        let buf_root = base.path().join("buffered");
        let dir_root = base.path().join("direct");
        std::fs::create_dir(&buf_root).unwrap();
        std::fs::create_dir(&dir_root).unwrap();

        let run = |fs: StdFs| {
            let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
            for i in 0..24u8 {
                log.append(&rec(&[i; 20])).unwrap();
                log.sync().unwrap();
            }
            log.active_segment_id()
        };
        let buf_active = run(StdFs::new(buf_root.clone()));
        let dir_active = run(StdFs::with_io_mode(
            dir_root.clone(),
            ResolvedIoMode::Direct,
        ));
        assert_eq!(buf_active, dir_active, "both modes roll at the same points");

        // Every SEALED segment (all but the active one) is byte-identical between the two modes.
        let buf_fs = StdFs::new(buf_root.clone());
        let dir_fs = StdFs::new(dir_root.clone()); // read back in BUFFERED mode: a sealed segment is exact
        for id in 0..buf_active {
            let name = segment_file_name(id);
            let bf = buf_fs.open(&name).unwrap();
            let df = dir_fs.open(&name).unwrap();
            let bl = bf.len().unwrap();
            let dl = df.len().unwrap();
            assert_eq!(
                bl, dl,
                "sealed segment {id} lengths differ (buffered {bl}, direct {dl})"
            );
            let mut b = vec![0u8; usize::try_from(bl).unwrap()];
            let mut d = vec![0u8; usize::try_from(dl).unwrap()];
            bf.read_exact_at(&mut b, 0).unwrap();
            df.read_exact_at(&mut d, 0).unwrap();
            assert_eq!(
                b, d,
                "sealed segment {id} bytes differ between buffered and direct"
            );
        }

        // And the recovered record streams are identical.
        let recovered = |root: std::path::PathBuf| {
            let log = Log::open(StdFs::new(root), ManualClock::new(), small_config()).unwrap();
            log.read_from(Offset::ZERO, 1000)
                .unwrap()
                .iter()
                .map(|r| (r.offset, r.payload.to_vec()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            recovered(buf_root),
            recovered(dir_root),
            "recovered state differs across modes"
        );
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn direct_io_mode_torn_tail_is_dropped_and_acked_records_survive() {
        // A torn/garbage tail block past the acked frontier (a crash mid-append that left partial,
        // non-frame bytes) must be caught by the frame CRC on recovery and dropped — never accepted
        // as data — while every acked record survives. We simulate the torn write by stamping
        // non-frame garbage just past the durable frontier of the active segment.
        use crate::fs::StdFs;
        use crate::io::StdFile;
        use crate::substrate::ResolvedIoMode;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let mut log = Log::open(
            StdFs::with_io_mode(root.clone(), ResolvedIoMode::Direct),
            ManualClock::new(),
            small_config(),
        )
        .unwrap();
        for i in 0..3u8 {
            log.append(&rec(&[i; 20])).unwrap();
            log.sync().unwrap(); // acked
        }
        let acked = log.next_offset();
        let active = log.active_segment_id();
        drop(log);

        // Stamp garbage at the TRUE frame boundary (the scan's `valid_end`, one past record 2's
        // complete frame — NOT `last_nonzero_end`, which can point INSIDE a frame that ends in zero
        // bytes), exactly as a crash mid-4th-append would leave a torn, non-frame tail.
        let name = segment_file_name(active);
        let frontier = SegmentReader::open(StdFile::open(&root.join(&name)).unwrap())
            .unwrap()
            .scan()
            .unwrap()
            .valid_end;
        let raw = StdFile::open(&root.join(&name)).unwrap();
        raw.write_all_at(&[0xAB; 48], frontier).unwrap();
        raw.sync_all().unwrap();
        drop(raw);

        // Recover: the acked records survive, the torn tail is dropped (not accepted as a record).
        let log = Log::open(
            StdFs::with_io_mode(root.clone(), ResolvedIoMode::Direct),
            ManualClock::new(),
            small_config(),
        )
        .unwrap();
        assert_eq!(
            log.next_offset(),
            acked,
            "no acked record lost, no torn block accepted"
        );
        assert_eq!(log.read_from(Offset::ZERO, 100).unwrap().len(), 3);
    }

    // Fills a small-segment log with `n` single-byte records (each `payload` byte `i`), synced,
    // and returns it rolled across several segments so the reaper has sealed predecessors.
    fn rolled_log(n: u8) -> Log<InMemoryFs, ManualClock> {
        let mut log = open_mem(small_config());
        for i in 0..n {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 2, "should span 3+ segments");
        log
    }

    #[test]
    fn reap_with_a_zero_bound_is_unlimited_and_reaps_nothing() {
        // max_retained_bytes == 0 means UNLIMITED: the reaper is off (the default), so even a
        // fully-consumed multi-segment log keeps every segment.
        let mut log = rolled_log(16);
        let before = log.durable_record_bytes();
        let segs_before = segment_ids(log.filesystem()).unwrap();
        let outcome = log.reap_to_size(0, u64::MAX).unwrap();
        assert_eq!(
            outcome,
            ReapOutcome::default(),
            "a zero bound reaps nothing"
        );
        assert_eq!(log.durable_record_bytes(), before);
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);
    }

    #[test]
    fn reap_with_a_bound_larger_than_the_log_reaps_nothing() {
        // A bound above the whole log's durable bytes never trips, even with everything consumed.
        let mut log = rolled_log(16);
        let total = log.durable_record_bytes();
        let segs_before = segment_ids(log.filesystem()).unwrap();
        let outcome = log.reap_to_size(total + 1_000_000, u64::MAX).unwrap();
        assert_eq!(outcome, ReapOutcome::default());
        assert_eq!(log.durable_record_bytes(), total);
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);
    }

    #[test]
    fn reap_deletes_oldest_consumed_segments_until_under_the_bound() {
        // Everything consumed (protect at the head), a bound far below the log: the reaper deletes
        // the oldest sealed segments one at a time until the durable total is at or below the
        // bound, never touching the active segment.
        let mut log = rolled_log(20);
        let head = log.next_offset().get();
        let active_id = log.active_segment_id();
        let bytes_before = log.durable_record_bytes();
        let one_record = bytes_before / 20; // 20 equal records
                                            // Aim for roughly two records' worth of headroom; the reaper overshoots downward by
                                            // whole sealed segments, so the result is at or under the bound.
        let bound = 2 * one_record;

        let outcome = log.reap_to_size(bound, head).unwrap();
        assert!(outcome.segments_reaped >= 1, "should have reaped a segment");
        assert!(
            log.durable_record_bytes() <= bound,
            "the log is brought to or under the bound ({} <= {bound})",
            log.durable_record_bytes()
        );
        // The active segment is never reaped: it still exists and is still the active id.
        assert_eq!(log.active_segment_id(), active_id);
        assert!(log
            .filesystem()
            .exists(&segment_file_name(active_id))
            .unwrap());
        // bytes_reaped equals exactly how much durable_record_bytes dropped.
        assert_eq!(
            outcome.bytes_reaped,
            bytes_before - log.durable_record_bytes()
        );
        // The reaped oldest segments are gone from disk; the surviving prefix starts above 0.
        let surviving = segment_ids(log.filesystem()).unwrap();
        assert!(
            !surviving.contains(&0),
            "segment 0 was reaped, so the surviving prefix starts above 0: {surviving:?}"
        );
        // The number of segments dropped from the directory matches the reported count.
        assert_eq!(
            (active_id + 1) - surviving.len() as u64,
            outcome.segments_reaped
        );
    }

    #[test]
    fn reap_never_deletes_a_segment_above_the_protect_floor() {
        // A protect floor of 0 means no consumer has committed anything, so NOTHING may be
        // reaped even though the log is far over a tiny bound. This is the consumer-safety rule.
        let mut log = rolled_log(20);
        let before = log.durable_record_bytes();
        let segs_before = segment_ids(log.filesystem()).unwrap();
        let outcome = log.reap_to_size(1, 0).unwrap();
        assert_eq!(
            outcome,
            ReapOutcome::default(),
            "a zero protect floor protects every record"
        );
        assert_eq!(log.durable_record_bytes(), before);
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);
    }

    #[test]
    fn reap_stops_at_the_first_segment_not_fully_consumed() {
        // The protect floor sits inside the SECOND segment: only the first segment is fully
        // consumed (ends at segments[1].base <= protect), so exactly one segment is reaped even
        // though the bound is tiny, because the next segment is not fully consumed.
        let mut log = rolled_log(20);
        let ids = segment_ids(log.filesystem()).unwrap();
        // segments[1].base_offset is the count of records in segment 0.
        let seg0_records = read_back(log.filesystem(), ids[0]).len() as u64;
        // Protect exactly at segments[1].base: segment 0 (records < that) is reapable, segment 1
        // (it begins at the floor, so it holds a record AT the floor) is not.
        let protect = seg0_records;
        let bytes_before = log.durable_record_bytes();
        let outcome = log.reap_to_size(1, protect).unwrap();
        assert_eq!(
            outcome.segments_reaped, 1,
            "only segment 0 is fully consumed"
        );
        // Segment 0 is gone; segment 1 and the rest survive.
        assert!(!log.filesystem().exists(&segment_file_name(ids[0])).unwrap());
        assert!(log.filesystem().exists(&segment_file_name(ids[1])).unwrap());
        assert_eq!(
            log.durable_record_bytes(),
            bytes_before - outcome.bytes_reaped
        );
    }

    #[test]
    fn reap_never_deletes_the_active_segment_even_fully_consumed_and_over_bound() {
        // A single-segment log (only the active segment) over a tiny bound, everything consumed:
        // the active segment is never reaped, so nothing happens.
        let mut log = open_mem(LogConfig::default());
        for i in 0..4u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.active_segment_id(), 0, "still a single segment");
        let before = log.durable_record_bytes();
        let outcome = log.reap_to_size(1, log.next_offset().get()).unwrap();
        assert_eq!(outcome, ReapOutcome::default());
        assert_eq!(log.durable_record_bytes(), before);
        assert!(log.filesystem().exists(&segment_file_name(0)).unwrap());
    }

    #[test]
    fn after_a_reap_a_reopen_recovers_the_remaining_contiguous_chain() {
        // The durability-critical assertion: after a reap deletes a prefix of sealed segments,
        // reopening the data dir recovers the remaining contiguous chain from a NON-ZERO start,
        // the head/offsets are correct, the reaped records are gone, and the survivors read back.
        let mut log = rolled_log(20);
        let head = log.next_offset().get();
        let one_record = log.durable_record_bytes() / 20;
        let outcome = log.reap_to_size(3 * one_record, head).unwrap();
        assert!(outcome.segments_reaped >= 1);
        let oldest_surviving_base = {
            // The first surviving segment's base is the lowest offset still present.
            let ids = segment_ids(log.filesystem()).unwrap();
            SegmentReader::open(log.filesystem().open(&segment_file_name(ids[0])).unwrap())
                .unwrap()
                .header()
                .base_offset
        };
        let live_bytes = log.durable_record_bytes();
        let fs = log.into_filesystem();

        // Reopen: recovery accepts the non-zero start and rebuilds the chain.
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset().get(), head, "head is unchanged");
        assert_eq!(reopened.flushed_offset().get(), head);
        // The recomputed durable total equals the live total after the reap (byte accounting
        // survives a round trip).
        assert_eq!(reopened.durable_record_bytes(), live_bytes);
        // The reaped records are gone: a read below the oldest surviving base is out of range.
        let err = reopened.read_from(Offset::ZERO, 10).unwrap_err();
        assert!(
            matches!(err, StorageError::OffsetOutOfRange { requested: 0, oldest } if oldest == oldest_surviving_base.get())
        );
        // The un-reaped records still read correctly, contiguous from the surviving base to head.
        let survivors = reopened.read_from(oldest_surviving_base, 1000).unwrap();
        assert_eq!(survivors.len() as u64, head - oldest_surviving_base.get());
        for (i, r) in survivors.iter().enumerate() {
            assert_eq!(
                r.offset,
                Offset::new(oldest_surviving_base.get() + i as u64)
            );
        }
    }

    #[test]
    fn sealed_record_bytes_after_a_reap_matches_a_fresh_reopen() {
        // Cross-check the in-place running total against a fresh reopen's recomputed value, so the
        // decrement is provably exact (not merely self-consistent).
        let mut log = rolled_log(24);
        let one_record = log.durable_record_bytes() / 24;
        log.reap_to_size(4 * one_record, log.next_offset().get())
            .unwrap();
        let live = log.durable_record_bytes();
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(
            reopened.durable_record_bytes(),
            live,
            "the running total equals the recomputed total after a reap"
        );
    }

    #[test]
    fn a_reap_followed_by_a_power_loss_yields_a_valid_log() {
        // Crash-safety: the reap dir-synced each removal, so a power loss after it does NOT
        // resurrect a reaped segment and does NOT break the chain. A simulated power loss then a
        // reopen must yield a valid log with the same surviving chain.
        let mut log = rolled_log(20);
        let head = log.next_offset().get();
        let one_record = log.durable_record_bytes() / 20;
        let outcome = log.reap_to_size(3 * one_record, head).unwrap();
        assert!(outcome.segments_reaped >= 1);
        let surviving = segment_ids(log.filesystem()).unwrap();
        let live_bytes = log.durable_record_bytes();

        // A power loss now: the durably-removed segments stay removed (the reap dir-synced).
        log.filesystem().simulate_power_loss();
        assert_eq!(
            segment_ids(log.filesystem()).unwrap(),
            surviving,
            "no reaped segment is resurrected by a power loss"
        );
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset().get(), head);
        assert_eq!(reopened.durable_record_bytes(), live_bytes);
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn reap_and_recovery_on_a_real_directory() {
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let mut log =
            Log::open(StdFs::new(root.clone()), ManualClock::new(), small_config()).unwrap();
        for i in 0..20u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 2);
        let head = log.next_offset().get();
        let one_record = log.durable_record_bytes() / 20;
        let outcome = log.reap_to_size(3 * one_record, head).unwrap();
        assert!(outcome.segments_reaped >= 1, "should reap on a real dir");
        let live_bytes = log.durable_record_bytes();
        drop(log);

        // Reopen the real directory: recovery rebuilds the survivors from a non-zero start.
        let reopened =
            Log::open(StdFs::new(root.clone()), ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset().get(), head);
        assert_eq!(reopened.durable_record_bytes(), live_bytes);
    }

    // ---- Forced (disk-full drop-oldest) reap tests (refs #82, #84) ----

    #[test]
    fn earliest_offset_starts_at_zero_and_rises_after_a_reap() {
        // A fresh log's earliest retained offset is 0; after the oldest segment is forced out it
        // rises to the new oldest segment's base.
        let mut log = rolled_log(20);
        assert_eq!(log.earliest_offset(), Offset::ZERO, "nothing reaped yet");
        let ids = segment_ids(log.filesystem()).unwrap();
        let seg1_base = read_back(log.filesystem(), ids[0]).len() as u64;
        log.reap_oldest_forced().unwrap().expect("a segment exists");
        assert_eq!(
            log.earliest_offset(),
            Offset::new(seg1_base),
            "earliest rises to the second segment's base"
        );
    }

    #[test]
    fn reap_oldest_forced_deletes_the_oldest_below_any_protect_offset() {
        // The force-reaper IGNORES consumer-safety: with NOTHING consumed (a protect floor of 0
        // would block the consumer-safe reaper entirely), it still deletes the oldest sealed
        // segment, updates both running totals by exactly that segment's amounts, and reports them.
        let mut log = rolled_log(20);
        let ids = segment_ids(log.filesystem()).unwrap();
        let active_id = log.active_segment_id();
        let bytes_before = log.durable_record_bytes();
        let count_before = log.durable_record_count();
        let seg0_records = read_back(log.filesystem(), ids[0]).len() as u64;

        let outcome = log
            .reap_oldest_forced()
            .unwrap()
            .expect("the oldest sealed segment is force-reaped");
        assert_eq!(outcome.segments_reaped, 1, "exactly one segment forced out");
        // Segment 0 is gone even though no consumer has consumed it; the active segment is intact.
        assert!(!log.filesystem().exists(&segment_file_name(ids[0])).unwrap());
        assert_eq!(log.active_segment_id(), active_id);
        assert!(log
            .filesystem()
            .exists(&segment_file_name(active_id))
            .unwrap());
        // Both running totals dropped by exactly the reaped segment's amounts.
        assert_eq!(
            log.durable_record_bytes(),
            bytes_before - outcome.bytes_reaped
        );
        assert_eq!(log.durable_record_count(), count_before - seg0_records);
        // The earliest retained offset is now the second segment's base.
        assert_eq!(log.earliest_offset(), Offset::new(seg0_records));
    }

    #[test]
    fn reap_oldest_forced_never_reaps_the_active_segment() {
        // A single-segment log (only the active segment): the force-reaper returns None and
        // reclaims nothing, so a single in-flight set cannot wedge the log empty.
        let mut log = open_mem(LogConfig::default());
        for i in 0..4u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.active_segment_id(), 0, "still a single segment");
        let before = log.durable_record_bytes();
        let count_before = log.durable_record_count();
        assert_eq!(
            log.reap_oldest_forced().unwrap(),
            None,
            "nothing to force out"
        );
        assert_eq!(log.durable_record_bytes(), before, "nothing reaped");
        assert_eq!(log.durable_record_count(), count_before);
        assert!(log.filesystem().exists(&segment_file_name(0)).unwrap());
    }

    #[test]
    fn repeated_forced_reaps_stop_at_the_last_remaining_active_segment() {
        // Forcing out the oldest segment repeatedly drains the whole sealed prefix but always
        // stops once only the active segment remains (a bounded loop never wedges the log empty).
        let mut log = rolled_log(20);
        let active_id = log.active_segment_id();
        let mut reaped = 0u64;
        while let Some(outcome) = log.reap_oldest_forced().unwrap() {
            reaped += outcome.segments_reaped;
            assert!(
                reaped <= active_id,
                "cannot reap more than the sealed prefix"
            );
        }
        // Only the active segment is left; it is never reaped.
        assert_eq!(segment_ids(log.filesystem()).unwrap(), vec![active_id]);
        assert_eq!(reaped, active_id, "every sealed predecessor was forced out");
        // The earliest retained offset is now the active segment's base.
        let active_base = SegmentReader::open(
            log.filesystem()
                .open(&segment_file_name(active_id))
                .unwrap(),
        )
        .unwrap()
        .header()
        .base_offset;
        assert_eq!(log.earliest_offset(), active_base);
    }

    #[test]
    fn forced_totals_match_a_fresh_reopen_and_recover_the_remaining_chain() {
        // The durability-critical cross-check: after force-reaping a prefix, the in-place running
        // byte and count totals equal a fresh reopen's recomputed values, the reopen recovers the
        // remaining contiguous chain from a non-zero start, and the reaped records are gone.
        let mut log = rolled_log(20);
        let head = log.next_offset().get();
        log.reap_oldest_forced().unwrap().unwrap();
        log.reap_oldest_forced().unwrap().unwrap();
        let live_bytes = log.durable_record_bytes();
        let live_count = log.durable_record_count();
        let oldest_surviving_base = log.earliest_offset();
        assert!(oldest_surviving_base.get() > 0, "reaped a non-empty prefix");
        let fs = log.into_filesystem();

        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset().get(), head, "head is unchanged");
        assert_eq!(
            reopened.durable_record_bytes(),
            live_bytes,
            "byte total survives a reopen"
        );
        assert_eq!(
            reopened.durable_record_count(),
            live_count,
            "count total survives a reopen"
        );
        assert_eq!(reopened.earliest_offset(), oldest_surviving_base);
        // The reaped records are gone: a read below the oldest surviving base is out of range.
        let err = reopened.read_from(Offset::ZERO, 10).unwrap_err();
        assert!(matches!(
            err,
            StorageError::OffsetOutOfRange { requested: 0, oldest } if oldest == oldest_surviving_base.get()
        ));
        // The survivors read back contiguous from the surviving base to the head.
        let survivors = reopened.read_from(oldest_surviving_base, 1000).unwrap();
        assert_eq!(survivors.len() as u64, head - oldest_surviving_base.get());
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn forced_reap_then_power_loss_keeps_the_segment_gone() {
        // Crash-safety on a real directory: the forced reap unlink + dir-sync makes the removal
        // durable, so a power loss after it does NOT resurrect the reaped segment, and a reopen
        // rebuilds the same surviving chain with the same totals.
        use crate::fs::StdFs;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let mut log =
            Log::open(StdFs::new(root.clone()), ManualClock::new(), small_config()).unwrap();
        for i in 0..20u8 {
            log.append(&rec(&[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 2);
        let head = log.next_offset().get();
        log.reap_oldest_forced().unwrap().unwrap();
        let surviving = segment_ids(log.filesystem()).unwrap();
        let live_bytes = log.durable_record_bytes();
        let live_count = log.durable_record_count();
        drop(log);

        // Reopen the real directory: the durably-removed segment stays removed and the chain rebuilds.
        let reopened =
            Log::open(StdFs::new(root.clone()), ManualClock::new(), small_config()).unwrap();
        assert_eq!(segment_ids(reopened.filesystem()).unwrap(), surviving);
        assert_eq!(reopened.next_offset().get(), head);
        assert_eq!(reopened.durable_record_bytes(), live_bytes);
        assert_eq!(reopened.durable_record_count(), live_count);
    }

    // ---- Count-, time-, and composed-retention tests (refs #13, #80) ----

    use std::sync::Arc;

    // Opens a small-segment log over a shared `ManualClock` the caller can drive (for age tests).
    fn open_mem_clock(clock: Arc<ManualClock>) -> Log<InMemoryFs, Arc<ManualClock>> {
        Log::open(InMemoryFs::new(), clock, small_config()).unwrap()
    }

    #[test]
    fn count_retention_reaps_oldest_until_under_the_bound() {
        // With max_messages set and everything consumed, producing past it reaps the OLDEST sealed
        // segments until the total record count is at or under the bound; never the active segment,
        // never below the protect floor.
        let mut log = rolled_log(20);
        let head = log.next_offset().get();
        let active_id = log.active_segment_id();
        assert_eq!(log.durable_record_count(), 20, "all 20 records counted");
        let bounds = RetentionBounds {
            max_messages: 6,
            ..RetentionBounds::default()
        };
        let outcome = log.reap(bounds, head).unwrap();
        assert!(outcome.segments_reaped >= 1, "reaped at least one segment");
        assert!(
            log.durable_record_count() <= 6,
            "count brought to or under the bound: {} <= 6",
            log.durable_record_count()
        );
        // The active segment is never reaped.
        assert_eq!(log.active_segment_id(), active_id);
        assert!(log
            .filesystem()
            .exists(&segment_file_name(active_id))
            .unwrap());
        // The oldest segments are gone; the surviving prefix starts above offset 0.
        let surviving = segment_ids(log.filesystem()).unwrap();
        assert!(!surviving.contains(&0), "segment 0 reaped: {surviving:?}");
    }

    #[test]
    fn count_retention_never_reaps_below_the_protect_floor() {
        // A zero protect floor pins every record; even far over the count bound, nothing is reaped.
        let mut log = rolled_log(20);
        let before = log.durable_record_count();
        let segs_before = segment_ids(log.filesystem()).unwrap();
        let bounds = RetentionBounds {
            max_messages: 1,
            ..RetentionBounds::default()
        };
        let outcome = log.reap(bounds, 0).unwrap();
        assert_eq!(
            outcome,
            ReapOutcome::default(),
            "protect floor 0 reaps nothing"
        );
        assert_eq!(log.durable_record_count(), before);
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);
    }

    #[test]
    fn count_retention_after_a_reap_matches_a_fresh_reopen() {
        // The running total count decrements by exactly the reaped segments' counts, cross-checked
        // against a fresh reopen's recomputed count.
        let mut log = rolled_log(24);
        let bounds = RetentionBounds {
            max_messages: 8,
            ..RetentionBounds::default()
        };
        log.reap(bounds, log.next_offset().get()).unwrap();
        let live_count = log.durable_record_count();
        let live_bytes = log.durable_record_bytes();
        let fs = log.into_filesystem();
        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(
            reopened.durable_record_count(),
            live_count,
            "the running count equals the recomputed count after a reap"
        );
        assert_eq!(
            reopened.durable_record_bytes(),
            live_bytes,
            "bytes also exact"
        );
    }

    #[test]
    fn age_retention_reaps_a_fully_aged_segment_and_advances_with_the_clock() {
        // A segment is age-eligible only when its MAXIMUM record timestamp is older than
        // now - max_age. Old segments are reaped first; a recent record in a later segment must NOT
        // make it eligible; advancing the clock makes more segments eligible.
        let clock = Arc::new(ManualClock::new());
        let mut log = open_mem_clock(Arc::clone(&clock));
        // Fill several segments with OLD records (timestamp 100), then a batch of NEW records
        // (timestamp 10_000) so the newest segments are not yet aged.
        for i in 0..10u8 {
            log.append(&rec_at(100, &[i; 20])).unwrap();
        }
        for i in 0..10u8 {
            log.append(&rec_at(10_000, &[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 2, "spans several segments");
        let head = log.next_offset().get();
        let segs_before = segment_ids(log.filesystem()).unwrap().len();
        let count_before = log.durable_record_count();

        // now = 5_000, max_age = 1_000: a segment is eligible iff max_ts < 4_000. The old segments
        // (max_ts 100) qualify; any segment holding a 10_000-ts record does not.
        let bounds = RetentionBounds {
            max_age_ms: 1_000,
            ..RetentionBounds::default()
        };
        clock.set_unix_millis(5_000);
        let outcome = log.reap(bounds, head).unwrap();
        assert!(
            outcome.segments_reaped >= 1,
            "the aged-out old segments are reaped"
        );
        let segs_after_first = segment_ids(log.filesystem()).unwrap().len();
        assert!(segs_after_first < segs_before, "some old segments reaped");
        // The 10 NEW records all survive: no segment holding a 10_000-ts record was reaped.
        let surviving_records: u64 = segment_ids(log.filesystem())
            .unwrap()
            .iter()
            .map(|id| read_back(log.filesystem(), *id).len() as u64)
            .sum();
        assert!(
            surviving_records >= 10,
            "the 10 new records survive at clock 5_000: {surviving_records}"
        );
        // A second pass at the SAME clock reaps nothing more (the new segments are not yet aged).
        assert_eq!(
            log.reap(bounds, head).unwrap(),
            ReapOutcome::default(),
            "no further reap until the clock advances"
        );

        // Advance past the new records' age: now everything below the head is older than
        // now - max_age, so the reaper trims down toward the active segment.
        clock.set_unix_millis(20_000);
        let outcome2 = log.reap(bounds, head).unwrap();
        assert!(
            outcome2.segments_reaped >= 1,
            "advancing the clock makes the previously-too-new segments eligible"
        );
        assert!(
            log.durable_record_count() < count_before,
            "the total count dropped as segments were reaped over time"
        );
        // The active segment always survives.
        assert!(log
            .filesystem()
            .exists(&segment_file_name(log.active_segment_id()))
            .unwrap());
    }

    #[test]
    fn age_retention_uses_the_max_timestamp_not_the_min() {
        // A segment with one OLD record and one RECENT record must NOT be reaped: the max
        // timestamp (the recent one) is not past the bound, even though an old record precedes it.
        let clock = Arc::new(ManualClock::new());
        // A segment cap that holds exactly two of these records, so the first segment carries one
        // old and one recent record.
        let cfg = LogConfig {
            max_segment_bytes: 200,
            max_total_bytes: 0,
            ..LogConfig::default()
        };
        let mut log = Log::open(InMemoryFs::new(), Arc::clone(&clock), cfg).unwrap();
        // Segment 0: an old record (ts 100) then a recent record (ts 9_000).
        log.append(&rec_at(100, &[0u8; 20])).unwrap();
        log.append(&rec_at(9_000, &[1u8; 20])).unwrap();
        // Force a roll by producing more so segment 0 is sealed with max_ts 9_000.
        for i in 0..6u8 {
            log.append(&rec_at(9_000, &[i; 20])).unwrap();
        }
        log.sync().unwrap();
        assert!(log.active_segment_id() >= 1, "segment 0 is sealed");
        let head = log.next_offset().get();
        let segs_before = segment_ids(log.filesystem()).unwrap();

        // now = 5_000, max_age = 1_000: eligible iff max_ts < 4_000. Segment 0's max_ts is 9_000,
        // so it is NOT eligible despite holding an old record. Nothing is reaped.
        clock.set_unix_millis(5_000);
        let bounds = RetentionBounds {
            max_age_ms: 1_000,
            ..RetentionBounds::default()
        };
        let outcome = log.reap(bounds, head).unwrap();
        assert_eq!(
            outcome,
            ReapOutcome::default(),
            "a segment whose MAX timestamp is recent is not reaped (max, not min)"
        );
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);

        // Advance past the recent record's age: now max_ts 9_000 < now - max_age, so it is reaped.
        clock.set_unix_millis(11_000);
        let outcome2 = log.reap(bounds, head).unwrap();
        assert!(
            outcome2.segments_reaped >= 1,
            "once even the newest record has aged out, the segment is reaped"
        );
    }

    #[test]
    fn age_retention_recomputes_after_a_reopen() {
        // The per-segment max timestamp is recomputed at recovery, so the age reaper behaves
        // identically after a reopen.
        let clock = Arc::new(ManualClock::new());
        let mut log = open_mem_clock(Arc::clone(&clock));
        for i in 0..10u8 {
            log.append(&rec_at(100, &[i; 20])).unwrap();
        }
        for i in 0..10u8 {
            log.append(&rec_at(10_000, &[i; 20])).unwrap();
        }
        log.sync().unwrap();
        let head = log.next_offset().get();
        let fs = log.into_filesystem();

        // Reopen over a fresh clock set to 5_000: the recomputed max timestamps drive the same
        // decision as before the reopen (old segments eligible, new ones not).
        let clock2 = Arc::new(ManualClock::at_unix_millis(5_000));
        let mut reopened = Log::open(fs, Arc::clone(&clock2), small_config()).unwrap();
        assert_eq!(
            reopened.next_offset().get(),
            head,
            "head unchanged after reopen"
        );
        let bounds = RetentionBounds {
            max_age_ms: 1_000,
            ..RetentionBounds::default()
        };
        let outcome = reopened.reap(bounds, head).unwrap();
        assert!(
            outcome.segments_reaped >= 1,
            "recomputed max timestamps still make the old segments age-eligible"
        );
        // The new (10_000-ts) records survive.
        let surviving: u64 = segment_ids(reopened.filesystem())
            .unwrap()
            .iter()
            .map(|id| read_back(reopened.filesystem(), *id).len() as u64)
            .sum();
        assert!(surviving >= 10, "the new records survive: {surviving}");
    }

    #[test]
    fn each_bound_independently_triggers_a_reap() {
        // Composition: size OR count OR age each ALONE triggers a reap (the others disabled).
        let head_of = |log: &Log<InMemoryFs, ManualClock>| log.next_offset().get();

        // Size only.
        let mut log = rolled_log(20);
        let one = log.durable_record_bytes() / 20;
        let out = log
            .reap(
                RetentionBounds {
                    max_bytes: 3 * one,
                    ..RetentionBounds::default()
                },
                head_of(&log),
            )
            .unwrap();
        assert!(out.segments_reaped >= 1, "size bound alone reaps");

        // Count only.
        let mut log = rolled_log(20);
        let out = log
            .reap(
                RetentionBounds {
                    max_messages: 5,
                    ..RetentionBounds::default()
                },
                head_of(&log),
            )
            .unwrap();
        assert!(out.segments_reaped >= 1, "count bound alone reaps");

        // Age only.
        let clock = Arc::new(ManualClock::new());
        let mut log = open_mem_clock(Arc::clone(&clock));
        for i in 0..20u8 {
            log.append(&rec_at(100, &[i; 20])).unwrap();
        }
        log.sync().unwrap();
        let head = log.next_offset().get();
        clock.set_unix_millis(10_000);
        let out = log
            .reap(
                RetentionBounds {
                    max_age_ms: 1_000,
                    ..RetentionBounds::default()
                },
                head,
            )
            .unwrap();
        assert!(out.segments_reaped >= 1, "age bound alone reaps");
    }

    #[test]
    fn every_bound_disabled_reaps_nothing() {
        // The #261 default-off behavior is preserved: all three bounds 0 reaps nothing, even with
        // everything consumed and many segments.
        let mut log = rolled_log(20);
        let before = log.durable_record_bytes();
        let count_before = log.durable_record_count();
        let segs_before = segment_ids(log.filesystem()).unwrap();
        let outcome = log
            .reap(RetentionBounds::default(), log.next_offset().get())
            .unwrap();
        assert_eq!(
            outcome,
            ReapOutcome::default(),
            "all bounds off reaps nothing"
        );
        assert_eq!(log.durable_record_bytes(), before);
        assert_eq!(log.durable_record_count(), count_before);
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);
    }

    #[test]
    fn composed_bounds_still_gate_on_consumer_safety() {
        // Even with size, age, and count ALL tripped, a protect floor of 0 (no consumer has
        // committed) blocks every delete: consumer-safety gates every bound.
        let clock = Arc::new(ManualClock::new());
        let mut log = open_mem_clock(Arc::clone(&clock));
        for i in 0..20u8 {
            log.append(&rec_at(100, &[i; 20])).unwrap();
        }
        log.sync().unwrap();
        clock.set_unix_millis(10_000);
        let before = log.durable_record_bytes();
        let segs_before = segment_ids(log.filesystem()).unwrap();
        let bounds = RetentionBounds {
            max_bytes: 1,
            max_age_ms: 1,
            max_messages: 1,
        };
        let outcome = log.reap(bounds, 0).unwrap();
        assert_eq!(
            outcome,
            ReapOutcome::default(),
            "consumer-safety blocks every delete even with all bounds tripped"
        );
        assert_eq!(log.durable_record_bytes(), before);
        assert_eq!(segment_ids(log.filesystem()).unwrap(), segs_before);
    }

    #[test]
    fn count_retention_never_reaps_the_active_segment() {
        // A single-segment log over a tiny count bound, everything consumed: the active segment is
        // never reaped, so nothing happens.
        let mut log = open_mem(LogConfig::default());
        for i in 0..4u8 {
            log.append(&rec(&[i; 8])).unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.active_segment_id(), 0, "still a single segment");
        let before = log.durable_record_count();
        let bounds = RetentionBounds {
            max_messages: 1,
            ..RetentionBounds::default()
        };
        let outcome = log.reap(bounds, log.next_offset().get()).unwrap();
        assert_eq!(outcome, ReapOutcome::default());
        assert_eq!(log.durable_record_count(), before);
        assert!(log.filesystem().exists(&segment_file_name(0)).unwrap());
    }

    /// #664: the WINDOW-BOUNDED read-end (the fix) returns BYTE-IDENTICAL records to a read whose
    /// read-end was the whole segment, for EVERY (start, window) over a multi-segment log — the
    /// differential that proves bounding the read span never drops, duplicates, or corrupts a record.
    /// Covers BOTH `read_range` (materialized) and `read_range_raw` (zero-copy), and a non-sequential
    /// SEEK (a start that jumps backward/forward) re-locates exactly.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn window_bounded_read_is_byte_identical_to_an_unbounded_read_everywhere() {
        // Several segments (small cap) so the seek crosses segment boundaries, plus enough records
        // per segment that windows land mid-segment (where the old whole-segment read-end and the new
        // window read-end differ the most).
        let mut log = open_mem(LogConfig {
            max_segment_bytes: 4096,
            max_total_bytes: 0,
            ..LogConfig::default()
        });
        let total = 2_000u32;
        for i in 0..total {
            log.append(&rec(&i.to_le_bytes())).unwrap();
            if i % 13 == 0 {
                log.sync().unwrap();
            }
        }
        log.sync().unwrap();
        let flushed = log.flushed_offset().get();
        // The single shared read primitive `read_from` (max-records, no window subtlety) is the oracle:
        // window-bounding only changes HOW MANY BYTES are buffered, never WHICH records decode.
        for start in 0..flushed {
            for window in [1usize, 3, 17, 64, 257] {
                let oracle = log.read_from(Offset::new(start), window).unwrap();
                let ranged = log.read_range(Offset::new(start), window, None).unwrap();
                assert_eq!(
                    ranged, oracle,
                    "read_range differs from oracle at start={start} window={window}"
                );
                // The raw twin: reconstruct its records (raw frames + the materialized active tail)
                // and compare field-by-field against the oracle.
                let (raw, tail_from) = log
                    .read_range_raw(Offset::new(start), window, None)
                    .unwrap();
                let decoded = decode_raw_run(&raw);
                for ((view, off), owned) in decoded.iter().zip(oracle.iter()) {
                    assert_eq!(*off, owned.offset.get(), "raw offset at start={start}");
                    assert_eq!(
                        view.payload,
                        &owned.payload[..],
                        "raw payload at start={start}"
                    );
                }
                let mut chained = decoded.len();
                if let Some(from) = tail_from {
                    let remaining = window - chained;
                    if remaining > 0 {
                        let tail = log.read_range(from, remaining, None).unwrap();
                        for (i, owned) in tail.iter().enumerate() {
                            assert_eq!(
                                owned,
                                &oracle[chained + i],
                                "raw tail record at start={start} window={window}"
                            );
                        }
                        chained += tail.len();
                    }
                }
                assert_eq!(
                    chained,
                    oracle.len(),
                    "raw run + tail count != oracle at start={start} window={window}"
                );
            }
        }
    }

    /// #664: a non-sequential SEEK (jumping the start offset around, not draining forward) re-locates
    /// via the binary-search anchor seek and returns the exact records, with the window read-end
    /// bounded fresh each time — there is no stale forward cursor to mislead a seek.
    #[test]
    fn window_bounded_read_handles_a_non_sequential_seek() {
        let mut log = open_mem(LogConfig {
            max_segment_bytes: 4096,
            max_total_bytes: 0,
            ..LogConfig::default()
        });
        for i in 0..1_500u32 {
            log.append(&rec(&i.to_le_bytes())).unwrap();
        }
        log.sync().unwrap();
        let flushed = log.flushed_offset().get();
        // A scattered, deliberately non-monotonic sequence of starts (forward, backward, repeated).
        for &start in &[900u64, 12, 1_400, 1, 700, 0, 1_499, 256, 257, 13] {
            if start >= flushed {
                continue;
            }
            let oracle = log.read_from(Offset::new(start), 50).unwrap();
            let ranged = log.read_range(Offset::new(start), 50, None).unwrap();
            assert_eq!(ranged, oracle, "seek to {start} mis-located");
            assert_eq!(
                ranged.first().unwrap().offset.get(),
                start,
                "first offset != start"
            );
        }
    }

    /// #664: the window read-end bound makes `read_range_raw`'s buffered span INDEPENDENT of how far
    /// the start sits from the segment end. Asserted structurally: the returned run's byte length for
    /// a fixed window is ~the same near the segment start as near its end (it would GROW with
    /// distance-to-end before the fix). One large active segment holds the whole log.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn window_bounded_raw_read_span_does_not_grow_with_start() {
        let mut log = open_mem(LogConfig::default());
        let payload = [7u8; 64];
        for _ in 0..50_000u32 {
            log.append(&rec(&payload)).unwrap();
        }
        log.sync().unwrap();
        let flushed = log.flushed_offset().get();
        assert_eq!(log.active_segment_id(), 0, "single segment");
        let window = 128usize;
        let (near_start, _) = log.read_range_raw(Offset::new(10), window, None).unwrap();
        let (near_end, _) = log
            .read_range_raw(Offset::new(flushed - 200), window, None)
            .unwrap();
        // Both serve `window` whole frames; their byte runs must be the same size (same frame size),
        // NOT proportional to the distance from the segment end. Allow exact equality here: the
        // payload is fixed-size, so two equal-count runs are byte-equal in length.
        assert_eq!(near_start.record_count, window as u64);
        assert_eq!(
            near_start.bytes.len(),
            near_end.bytes.len(),
            "raw run byte length grew with start offset (window bound not applied)"
        );
    }

    /// #664 MICRO-BENCH (ignored; run with `--ignored --nocapture`). Times a FIXED-window
    /// `read_range_raw` at increasing `start_offset` over ONE large active segment (the bench's
    /// shape: all records in one un-sealed 64 MiB segment). BEFORE the fix the per-fetch cost GROWS
    /// with `start` (each fetch reads anchor->segment-end bytes => O(distance-to-end)); AFTER the
    /// window-bounded read it is FLAT (each fetch reads ~one window). Prints the curve so the PR can
    /// show O(start)->O(1).
    #[test]
    #[ignore = "perf micro-bench, run explicitly with --ignored --nocapture"]
    fn micro_bench_664_read_range_raw_fixed_window_vs_start() {
        let total: u64 = 200_000;
        let window = 256usize;
        let payload = [0u8; 100];
        let mut log = open_mem(LogConfig::default());
        for _ in 0..total {
            log.append(&rec(&payload)).unwrap();
        }
        log.sync().unwrap();
        let flushed = log.flushed_offset().get();
        assert!(flushed >= total, "all records flushed in one segment");
        assert_eq!(log.active_segment_id(), 0, "single un-sealed segment");

        eprintln!("#664 read_range_raw fixed-window={window} cost vs start_offset:");
        for frac in [1u64, 4, 8, 16, 32, 64, 128, 256, 512] {
            let start = (flushed / 1024) * frac;
            if start >= flushed {
                continue;
            }
            // Warm the seek index, then time a batch of identical fixed-window fetches.
            let _ = log
                .read_range_raw(Offset::new(start), window, None)
                .unwrap();
            let iters = 200u32;
            let t0 = std::time::Instant::now();
            for _ in 0..iters {
                let (run, _) = log
                    .read_range_raw(Offset::new(start), window, None)
                    .unwrap();
                std::hint::black_box(&run);
            }
            let per = t0.elapsed().as_nanos() / u128::from(iters);
            eprintln!("  start={start:>8}  per_fetch={per:>9} ns");
        }
    }

    /// #664 STREAMING-DRAIN micro-bench (ignored). Drains the WHOLE log forward in fixed windows
    /// via the same sequential `read_range_raw(next_offset)` a Tier-S consumer issues, and reports
    /// records/sec at several record counts. BEFORE the fix throughput HALVES per record-count
    /// doubling (the O(N^2) drain); AFTER it is FLAT.
    #[test]
    #[ignore = "perf micro-bench, run explicitly with --ignored --nocapture"]
    // The record counts here are <= 200k, far below f64's 2^52 exact-integer range, so the
    // records/sec ratio loses no precision; the cast is purely for the printed throughput.
    #[allow(clippy::cast_precision_loss)]
    fn micro_bench_664_sequential_drain_throughput() {
        let window = 256usize;
        let payload = [0u8; 100];
        eprintln!("#664 sequential drain throughput (window={window}):");
        for total in [20_000u64, 50_000, 100_000, 200_000] {
            let mut log = open_mem(LogConfig::default());
            for _ in 0..total {
                log.append(&rec(&payload)).unwrap();
            }
            log.sync().unwrap();
            let flushed = log.flushed_offset().get();
            let t0 = std::time::Instant::now();
            let mut next = 0u64;
            let mut drained = 0u64;
            while next < flushed {
                let (run, tail_from) = log.read_range_raw(Offset::new(next), window, None).unwrap();
                if run.record_count == 0 {
                    // Active-tail remainder: materialize forward (mirrors the engine's tail read).
                    let recs = log.read_range(Offset::new(next), window, None).unwrap();
                    if recs.is_empty() {
                        break;
                    }
                    drained += recs.len() as u64;
                    next = recs.last().unwrap().offset.get() + 1;
                    continue;
                }
                drained += run.record_count;
                next = run.next_offset.get();
                let _ = tail_from;
            }
            let secs = t0.elapsed().as_secs_f64();
            let rps = drained as f64 / secs;
            eprintln!("  total={total:>7}  drained={drained:>7}  {rps:>12.0} rec/s");
            assert_eq!(drained, flushed, "drained the whole log");
        }
    }

    // ----- C2-I4 (#599): Log::truncate_to leader-epoch divergence truncation primitive -----

    /// Read every segment file's full bytes keyed by name — the ground truth for byte-identity.
    fn dump_all_segments(log: &Log<InMemoryFs, ManualClock>) -> Vec<(String, Vec<u8>)> {
        let fs = log.filesystem();
        let mut out = Vec::new();
        for name in fs.list().unwrap() {
            let file = fs.open(&name).unwrap();
            let len = usize::try_from(file.len().unwrap()).unwrap();
            let mut buf = vec![0u8; len];
            file.read_exact_at(&mut buf, 0).unwrap();
            out.push((name, buf));
        }
        out.sort();
        out
    }

    #[test]
    fn truncate_to_drops_the_suffix_and_keeps_a_byte_identical_prefix() {
        // Build a log of 30 records that rolls across several small segments, then truncate to 13 (an
        // offset that lands mid-segment, so the kept segment is cut in its body).
        let mut log = open_mem(small_config());
        for i in 0..30u32 {
            log.append(&rec(format!("t{i:02}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.next_offset(), Offset::new(30));

        // An independent reference log built with ONLY the first 13 records: the truncated log must
        // end byte-identical to it (recovery is a pure function of the surviving durable bytes).
        let mut reference = open_mem(small_config());
        for i in 0..13u32 {
            reference
                .append(&rec(format!("t{i:02}").as_bytes()))
                .unwrap();
        }
        reference.sync().unwrap();

        let outcome = log.truncate_to(Offset::new(13)).unwrap();
        assert_eq!(outcome.truncated_to, 13);
        assert_eq!(outcome.next_offset_before, 30);
        assert_eq!(outcome.records_dropped, 17);
        assert!(outcome.bytes_dropped > 0);
        assert!(outcome.segments_dropped >= 1, "the suffix spanned segments");

        // The log now ends exactly at offset 13, and is BYTE-IDENTICAL to the reference.
        assert_eq!(log.next_offset(), Offset::new(13));
        assert_eq!(log.flushed_offset(), Offset::new(13));
        assert_eq!(
            dump_all_segments(&log),
            dump_all_segments(&reference),
            "the truncated log is byte-identical to a fresh 13-record log"
        );

        // The surviving records decode correctly and the log keeps appending from 13.
        let recs = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(recs.len(), 13);
        for (i, r) in recs.iter().enumerate() {
            assert_eq!(r.payload.as_ref(), format!("t{i:02}").as_bytes());
        }
        log.append(&rec(b"new13")).unwrap();
        log.sync().unwrap();
        assert_eq!(log.next_offset(), Offset::new(14));
    }

    #[test]
    fn truncate_to_inside_a_preallocated_extension_cuts_at_the_frame_boundary() {
        // The admin truncate on an EXTENDED active segment (the production preallocate shape):
        // the record-position walk is bounded at the writer's data end (never reading the
        // roll-size zero tail eagerly), and the surgery still cuts exactly at the target's frame
        // boundary — dropping both the divergent records AND the logical extension, exactly as a
        // reopen-recovery would leave the file.
        let cfg = LogConfig {
            max_segment_bytes: 512 * 1024,
            ..LogConfig::default()
        };
        let mut log = open_mem(cfg);
        for i in 0..8u8 {
            log.append(&rec(&[i; 16])).unwrap();
        }
        log.sync().unwrap();
        // Write the logical extension out for real (the in-memory backend models the
        // reservation only).
        log.filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .set_len(cfg.max_segment_bytes)
            .unwrap();

        let outcome = log.truncate_to(Offset::new(5)).unwrap();
        assert_eq!(outcome.truncated_to, 5);
        assert_eq!(outcome.records_dropped, 3);
        assert_eq!(log.next_offset(), Offset::new(5));

        // The surviving records are intact and the extension is gone (a truncate-down).
        let recs = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(recs.len(), 5);
        for (i, r) in recs.iter().enumerate() {
            assert_eq!(r.payload.as_ref(), &[u8::try_from(i).unwrap(); 16]);
        }
        assert!(
            log.filesystem()
                .open(&segment_file_name(0))
                .unwrap()
                .len()
                .unwrap()
                < cfg.max_segment_bytes,
            "the truncate cut the extension off with the suffix"
        );
        // Appending resumes cleanly at the truncation point.
        log.append(&rec(b"resumed")).unwrap();
        log.sync().unwrap();
        assert_eq!(log.next_offset(), Offset::new(6));
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn truncate_to_a_segment_boundary_unseals_the_predecessor_byte_identical() {
        // When `target` lands EXACTLY on a segment base offset, the empty segment is dropped wholesale
        // and its predecessor is UNSEALED into the active writer — the same shape a fresh log has, not
        // a sealed-tail-plus-empty-active artifact. We sweep every offset so a boundary hit is covered.
        for target in 1..30u64 {
            let mut log = open_mem(small_config());
            for i in 0..30u32 {
                log.append(&rec(format!("b{i:02}").as_bytes())).unwrap();
            }
            log.sync().unwrap();

            let mut reference = open_mem(small_config());
            for i in 0..u32::try_from(target).unwrap() {
                reference
                    .append(&rec(format!("b{i:02}").as_bytes()))
                    .unwrap();
            }
            reference.sync().unwrap();

            log.truncate_to(Offset::new(target)).unwrap();
            assert_eq!(log.next_offset(), Offset::new(target), "target {target}");
            assert_eq!(
                dump_all_segments(&log),
                dump_all_segments(&reference),
                "truncate to {target} is byte-identical to a fresh {target}-record log"
            );
        }
    }

    #[test]
    fn truncate_to_reopens_byte_identical_recovery_is_a_pure_function_of_durable_bytes() {
        // After a truncate, a REOPEN of the same filesystem yields an identical log — the truncation
        // left the durable bytes in a clean state recovery reconstructs deterministically.
        let fs = InMemoryFs::new();
        let mut log = Log::open(fs.clone(), ManualClock::new(), small_config()).unwrap();
        for i in 0..25u32 {
            log.append(&rec(format!("r{i:02}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        log.truncate_to(Offset::new(9)).unwrap();
        let after_truncate = dump_all_segments(&log);
        let next_after = log.next_offset();
        drop(log);

        let reopened = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        assert_eq!(reopened.next_offset(), next_after);
        assert_eq!(
            dump_all_segments(&reopened),
            after_truncate,
            "a reopen after truncation recovers the same bytes (I4 pure function)"
        );
        assert_eq!(reopened.read_from(Offset::ZERO, 100).unwrap().len(), 9);
    }

    #[test]
    fn truncate_to_within_a_single_active_segment_cuts_at_the_frame_boundary() {
        // A log that fits in ONE segment: truncating mid-segment cuts the active file at the record
        // frame boundary and resumes the writer there.
        let mut log = open_mem(LogConfig::default());
        for i in 0..8u32 {
            log.append(&rec(format!("s{i}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        assert_eq!(log.segment_count(), 1, "all 8 fit in one segment");

        let outcome = log.truncate_to(Offset::new(5)).unwrap();
        assert_eq!(outcome.records_dropped, 3);
        assert_eq!(outcome.segments_dropped, 0, "no whole segment was dropped");
        assert_eq!(log.next_offset(), Offset::new(5));
        let recs = log.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(recs.len(), 5);
        // The writer resumes: appending continues the offset/seq space from 5.
        let off = log.append(&rec(b"five")).unwrap();
        assert_eq!(off, Offset::new(5));
        assert_eq!(log.next_seq(), Seq::new(6));
    }

    #[test]
    fn truncate_to_the_head_is_a_clean_no_op() {
        let mut log = open_mem(small_config());
        for i in 0..10u32 {
            log.append(&rec(format!("h{i}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        let before = dump_all_segments(&log);
        let outcome = log.truncate_to(Offset::new(10)).unwrap();
        assert_eq!(outcome.records_dropped, 0);
        assert_eq!(outcome.bytes_dropped, 0);
        assert_eq!(outcome.segments_dropped, 0);
        assert_eq!(log.next_offset(), Offset::new(10));
        assert_eq!(
            dump_all_segments(&log),
            before,
            "head truncation changes nothing"
        );
    }

    #[test]
    fn truncate_to_zero_empties_the_log_but_keeps_it_writable() {
        let mut log = open_mem(small_config());
        for i in 0..12u32 {
            log.append(&rec(format!("z{i}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        let outcome = log.truncate_to(Offset::ZERO).unwrap();
        assert_eq!(outcome.records_dropped, 12);
        assert_eq!(log.next_offset(), Offset::ZERO);
        assert_eq!(log.read_from(Offset::ZERO, 100).unwrap().len(), 0);
        // The emptied log still appends from 0.
        let off = log.append(&rec(b"fresh")).unwrap();
        assert_eq!(off, Offset::ZERO);
    }

    #[test]
    fn truncate_to_out_of_range_fails_closed_and_leaves_the_log_untouched() {
        let mut log = open_mem(small_config());
        for i in 0..6u32 {
            log.append(&rec(format!("o{i}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        let before = dump_all_segments(&log);
        // Above the durable head: rejected.
        assert!(matches!(
            log.truncate_to(Offset::new(7)),
            Err(StorageError::TruncateOutOfRange {
                requested: 7,
                next_offset: 6,
                ..
            })
        ));
        // The log is untouched after the rejected truncation.
        assert_eq!(log.next_offset(), Offset::new(6));
        assert_eq!(dump_all_segments(&log), before);
        // It still works normally.
        log.append(&rec(b"still")).unwrap();
        assert_eq!(log.next_offset(), Offset::new(7));
    }

    #[test]
    fn truncate_to_crash_mid_surgery_reopens_to_a_valid_prefix_never_torn() {
        // #873 Phase 5 gap (i): a crash MID-`truncate_to` must reopen to a VALID, contiguous prefix —
        // never a torn/gapped chain, never losing a record below the truncation target. The
        // unlink-then-truncate order (whole tail segments unlinked FIRST, then the kept segment cut)
        // keeps every intermediate durable state valid-prefix-recoverable; this proves it across the two
        // interior crash windows, both reopened from the surviving durable bytes (a pure function, I4).
        use crate::fault::FaultFs;

        // WINDOW A: crash AFTER the whole tail segments are unlinked but BEFORE the kept segment's
        // `set_len` — the exact "segments unlinked, set_len not completed" window. The kept segment's
        // `record_byte_positions` read (which computes the cut boundary, run after the unlinks and before
        // `set_len`) faults, aborting the surgery with the kept segment still holding records above the
        // target.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let durable = fs.inner().clone();
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for i in 0..30u32 {
            log.append(&rec(format!("t{i:02}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        assert!(
            log.segment_count() >= 3,
            "the log must span several segments so the truncate unlinks whole ones"
        );
        let files_before = durable.list().unwrap().len();

        control.set_fail_read(true);
        assert!(
            log.truncate_to(Offset::new(13)).is_err(),
            "the mid-surgery read fault aborts the truncate"
        );
        // Prove we are genuinely in the "unlinked but not yet set_len" window: the whole tail segments
        // were already removed from the durable store before the read fault fired.
        assert!(
            durable.list().unwrap().len() < files_before,
            "the divergent tail segments were unlinked before the mid-surgery fault"
        );
        drop(log); // crash: the in-memory handles are gone; only the durable bytes survive.

        // Reopen from the surviving bytes (no fault): recovery reconstructs a valid prefix, never torn.
        let reopened = Log::open(durable, ManualClock::new(), small_config()).unwrap();
        let next = reopened.next_offset().get();
        assert!(
            (13..=30).contains(&next),
            "reopen recovered a valid prefix in [target, original] (got {next}), never short of the \
             target (no committed loss) and never a torn/over-long chain"
        );
        // The recovered prefix is DENSE and contiguous — no gap, no committed loss below the target, no
        // fabricated bytes leaking from the dropped suffix.
        let recs = reopened.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(
            recs.len() as u64,
            next,
            "the recovered prefix is dense and contiguous"
        );
        for (i, r) in recs.iter().enumerate() {
            assert_eq!(
                r.payload.as_ref(),
                format!("t{i:02}").as_bytes(),
                "record {i} survived the aborted surgery intact"
            );
        }
        // The recovered log is fully writable: the aborted surgery left a clean state, not a frozen one.
        let mut reopened = reopened;
        reopened.append(&rec(b"afterA")).unwrap();
        reopened.sync().unwrap();
        assert_eq!(reopened.next_offset().get(), next + 1);

        // WINDOW B: crash AFTER the kept segment's `set_len` but BEFORE the final directory `sync_dir`
        // (the kept segment is already cut to the target on disk). Recovery lands on EXACTLY the target —
        // the fully-formed truncated prefix, no torn tail.
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let durable = fs.inner().clone();
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for i in 0..30u32 {
            log.append(&rec(format!("t{i:02}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        // The kept segment's `sync_all` (issued immediately after its `set_len`) faults, aborting the
        // surgery after the byte-cut is durable but before the directory publish.
        control.set_fail_sync(true);
        assert!(
            log.truncate_to(Offset::new(13)).is_err(),
            "the post-set_len sync fault aborts the truncate"
        );
        drop(log);
        let reopened = Log::open(durable, ManualClock::new(), small_config()).unwrap();
        let next = reopened.next_offset().get();
        // The kept segment's byte-cut is already durable here (the fault fired on the sync AFTER the
        // `set_len`), so recovery lands on EXACTLY the truncation target — not merely somewhere in the
        // valid `[target, original]` band. (Tightened from a range check per review: this window's
        // outcome is deterministic.)
        assert_eq!(
            next, 13,
            "window B recovers to exactly the truncation target"
        );
        let recs = reopened.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(recs.len() as u64, next, "window B is dense and contiguous");
        for (i, r) in recs.iter().enumerate() {
            assert_eq!(r.payload.as_ref(), format!("t{i:02}").as_bytes());
        }
    }

    #[test]
    fn truncate_to_crash_mid_multi_segment_unlink_reopens_to_a_contiguous_prefix() {
        // #873 Phase 5 gap: the divergent-tail unlink loop removes MANY whole segments under a single
        // trailing `sync_dir`. On a real FS, directory writeback can reorder unlinks across that fsync
        // barrier, so a crash mid-loop can leave only SOME removals durable. `truncate_to` unlinks
        // HIGHEST-id-first so whatever partial subset survives is always a CONTIGUOUS prefix
        // `[0, kept..k]` — always openable — never `[kept, <gap>, higher]` (which `scan_recover_chain`
        // rejects `SegmentChainBroken` -> an UNOPENABLE log). This models that exact reordered crash:
        // FaultFs fails the SECOND unlink, then we reopen the LIVE (most-flushed) store — the stronger
        // model than `simulate_power_loss` (which would revert the whole batch atomically and hide the
        // ordering entirely) — and assert recovery SUCCEEDS to a dense, contiguous prefix.
        //
        // Mutation check: reverting the unlink to lowest-id-first makes the surviving set
        // `[kept, <gap>, higher...]`, so `Log::open` below fails `SegmentChainBroken` and this test
        // fails — the fix is load-bearing.
        use crate::fault::FaultFs;

        let (fs, control) = FaultFs::new(InMemoryFs::new());
        // `durable` aliases the SAME in-memory disk (Arc-backed), so it observes every unlink the
        // aborted truncate made durable — the live, most-flushed image, NOT a power-loss revert.
        let durable = fs.inner().clone();
        let mut log = Log::open(fs, ManualClock::new(), small_config()).unwrap();
        for i in 0..30u32 {
            log.append(&rec(format!("t{i:02}").as_bytes())).unwrap();
        }
        log.sync().unwrap();
        // A low target keeps only the first segment(s), so the divergent tail is MANY (>=3) whole
        // segments — enough that a SECOND unlink genuinely runs (the mid-loop crash point).
        let seg_count = log.segment_count();
        assert!(
            seg_count >= 4,
            "need a >=3-segment divergent tail so a second unlink runs (got {seg_count} segments)"
        );
        let files_before = durable.list().unwrap().len();

        // Arm the crash on the SECOND unlink AFTER this point. `fail_remove_on` is RELATIVE to the
        // current `remove_count` (segment rolls already issued their own unlinks during the appends),
        // so this pins the second unlink of the truncate's own tail loop. Highest-first, that loop's
        // 1st unlink drops the TOP segment durably; its 2nd faults, so the loop aborts with the
        // surviving set still a contiguous prefix.
        let removes_before = control.remove_count();
        control.fail_remove_on(2);
        assert!(
            log.truncate_to(Offset::new(3)).is_err(),
            "the mid-loop unlink fault aborts the truncate"
        );
        // Prove we genuinely reached the second removal (no false pass) and that exactly ONE segment
        // was unlinked before the fault — the highest, leaving a contiguous prefix.
        assert_eq!(
            control.remove_count() - removes_before,
            2,
            "the truncate reached (and faulted on) the second unlink"
        );
        assert_eq!(
            durable.list().unwrap().len(),
            files_before - 1,
            "exactly the top divergent segment was unlinked before the crash"
        );
        drop(log); // crash: only the durable/live bytes survive.

        // Reopen the LIVE store: highest-first leaves `[0, kept..k-1]`, a valid contiguous prefix, so
        // recovery SUCCEEDS. (Lowest-first would leave a gap here and this `unwrap` would panic.)
        let reopened = Log::open(durable, ManualClock::new(), small_config()).unwrap();
        let next = reopened.next_offset().get();
        // No committed loss below the truncation target, and never an over-short chain: recovery lands
        // in the valid `[target, original]` band (the kept segments were never cut, so the surviving
        // prefix is over-long — a later reconcile re-truncates it idempotently).
        assert!(
            (3..=30).contains(&next),
            "recovered a valid over-long prefix in [target, original] (got {next})"
        );
        let recs = reopened.read_from(Offset::ZERO, 100).unwrap();
        assert_eq!(
            recs.len() as u64,
            next,
            "the recovered prefix is dense and contiguous — no gap, no torn tail"
        );
        for (i, r) in recs.iter().enumerate() {
            assert_eq!(
                r.payload.as_ref(),
                format!("t{i:02}").as_bytes(),
                "record {i} survived the aborted multi-segment unlink intact"
            );
        }
        // The recovered log is fully writable: the aborted surgery left a clean prefix, not a frozen
        // or torn state.
        let mut reopened = reopened;
        reopened.append(&rec(b"after")).unwrap();
        reopened.sync().unwrap();
        assert_eq!(reopened.next_offset().get(), next + 1);
    }

    /// #822 discriminator for the OUTER cross-subtree recovery pool: [`par_recover_open`] MUST return
    /// results index-aligned to `items`, regardless of the order the workers finish — the whole
    /// determinism guarantee of parallel recovery rests on this reassembly. The closure deliberately
    /// finishes EARLIER indices LATER (a descending artificial delay), so a naive impl that collected
    /// in completion order would scramble the vector; the correct by-index reassembly stays ordered.
    /// (On a single-core box the pool runs inline in item order — still index-aligned — so this test
    /// is not flaky either way.)
    #[test]
    fn par_recover_open_returns_results_in_item_order_regardless_of_completion() {
        let items: Vec<usize> = (0..64).collect();
        let out = par_recover_open(&items, RECOVERY_OPEN_MAX_WORKERS, |&i| {
            // Earlier indices sleep LONGER, so completion order tends to be the REVERSE of item
            // order under real concurrency. Micros keep the test fast.
            std::thread::sleep(std::time::Duration::from_micros((64 - i as u64) * 4));
            Ok::<_, StorageError>(i * 10)
        });
        let values: Result<Vec<usize>, _> = out.into_iter().collect();
        let values = values.expect("no item errored");
        assert_eq!(
            values,
            items.iter().map(|&i| i * 10).collect::<Vec<_>>(),
            "results are index-aligned to the input, not to completion order"
        );
    }

    /// #822: [`par_recover_open`] surfaces the FIRST failing item's error in ITEM order (the caller
    /// `?`-propagates the index-aligned vector in order), so which error wins is deterministic and
    /// matches the serial loop — never whichever worker happened to fail first.
    #[test]
    fn par_recover_open_first_error_is_the_lowest_failing_index() {
        let items: Vec<usize> = (0..32).collect();
        let out = par_recover_open(&items, RECOVERY_OPEN_MAX_WORKERS, |&i| {
            if i == 7 || i == 20 {
                return Err(StorageError::SegmentIdMismatch {
                    file_id: i as u64,
                    header_id: 999,
                });
            }
            Ok::<_, StorageError>(i)
        });
        // Fold in item order exactly as the recovery callers do.
        let first_err = out.into_iter().collect::<Result<Vec<_>, _>>().unwrap_err();
        match first_err {
            StorageError::SegmentIdMismatch { file_id, .. } => assert_eq!(
                file_id, 7,
                "the lowest failing index wins, deterministically"
            ),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    // ============================================================================================
    // At-rest AEAD encryption LIVE wiring (#780 phase 2). These prove the crypto-critical
    // properties end-to-end on the `Log`: segments on disk are CIPHERTEXT, consume returns
    // PLAINTEXT, a resume RE-ATTACHES the crypto (no plaintext leak on ANY reopen path), the
    // zero-copy plane never ships ciphertext, verbatim replication fails closed, recovery of an
    // encrypted broker reads everything, a wrong/missing key is REPORTED (never garbage), the nonce
    // ordinal continues across a restart, and the default (no key) is byte-identical.
    // ============================================================================================
    #[cfg(feature = "encryption")]
    mod at_rest {
        use super::*;
        use crate::crypto::{AeadKey, AeadSuite, DecryptError, KeyRing, SegmentCrypto};
        use ironbus_core::codec;

        // A FIXED suite so the test is deterministic across hosts: the writer records the suite in the
        // header, so a read uses it regardless of the running CPU's hardware-AES support.
        const SUITE: AeadSuite = AeadSuite::ChaCha20Poly1305;
        const KEY_ID: u64 = 1;

        fn key(seed: u8) -> AeadKey {
            AeadKey::from_bytes([seed; crate::crypto::KEY_LEN])
        }
        fn write_crypto(key_id: u64, seed: u8) -> Arc<SegmentCrypto> {
            Arc::new(SegmentCrypto::new(SUITE, key_id, key(seed)))
        }
        fn ring(entries: &[(u64, u8)]) -> Arc<KeyRing> {
            let mut r = KeyRing::new();
            for &(id, seed) in entries {
                r.insert(id, key(seed));
            }
            Arc::new(r)
        }
        // The standard single-node encrypted open: write key + a ring that can read it back.
        fn open_enc(fs: InMemoryFs, config: LogConfig) -> Log<InMemoryFs, ManualClock> {
            Log::open_encrypted(
                fs,
                ManualClock::new(),
                config,
                Some(write_crypto(KEY_ID, 0xA1)),
                Some(ring(&[(KEY_ID, 0xA1)])),
            )
            .unwrap()
        }
        fn payload_rec<'a>(k: &'a [u8], p: &'a [u8]) -> Append<'a> {
            Append {
                timestamp_ms: 7,
                flags: RecordFlags::EMPTY,
                key: k,
                headers: b"",
                payload: p,
            }
        }
        // The raw on-disk bytes of segment `id` (records + any preallocated/footer tail).
        fn seg_bytes(log: &Log<InMemoryFs, ManualClock>, id: u64) -> Vec<u8> {
            seg_bytes_from_fs(log.filesystem(), id)
        }
        // The raw on-disk bytes of segment `id` read straight from the filesystem (used after the
        // writing log has been dropped, e.g. to tear the tail before a recovery reopen).
        fn seg_bytes_from_fs(fs: &InMemoryFs, id: u64) -> Vec<u8> {
            let f = fs.open(&segment_file_name(id)).unwrap();
            let len = usize::try_from(f.len().unwrap()).unwrap();
            let mut buf = vec![0u8; len];
            f.read_exact_at(&mut buf, 0).unwrap();
            buf
        }
        fn contains(hay: &[u8], needle: &[u8]) -> bool {
            !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
        }
        // The number of leading ENCRYPTED record frames in a segment image (stops at the footer, a
        // zero tail, or — the leak we guard against — a PLAINTEXT frame, which `decode_encrypted`
        // refuses).
        fn count_encrypted_frames(seg: &[u8]) -> usize {
            let mut pos = SEGMENT_HEADER_LEN;
            let mut n = 0;
            while pos < seg.len() {
                match codec::decode_encrypted(&seg[pos..]) {
                    Ok((_, consumed)) => {
                        n += 1;
                        pos += consumed;
                    }
                    Err(_) => break,
                }
            }
            n
        }
        // A big cap so a handful of records stay in ONE active segment 0.
        fn big_cfg() -> LogConfig {
            LogConfig {
                max_segment_bytes: 1 << 20,
                max_total_bytes: 0,
                ..LogConfig::default()
            }
        }

        #[test]
        fn default_off_open_encrypted_is_byte_identical_to_plaintext() {
            let recs: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
            let fs_p = InMemoryFs::new();
            let mut lp = Log::open(fs_p, ManualClock::new(), big_cfg()).unwrap();
            for r in recs {
                lp.append(&payload_rec(b"", r)).unwrap();
            }
            lp.sync().unwrap();
            let bytes_p = seg_bytes(&lp, 0);

            // `open_encrypted(None, None)` is the plaintext default — byte-for-byte `open()`.
            let fs_e = InMemoryFs::new();
            let mut le =
                Log::open_encrypted(fs_e, ManualClock::new(), big_cfg(), None, None).unwrap();
            assert!(!le.is_at_rest_encrypted());
            for r in recs {
                le.append(&payload_rec(b"", r)).unwrap();
            }
            le.sync().unwrap();
            assert_eq!(
                bytes_p,
                seg_bytes(&le, 0),
                "open_encrypted(None,None) must be byte-identical to open()"
            );
            // ...and it is genuine plaintext: the record bytes are on disk in the clear.
            assert!(contains(&bytes_p, b"charlie"));
        }

        #[test]
        fn segments_are_ciphertext_on_disk_and_consume_returns_plaintext() {
            const MARK: &[u8] = b"TOP-SECRET-PLAINTEXT-MARKER";
            let fs = InMemoryFs::new();
            let mut log = open_enc(fs, big_cfg());
            assert!(log.is_at_rest_encrypted());
            for i in 0..5u8 {
                let p = [MARK, &[b'-', i]].concat();
                log.append(&payload_rec(b"k", &p)).unwrap();
            }
            log.sync().unwrap();

            // On disk: CIPHERTEXT — the plaintext marker never appears.
            let bytes = seg_bytes(&log, 0);
            assert!(
                !contains(&bytes, MARK),
                "the plaintext marker must NOT appear anywhere in an encrypted segment"
            );
            assert_eq!(count_encrypted_frames(&bytes), 5);

            // Consume: DECRYPTED plaintext records, in order, with the storage-internal ENCRYPTED bit
            // cleared on the materialized record.
            let out = log.read_from(Offset::ZERO, 100).unwrap();
            assert_eq!(out.len(), 5);
            for (i, r) in out.iter().enumerate() {
                let want = [MARK, &[b'-', u8::try_from(i).unwrap()]].concat();
                assert_eq!(&r.payload[..], &want[..]);
                assert_eq!(&r.key[..], b"k");
                assert!(!r.flags.contains(RecordFlags::ENCRYPTED));
            }

            // Control: a plaintext log with the same marker HAS it on disk.
            let fs2 = InMemoryFs::new();
            let mut lp = Log::open(fs2, ManualClock::new(), big_cfg()).unwrap();
            lp.append(&payload_rec(b"k", MARK)).unwrap();
            lp.sync().unwrap();
            assert!(contains(&seg_bytes(&lp, 0), MARK));
        }

        #[test]
        fn resume_reattaches_crypto_no_plaintext_leak_on_reopen() {
            const A: &[u8] = b"BEFORE-CRASH-SECRET";
            const B: &[u8] = b"AFTER-CRASH-SECRET";
            let fs = InMemoryFs::new();
            // Write two records, sync, then "crash" (drop WITHOUT sealing).
            {
                let mut log = open_enc(fs.clone(), big_cfg());
                log.append(&payload_rec(b"", A)).unwrap();
                log.append(&payload_rec(b"", A)).unwrap();
                log.sync().unwrap();
            }
            // Reopen (recovery RESUMES the encrypted active segment) and append after the crash.
            let mut log = open_enc(fs, big_cfg());
            assert!(log.is_at_rest_encrypted());
            log.append(&payload_rec(b"", B)).unwrap();
            log.sync().unwrap();

            // THE critical assertion: the POST-crash record is CIPHERTEXT. If resume had failed to
            // re-attach the write crypto, B would be a PLAINTEXT frame in the encrypted segment.
            let bytes = seg_bytes(&log, 0);
            assert!(!contains(&bytes, A), "pre-crash record must be ciphertext");
            assert!(
                !contains(&bytes, B),
                "POST-crash record must be ciphertext — resume must re-attach the write crypto"
            );
            // Structural proof: all three frames are ENCRYPTED (a plaintext B would break the walk at 2).
            assert_eq!(count_encrypted_frames(&bytes), 3);
            // And all three read back as decrypted plaintext, in order.
            let out = log.read_from(Offset::ZERO, 100).unwrap();
            let got: Vec<&[u8]> = out.iter().map(|r| &r.payload[..]).collect();
            assert_eq!(got, vec![A, A, B]);
        }

        #[test]
        fn reopening_an_encrypted_log_without_a_key_fails_closed() {
            let fs = InMemoryFs::new();
            {
                let mut log = open_enc(fs.clone(), big_cfg());
                log.append(&payload_rec(b"", b"secret")).unwrap();
                log.sync().unwrap();
            }
            // A keyless open must REFUSE — never resume with plaintext appends into an encrypted
            // segment. This is the always-compiled guard a default build also enforces.
            let err = Log::open(fs, ManualClock::new(), big_cfg()).unwrap_err();
            assert!(
                matches!(err, StorageError::EncryptedSegmentNoKey { .. }),
                "got {err:?}"
            );
        }

        /// Whoever starts the broker with the wrong settings must not lose anything by it.
        #[test]
        fn a_missing_or_surplus_key_is_noticed_before_damage_is_given_up() {
            for encrypted in [true, false] {
                let fs = InMemoryFs::new();
                let open = |with_key: bool| {
                    let (crypto, keyring) = (write_crypto(KEY_ID, 0xA1), ring(&[(KEY_ID, 0xA1)]));
                    Log::open_encrypted(
                        fs.clone(),
                        ManualClock::new(),
                        big_cfg(),
                        with_key.then_some(crypto),
                        with_key.then_some(keyring),
                    )
                };
                let mut log = open(encrypted).unwrap();
                for _ in 0..3 {
                    log.append(&payload_rec(b"", b"a message")).unwrap();
                }
                log.sync().unwrap();
                drop(log);
                let file = fs.open(&segment_file_name(0)).unwrap();
                let mut bytes = file.snapshot();
                bytes[SEGMENT_HEADER_LEN + RECORD_HEADER_LEN] ^= 1;
                file.write_all_at(&bytes, 0).unwrap();

                open(!encrypted).unwrap_err();
                assert_eq!(file.snapshot(), bytes);
                assert_eq!(crate::naming::segment_ids(&fs).unwrap(), [0]);
                assert!(!fs
                    .subdir_exists(crate::quarantine::QUARANTINE_SUBDIR)
                    .unwrap());

                let log = open(encrypted).unwrap();
                assert_eq!(log.next_offset(), Offset::new(3));
                let kept = log.read_from(Offset::new(1), 9).unwrap();
                assert_eq!(kept.len(), 2);
                assert!(kept.iter().all(|record| record.payload == b"a message"[..]));
            }
        }

        #[test]
        fn reopening_a_plaintext_log_with_a_key_fails_closed() {
            let fs = InMemoryFs::new();
            {
                let mut log = Log::open(fs.clone(), ManualClock::new(), big_cfg()).unwrap();
                log.append(&payload_rec(b"", b"cleartext")).unwrap();
                log.sync().unwrap();
            }
            // Encrypting into a plaintext segment would make a MIXED segment; refuse (migration is
            // phase 3).
            let err = Log::open_encrypted(
                fs,
                ManualClock::new(),
                big_cfg(),
                Some(write_crypto(KEY_ID, 0xA1)),
                Some(ring(&[(KEY_ID, 0xA1)])),
            )
            .unwrap_err();
            assert!(
                matches!(err, StorageError::PlaintextSegmentWithKey { .. }),
                "got {err:?}"
            );
        }

        #[test]
        fn zero_copy_reroutes_to_decrypt_and_never_ships_ciphertext() {
            let fs = InMemoryFs::new();
            let mut log = open_enc(fs, big_cfg());
            for _ in 0..4 {
                log.append(&payload_rec(b"", b"ZC-SECRET")).unwrap();
            }
            log.sync().unwrap();

            // The zero-copy raw path serves NO bytes for an encrypted segment; it signals the caller to
            // fall back to the materialize (decrypt) path.
            let (raw, tail_from) = log.read_range_raw(Offset::ZERO, 10, None).unwrap();
            assert_eq!(raw.record_count, 0);
            assert!(
                raw.bytes.is_empty(),
                "the zero-copy plane must ship NO bytes for an encrypted segment"
            );
            assert_eq!(tail_from, Some(Offset::ZERO));

            // That fallback yields decrypted plaintext.
            let out = log.read_range(Offset::ZERO, 10, None).unwrap();
            assert_eq!(out.len(), 4);
            assert_eq!(&out[0].payload[..], b"ZC-SECRET");

            // The off-actor plane is refused outright.
            assert!(matches!(
                log.read_plane().unwrap_err(),
                StorageError::EncryptedZeroCopyUnsupported
            ));
        }

        #[test]
        fn append_verbatim_is_fail_closed_under_encryption() {
            let fs = InMemoryFs::new();
            let mut log = open_enc(fs, big_cfg());
            let view = RecordView {
                seq: Seq::new(0),
                timestamp_ms: 1,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: b"leader-frame",
            };
            // The guard fires at the seam before the frame is touched (a dummy frame is fine).
            let frame = [0u8; 80];
            let err = log.append_frame_verbatim(&frame, &view).unwrap_err();
            assert!(
                matches!(err, StorageError::EncryptedReplicationUnsupported),
                "got {err:?}"
            );
        }

        #[test]
        fn recovery_of_an_encrypted_broker_reads_all_across_segments() {
            // A small cap so records roll across several segments (sealing earlier ones).
            let cfg = LogConfig {
                max_segment_bytes: 160,
                max_total_bytes: 0,
                ..LogConfig::default()
            };
            let fs = InMemoryFs::new();
            let n = 12u8;
            {
                let mut log = open_enc(fs.clone(), cfg);
                for i in 0..n {
                    log.append(&payload_rec(b"", &[b'r', i])).unwrap();
                }
                log.sync().unwrap();
                assert!(
                    log.active_segment_id() > 0,
                    "expected the log to have rolled (sealed earlier encrypted segments)"
                );
            }
            // Reopen: recovery of the sealed + active encrypted segments; read everything back.
            let log = open_enc(fs, cfg);
            let out = log.read_from(Offset::ZERO, 100).unwrap();
            assert_eq!(u8::try_from(out.len()).unwrap(), n);
            for (i, r) in out.iter().enumerate() {
                assert_eq!(&r.payload[..], &[b'r', u8::try_from(i).unwrap()][..]);
            }
        }

        #[test]
        fn wrong_or_missing_key_is_reported_never_garbage() {
            let fs = InMemoryFs::new();
            {
                let mut log = open_enc(fs.clone(), big_cfg());
                log.append(&payload_rec(b"", b"needs-key")).unwrap();
                log.sync().unwrap();
            }
            // RIGHT key-id, WRONG key bytes: open succeeds (open never decrypts); the READ is a
            // reported TagMismatch — never garbage, never a crash.
            let wrong = Log::open_encrypted(
                fs.clone(),
                ManualClock::new(),
                big_cfg(),
                Some(write_crypto(KEY_ID, 0xA1)),
                Some(ring(&[(KEY_ID, 0xFF)])),
            )
            .unwrap();
            match wrong.read_from(Offset::ZERO, 10) {
                Err(StorageError::Decrypt(DecryptError::TagMismatch)) => {}
                other => panic!("expected a reported TagMismatch, got {other:?}"),
            }
            // Keyring MISSING the segment's key-id: reported UnknownKeyId(1).
            let missing = Log::open_encrypted(
                fs,
                ManualClock::new(),
                big_cfg(),
                Some(write_crypto(KEY_ID, 0xA1)),
                Some(ring(&[(2, 0xB2)])),
            )
            .unwrap();
            match missing.read_from(Offset::ZERO, 10) {
                Err(StorageError::Decrypt(DecryptError::UnknownKeyId(1))) => {}
                other => panic!("expected a reported UnknownKeyId(1), got {other:?}"),
            }
        }

        #[test]
        fn nonce_ordinal_continues_across_a_restart() {
            // If resume reset the per-segment record counter, the post-restart record would be
            // encrypted under a REUSED nonce `(segment_id, 0)`. The reader derives the ordinal from the
            // OFFSET (`offset - base_offset`), so it would decrypt that record at ordinal 2 and FAIL the
            // tag. A clean read of all three across the restart proves the writer continued the counter,
            // so every record has a unique nonce end-to-end.
            let fs = InMemoryFs::new();
            {
                let mut log = open_enc(fs.clone(), big_cfg());
                log.append(&payload_rec(b"", b"n0")).unwrap();
                log.append(&payload_rec(b"", b"n1")).unwrap();
                log.sync().unwrap();
            }
            let mut log = open_enc(fs, big_cfg());
            log.append(&payload_rec(b"", b"n2")).unwrap();
            log.sync().unwrap();
            let out = log.read_from(Offset::ZERO, 10).unwrap();
            let got: Vec<&[u8]> = out.iter().map(|r| &r.payload[..]).collect();
            assert_eq!(got, vec![&b"n0"[..], &b"n1"[..], &b"n2"[..]]);
        }

        #[test]
        fn log_level_torn_encrypted_tail_recovers_bounded_and_survivors_decrypt() {
            // #780 phase 3 — the coverage-hardening test the phase-2 crypto review asked for: a
            // LOG-LEVEL (not just segment-unit) encrypted torn tail. An encrypted log with a DURABLE
            // prefix plus a TORN (corrupt) final encrypted frame must reopen to BOUNDED, REPORTED loss
            // (the torn tail is dropped and COUNTED) — never an early truncation of the good prefix —
            // and every surviving record must DECRYPT. This drives the real Log recovery path
            // (`open_inner` -> `recover` -> `finalize_at_rest`) on an encrypted segment, exercising the
            // shared `decoded_len` + `decode_encrypted` header-CRC-gated sizing end-to-end, not just the
            // segment-unit decode the earlier test covered.
            let survivors: [&[u8]; 5] = [
                b"alpha-secret",
                b"bravo-secret",
                b"charlie-secret",
                b"delta-secret",
                b"echo-secret",
            ];
            let fs = InMemoryFs::new();
            {
                let mut log = open_enc(fs.clone(), big_cfg());
                for p in survivors {
                    log.append(&payload_rec(b"k", p)).unwrap();
                }
                // A 6th record — the one we will TEAR. Appended + synced so it is physically framed on
                // disk (an append buffers until sync), then corrupted below so recovery must drop it as
                // a torn/bit-rotted final frame while the 5 durable survivors before it are kept.
                log.append(&payload_rec(b"k", b"TORN-TAIL-RECORD-that-must-be-lost"))
                    .unwrap();
                log.sync().unwrap();
            }
            // Walk the 5 durable frames key-free (the recovery-style sizing) to the start of the 6th,
            // then corrupt a byte inside the 6th frame's ciphertext so its CRC-over-ciphertext fails —
            // exactly the torn/crash-mid-write final frame. No key is used to place the tear.
            let raw = seg_bytes_from_fs(&fs, 0);
            let mut pos = SEGMENT_HEADER_LEN;
            for _ in 0..5 {
                let (_v, n) =
                    codec::decode_encrypted(&raw[pos..]).expect("a durable frame decodes");
                pos += n;
            }
            let (_v6, n6) =
                codec::decode_encrypted(&raw[pos..]).expect("the 6th (soon-torn) frame decodes");
            // A byte inside the 6th frame's ciphertext body (past its record header). Corrupting it
            // breaks the CRC over the ciphertext, which recovery catches WITHOUT the key.
            let corrupt_at = pos + RECORD_HEADER_LEN + 1;
            assert!(
                corrupt_at < pos + n6,
                "corruption lands inside the 6th frame"
            );
            let torn = [raw[corrupt_at] ^ 0xFF];
            fs.open(&segment_file_name(0))
                .unwrap()
                .write_all_at(&torn, u64::try_from(corrupt_at).unwrap())
                .unwrap();

            // Reopen with the SAME key: recovery finds the valid prefix, reports the torn tail, and the
            // survivors decrypt.
            let log = open_enc(fs, big_cfg());
            // (1) BOUNDED, REPORTED loss — in EITHER accounted form (a truncated-byte count or a
            //     loss-report event), never a silent drop.
            let reported = log.recovered_truncated_bytes() > 0 || !log.loss_report().is_empty();
            assert!(
                reported,
                "the torn encrypted tail must be REPORTED (truncated bytes {} / loss events {}), \
                 never silent",
                log.recovered_truncated_bytes(),
                log.loss_report().total_bytes_skipped()
            );
            // (2) NOT an early truncation: every DURABLE survivor is still present...
            let out = log.read_from(Offset::ZERO, 100).unwrap();
            assert_eq!(
                out.len(),
                5,
                "the good prefix must survive; ONLY the torn tail is lost (not an early truncation)"
            );
            // (3) ...and each survivor DECRYPTS to its original plaintext (decrypt-on-read), with the
            //     storage-internal ENCRYPTED bit cleared on the materialized record.
            for (i, r) in out.iter().enumerate() {
                assert_eq!(&r.payload[..], survivors[i], "survivor {i} decrypts");
                assert_eq!(&r.key[..], b"k");
                assert!(!r.flags.contains(RecordFlags::ENCRYPTED));
            }
        }
    }

    /// #1153: the startup orphan/restore-cache sweep for the reap-crash chain-gap edge. A reap of a
    /// REMOTE segment durably removes its manifest entry FIRST and only then best-effort deletes
    /// the cold object and any restore-cache file; a crash in between leaves a local `seg-<id>.log`
    /// for a now-reaped id BELOW the still-remote prefix (an unbootable `SegmentChainBroken` gap)
    /// and a leaked cold object. These tests build that EXACT crash state through the public API
    /// (an armed unlink fault + a delete-refusing backend on a real offload/restore/reap sequence)
    /// and prove: the pre-sweep scan fails, the swept open boots with every retained byte intact,
    /// the classification never touches a live or REMOTE file, the leaked object is swept when the
    /// backend attaches (never a REMOTE object), and the whole sweep is idempotent across crashes.
    mod cold_orphan_sweep {
        use super::*;
        use crate::cold::{ColdStoreError, FsColdStore};
        use crate::fault::FaultFs;

        /// Small segments so a modest workload rolls across many sealed segments (the cold-tiering
        /// test shape).
        fn cold_cfg() -> LogConfig {
            LogConfig {
                max_segment_bytes: 256,
                ..LogConfig::default()
            }
        }

        /// A [`ColdStore`] whose `delete` ALWAYS fails: the reap's best-effort object delete then
        /// behaves exactly as a crash at that step (the manifest entry is already durably gone, the
        /// object survives). `list` keeps the trait default (`None`), so attaching THIS store never
        /// runs the object sweep — the crash state stays inert while it is being built.
        #[derive(Debug)]
        struct RefusingDeleteStore {
            inner: FsColdStore<InMemoryFs>,
        }

        impl ColdStore for RefusingDeleteStore {
            fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ColdStoreError> {
                self.inner.put(key, bytes)
            }
            fn get(&self, key: &str) -> Result<Vec<u8>, ColdStoreError> {
                self.inner.get(key)
            }
            fn delete(&self, _key: &str) -> Result<(), ColdStoreError> {
                Err(ColdStoreError::Io(std::io::Error::other(
                    "injected: the process crashed before the reap's object delete",
                )))
            }
            fn exists(&self, key: &str) -> Result<bool, ColdStoreError> {
                self.inner.exists(key)
            }
        }

        /// Reads every retained record from `start` as `(offset, payload)` pairs.
        fn read_tail<F: Filesystem>(
            log: &Log<F, ManualClock>,
            start: Offset,
        ) -> Vec<(u64, Vec<u8>)> {
            log.read_from(start, 100_000)
                .unwrap()
                .into_iter()
                .map(|r| (r.offset.get(), r.payload.to_vec()))
                .collect()
        }

        /// Builds the EXACT #1153 crash state on a durable in-memory disk and returns
        /// `(data_fs, cold_fs, expected_tail, earliest)`: a real offload tiers the oldest segments
        /// out, restore-on-access re-materializes their cache files, and then `orphans` successive
        /// reaps of the (remote) oldest segment each "crash" between the DURABLE manifest-entry
        /// removal and the best-effort deletes — so each reaped id leaves BOTH a surviving
        /// restore-cache file below the still-remote prefix AND a leaked cold object.
        fn build_reap_crash_state(
            orphans: u64,
        ) -> (InMemoryFs, InMemoryFs, Vec<(u64, Vec<u8>)>, Offset) {
            let data_fs = InMemoryFs::new();
            let cold_fs = InMemoryFs::new();
            let (fault_fs, control) = FaultFs::new(data_fs.clone());
            let mut log = Log::open(fault_fs, ManualClock::new(), cold_cfg()).unwrap();
            log.set_cold_store(
                Arc::new(RefusingDeleteStore {
                    inner: FsColdStore::new(cold_fs.clone()),
                }),
                ColdStorageConfig::enabled(1),
            );
            for i in 0..60u64 {
                log.append(&Append {
                    timestamp_ms: 1_700_000_000_000 + i,
                    flags: RecordFlags::EMPTY,
                    key: b"",
                    headers: b"",
                    payload: &i.to_le_bytes(),
                })
                .unwrap();
                log.sync().unwrap();
            }
            let offloaded = log.offload_cold_segments().unwrap();
            assert!(
                offloaded > orphans,
                "need a still-remote prefix ABOVE the reaped ids (offloaded {offloaded}, \
                 reaping {orphans})"
            );
            // Restore-on-access: reading the offloaded prefix re-materializes each remote
            // segment's `seg-<id>.log` as a verified restore-cache file.
            let _ = log.read_from(Offset::ZERO, 100_000).unwrap();
            for id in 0..offloaded {
                assert!(
                    data_fs.exists(&segment_file_name(id)).unwrap(),
                    "the restore cache for remote segment {id} must exist"
                );
            }
            // The interrupted reaps, oldest-first: each durable manifest-entry removal COMMITS,
            // then the object delete fails (the refusing store) and the cache-file unlink fails
            // (the armed single-shot fault) — byte-for-byte the mid-reap crash window.
            for id in 0..orphans {
                control.fail_remove_on(1);
                log.reap_oldest_forced().unwrap().expect("a segment reaped");
                assert!(
                    !log.is_segment_remote(id),
                    "the manifest no longer records the reaped segment {id}"
                );
            }
            let earliest = log.earliest_offset();
            let expected_tail = read_tail(&log, earliest);
            drop(log); // the "crash": nothing after the durable manifest removals ever ran
            for id in 0..orphans {
                assert!(
                    data_fs.exists(&segment_file_name(id)).unwrap(),
                    "the orphaned cache file for reaped segment {id} survived"
                );
                assert!(
                    cold_fs.exists(&cold_object_name(id)).unwrap(),
                    "the cold object for reaped segment {id} leaked"
                );
            }
            (data_fs, cold_fs, expected_tail, earliest)
        }

        /// THE REPRO (#1153): on the exact crash state, the pre-sweep recovery scan fails
        /// `SegmentChainBroken` (the unbootable broker), and `Log::open` — which now runs the sweep
        /// BEFORE the chain-continuity check — boots and serves every retained record intact.
        #[test]
        fn reap_crash_orphan_breaks_the_scan_and_the_sweep_heals_the_boot() {
            let (data_fs, cold_fs, expected_tail, earliest) = build_reap_crash_state(1);

            // (1) WITHOUT the sweep: the recovery enumeration (local seg files minus the manifest's
            // REMOTE ids) hands the strict chain scan the orphan `seg-0.log` BELOW the still-remote
            // prefix — a local-chain gap — and the scan hard-fails. This is precisely the scan the
            // pre-#1153 `Log::open` ran on this state.
            let manifest = ColdManifest::open(data_fs.open(COLD_MANIFEST_FILE).unwrap()).unwrap();
            let ids: Vec<u64> = segment_ids(&data_fs)
                .unwrap()
                .into_iter()
                .filter(|id| !manifest.contains(*id))
                .collect();
            assert!(
                ids.contains(&0),
                "the orphan is in the pre-sweep enumeration"
            );
            let Err(err) =
                Log::<InMemoryFs, ManualClock>::scan_recover_chain(&data_fs, &ids, false)
            else {
                panic!("without the sweep the scan must FAIL on the orphan's gap");
            };
            assert!(
                matches!(err, StorageError::SegmentChainBroken { .. }),
                "without the sweep the boot fails on the orphan's gap, got {err:?}"
            );

            // (2) WITH the sweep: the open SUCCEEDS, the orphan is gone, and the log resumes at the
            // reap's earliest retained offset.
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert!(
                !data_fs.exists(&segment_file_name(0)).unwrap(),
                "the orphaned cache file was swept"
            );
            assert!(!log.is_segment_remote(0));
            assert_eq!(log.earliest_offset(), earliest);
            // (3) Every RETAINED record reads back intact (attach a backend for the remote fetches).
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            assert_eq!(
                read_tail(&log, earliest),
                expected_tail,
                "all remaining data is durable and intact after the swept boot"
            );
        }

        /// NEVER-DELETE-LIVE, at the classification level: for every bucket of the sweep's rule —
        /// REMOTE (a legit restore cache), above the remote prefix (a live-chain candidate),
        /// provably reaped (below the prefix, absent from the manifest), and the impossible
        /// mid-prefix hole — only the provably-reaped file is deleted; the ambiguous one is
        /// QUARANTINE-relocated byte-exact (never destroyed); the live and REMOTE files are never
        /// touched. Running the sweep again changes nothing (idempotence of the classification).
        #[test]
        fn classification_deletes_only_provably_reaped_and_quarantines_ambiguity() {
            let fs = InMemoryFs::new();
            let mut manifest =
                ColdManifest::open(fs.create_new(COLD_MANIFEST_FILE).unwrap()).unwrap();
            for id in [2u64, 4] {
                manifest
                    .insert(ColdEntry {
                        id,
                        base_offset: id * 10,
                        base_seq: id * 10,
                        record_count: 10,
                        max_timestamp_ms: 1,
                        byte_len: 4096,
                        crc32c: 0,
                        compacted: false,
                    })
                    .unwrap();
            }
            // One local file per classification bucket, each with distinct bytes.
            let write_seg = |id: u64, bytes: &[u8]| {
                let f = fs.create_new(&segment_file_name(id)).unwrap();
                f.write_all_at(bytes, 0).unwrap();
                f.sync_all().unwrap();
                fs.sync_dir().unwrap();
            };
            write_seg(0, b"reaped orphan below the remote prefix");
            write_seg(2, b"legit restore cache for a REMOTE id");
            write_seg(3, b"ambiguous hole INSIDE the remote prefix");
            write_seg(6, b"live chain member above the prefix");

            Log::<InMemoryFs, ManualClock>::sweep_reaped_orphan_caches(&fs, &manifest).unwrap();

            // id 0 (< min REMOTE, absent from the manifest): PROVABLY reaped -> hard-deleted (the
            // sweep completes the interrupted reap's own delete).
            assert!(!fs.exists(&segment_file_name(0)).unwrap());
            // id 2 (REMOTE): NEVER touched by the sweep.
            assert!(fs.exists(&segment_file_name(2)).unwrap());
            // id 6 (> max REMOTE): a live-chain candidate, NEVER touched.
            assert!(fs.exists(&segment_file_name(6)).unwrap());
            // id 3 (a non-manifest id INSIDE the prefix): ambiguous -> QUARANTINED byte-exact.
            assert!(!fs.exists(&segment_file_name(3)).unwrap());
            let orphans = fs.subdir(COLD_ORPHANS_SUBDIR).unwrap();
            let blob = orphans.open(&segment_file_name(3)).unwrap();
            let mut buf = vec![0u8; usize::try_from(blob.len().unwrap()).unwrap()];
            blob.read_exact_at(&mut buf, 0).unwrap();
            assert_eq!(
                buf, b"ambiguous hole INSIDE the remote prefix",
                "the ambiguous file's bytes are preserved verbatim, never destroyed"
            );

            // Idempotent: a re-run finds nothing to do and changes nothing.
            let before = fs.list().unwrap();
            Log::<InMemoryFs, ManualClock>::sweep_reaped_orphan_caches(&fs, &manifest).unwrap();
            assert_eq!(fs.list().unwrap(), before);
            assert!(fs.exists(&segment_file_name(2)).unwrap());
            assert!(fs.exists(&segment_file_name(6)).unwrap());
        }

        /// An EMPTY manifest has no remote prefix to classify against: the sweep must touch
        /// NOTHING (fail-closed), even with odd local files present.
        #[test]
        fn an_empty_manifest_sweeps_nothing() {
            let fs = InMemoryFs::new();
            let manifest = ColdManifest::open(fs.create_new(COLD_MANIFEST_FILE).unwrap()).unwrap();
            for id in [0u64, 5] {
                let f = fs.create_new(&segment_file_name(id)).unwrap();
                f.write_all_at(b"x", 0).unwrap();
                f.sync_all().unwrap();
            }
            fs.sync_dir().unwrap();
            let before = fs.list().unwrap();
            Log::<InMemoryFs, ManualClock>::sweep_reaped_orphan_caches(&fs, &manifest).unwrap();
            assert_eq!(
                fs.list().unwrap(),
                before,
                "nothing classifiable, nothing touched"
            );
        }

        /// A crash MID-RELOCATE leaves a partial copy in `orphans/` while the original is still in
        /// the flat directory. The re-run must REWRITE the copy from the still-present original
        /// (exact length, byte-exact) and only then unlink — never trust the partial copy.
        #[test]
        fn a_partial_quarantine_copy_from_a_crashed_sweep_is_rewritten_not_trusted() {
            let fs = InMemoryFs::new();
            let mut manifest =
                ColdManifest::open(fs.create_new(COLD_MANIFEST_FILE).unwrap()).unwrap();
            for id in [2u64, 4] {
                manifest
                    .insert(ColdEntry {
                        id,
                        base_offset: id * 10,
                        base_seq: id * 10,
                        record_count: 10,
                        max_timestamp_ms: 1,
                        byte_len: 4096,
                        crc32c: 0,
                        compacted: false,
                    })
                    .unwrap();
            }
            let f = fs.create_new(&segment_file_name(3)).unwrap();
            f.write_all_at(b"the real bytes", 0).unwrap();
            f.sync_all().unwrap();
            fs.sync_dir().unwrap();
            // The crash artifact: a LONGER garbage copy a prior interrupted sweep left behind.
            let orphans = fs.subdir(COLD_ORPHANS_SUBDIR).unwrap();
            let partial = orphans.create_new(&segment_file_name(3)).unwrap();
            partial
                .write_all_at(b"garbage from a torn earlier copy attempt", 0)
                .unwrap();
            partial.sync_all().unwrap();
            orphans.sync_dir().unwrap();

            Log::<InMemoryFs, ManualClock>::sweep_reaped_orphan_caches(&fs, &manifest).unwrap();

            assert!(
                !fs.exists(&segment_file_name(3)).unwrap(),
                "original unlinked"
            );
            let blob = orphans.open(&segment_file_name(3)).unwrap();
            let mut buf = vec![0u8; usize::try_from(blob.len().unwrap()).unwrap()];
            blob.read_exact_at(&mut buf, 0).unwrap();
            assert_eq!(
                buf, b"the real bytes",
                "the partial copy was rewritten from the original, exact length included"
            );
        }

        /// The ORPHANED-OBJECT sweep (#1153): attaching the backend deletes the cold object a
        /// crashed reap leaked (its id is durably absent from the manifest and below the
        /// still-remote prefix) — and NEVER an object the manifest still records REMOTE (those are
        /// the sole durable copies of live data).
        #[test]
        fn attaching_the_store_sweeps_the_leaked_object_but_never_a_remote_one() {
            let (data_fs, cold_fs, expected_tail, earliest) = build_reap_crash_state(1);
            let mut log = Log::open(data_fs, ManualClock::new(), cold_cfg()).unwrap();
            let remote_ids: Vec<u64> = (0..64).filter(|&id| log.is_segment_remote(id)).collect();
            assert!(
                !remote_ids.is_empty() && !remote_ids.contains(&0),
                "a still-remote prefix above the reaped id, got {remote_ids:?}"
            );
            assert!(
                cold_fs.exists(&cold_object_name(0)).unwrap(),
                "the leak, pre-attach"
            );

            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );

            assert!(
                !cold_fs.exists(&cold_object_name(0)).unwrap(),
                "the reaped id's leaked object is swept when the backend attaches"
            );
            for &id in &remote_ids {
                assert!(
                    cold_fs.exists(&cold_object_name(id)).unwrap(),
                    "object {id} is still manifest-REMOTE and must SURVIVE the sweep"
                );
            }
            assert_eq!(
                read_tail(&log, earliest),
                expected_tail,
                "reads intact after the sweep"
            );
        }

        /// IDEMPOTENCE, end to end: TWO interrupted reaps leave two orphans; a crash MID-SWEEP
        /// (only part of the sweep's work done) re-runs cleanly at the next open; and a further
        /// reopen is a no-op on an already-clean directory — every boot lands on the same state.
        #[test]
        fn the_sweep_is_idempotent_and_a_crash_mid_sweep_rejoins_cleanly() {
            let (data_fs, cold_fs, expected_tail, earliest) = build_reap_crash_state(2);

            // Simulate the crash MID-SWEEP: the sweep's first unlink (seg 0) completed, then the
            // process died before the second (seg 1).
            data_fs.remove(&segment_file_name(0)).unwrap();
            data_fs.sync_dir().unwrap();

            // The next open re-runs the sweep from scratch and boots.
            let log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert!(
                !data_fs.exists(&segment_file_name(1)).unwrap(),
                "remaining orphan swept"
            );
            assert_eq!(log.earliest_offset(), earliest);
            drop(log);
            let after_first = data_fs.list().unwrap();

            // A reopen of the already-clean directory is a no-op: same files, same boot.
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert_eq!(
                data_fs.list().unwrap(),
                after_first,
                "the re-run sweep is a no-op"
            );
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            // Both leaked objects were swept on attach; the retained tail is intact.
            assert!(!cold_fs.exists(&cold_object_name(0)).unwrap());
            assert!(!cold_fs.exists(&cold_object_name(1)).unwrap());
            assert_eq!(read_tail(&log, earliest), expected_tail);
        }

        /// Appends `n` records (8-byte payloads), fsyncing each, so the workload rolls across many
        /// 256-byte segments.
        fn append_records<F: Filesystem>(log: &mut Log<F, ManualClock>, n: u64) {
            for i in 0..n {
                log.append(&Append {
                    timestamp_ms: 1_700_000_000_000 + i,
                    flags: RecordFlags::EMPTY,
                    key: b"",
                    headers: b"",
                    payload: &i.to_le_bytes(),
                })
                .unwrap();
                log.sync().unwrap();
            }
        }

        /// Builds the CONFIRMED PR-#1188-review repro state: a healthy log offloads a cold prefix
        /// to a plain [`FsColdStore`], then the dual-slot manifest checkpoint is overwritten with
        /// `0xFF` — external damage (both slots nonzero-sequence, both CRC-bad), classified
        /// `RecoveredCheckpoint::Damaged` and recovered as EMPTY (#1142). Returns
        /// `(data_fs, cold_fs, remote_object_keys)`; the keys are the SOLE durable copies of every
        /// offloaded record.
        fn build_damaged_manifest_state() -> (InMemoryFs, InMemoryFs, Vec<String>) {
            build_damaged_manifest_state_with_local_tail(0)
        }

        /// Like [`build_damaged_manifest_state`], but appends `extra_records` MORE records AFTER
        /// the (healthy) offload, leaving extra sealed LOCAL segments behind — so a later boot
        /// can offload (and thereby HEAL the damaged checkpoint) WITHOUT appending first, i.e.
        /// without the segment-roll `sync_dir`s that would incidentally make a pending sentinel
        /// directory entry durable and mask the #1188-review double-crash hole.
        fn build_damaged_manifest_state_with_local_tail(
            extra_records: u64,
        ) -> (InMemoryFs, InMemoryFs, Vec<String>) {
            let data_fs = InMemoryFs::new();
            let cold_fs = InMemoryFs::new();
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            append_records(&mut log, 60);
            let offloaded = log.offload_cold_segments().unwrap();
            assert!(
                offloaded >= 2,
                "need a real offloaded prefix, got {offloaded}"
            );
            append_records(&mut log, extra_records);
            drop(log);
            let objects: Vec<String> = (0..offloaded).map(cold_object_name).collect();
            for key in &objects {
                assert!(cold_fs.exists(key).unwrap(), "{key} offloaded");
            }
            // The reviewer repro's external damage: 0xFF over BOTH checkpoint slots.
            let ckpt = data_fs.open(COLD_MANIFEST_FILE).unwrap();
            let len = usize::try_from(ckpt.len().unwrap()).unwrap();
            ckpt.write_all_at(&vec![0xFF; len], 0).unwrap();
            ckpt.sync_all().unwrap();
            (data_fs, cold_fs, objects)
        }

        /// Boots once on the damaged manifest (which lands the durable sentinel) and PERSISTS OVER
        /// the damage: new appends + a new offload rewrite a VALID manifest whose min-remote id
        /// sits ABOVE every formerly-remote id — the exact precondition of the DELAYED-destruction
        /// variant.
        fn persist_over_damage(data_fs: &InMemoryFs, cold_fs: &InMemoryFs) {
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert!(
                data_fs.exists(COLD_MANIFEST_DAMAGED_FILE).unwrap(),
                "the damaged recovery was durably recorded"
            );
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            append_records(&mut log, 60);
            assert!(
                log.offload_cold_segments().unwrap() >= 1,
                "the persist-over offload must land a fresh valid manifest"
            );
        }

        /// THE CONFIRMED #1188 REVIEW BUG, exact repro: a damaged manifest recovers EMPTY (#1142
        /// availability) and the broker BOOTS — but pre-fix, `sweep_orphan_cold_objects` then took
        /// the empty-manifest floor fallback (the oldest LOCAL slot id, ABOVE every
        /// formerly-remote id), so the next `set_cold_store` attach classified EVERY remote object
        /// "provably reaped" and hard-deleted the SOLE copies. Now: the boot durably records the
        /// damage (`cold-manifest.damaged`, fsynced), the attach-time sweep REFUSES with an
        /// operator warning, and every object survives.
        #[test]
        fn a_damaged_manifest_boot_refuses_the_sweeps_and_every_sole_copy_survives() {
            let (data_fs, cold_fs, objects) = build_damaged_manifest_state();

            // Reopen: BOOTS (availability-over-consistency), recovers the manifest EMPTY, and
            // durably records the damage (fsynced sentinel file + directory entry).
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert!(
                data_fs.exists(COLD_MANIFEST_DAMAGED_FILE).unwrap(),
                "the damaged recovery must be durably recorded in the sentinel"
            );

            // Attach the store under a warn-capturing subscriber: the object sweep must REFUSE,
            // loudly.
            let warnings = logged(|| {
                log.set_cold_store(
                    Arc::new(FsColdStore::new(cold_fs.clone())),
                    ColdStorageConfig::enabled(1),
                );
            });
            for key in &objects {
                assert!(
                    cold_fs.exists(key).unwrap(),
                    "sole copy {key} must SURVIVE the damaged-manifest attach"
                );
            }
            let joined = warnings.join("\n");
            assert!(
                joined.contains("sweep REFUSED") && joined.contains("cold-manifest.damaged"),
                "the refusal must warn the operator what happened and how to recover, got: {joined}"
            );
        }

        /// The DELAYED variant: after the damaged-empty recovery, a NEW offload persists a VALID
        /// manifest whose min-remote id sits ABOVE every formerly-remote id. A LATER boot then
        /// sees a healthy manifest — the in-memory damaged flag is gone — and pre-fix the object
        /// sweep's MAIN (min-remote-floor) branch would classify every old object "provably
        /// reaped" and destroy it. The DURABLE sentinel is what still blocks both sweeps.
        #[test]
        fn the_delayed_variant_is_blocked_by_the_durable_sentinel() {
            let (data_fs, cold_fs, old_objects) = build_damaged_manifest_state();
            persist_over_damage(&data_fs, &cold_fs);

            // The LATER boot: the manifest is valid again; only the sentinel remembers the damage.
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert!(
                data_fs.exists(COLD_MANIFEST_DAMAGED_FILE).unwrap(),
                "the sentinel survives the persist-over"
            );
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            for key in &old_objects {
                assert!(
                    cold_fs.exists(key).unwrap(),
                    "old sole-copy {key} must survive the delayed variant"
                );
            }
        }

        /// The sentinel is cleared ONLY by explicit operator action: after reconciling the cold
        /// store, deleting `cold-manifest.damaged` re-enables both sweeps, which then run normally
        /// against the (healthy) manifest — the stranded pre-damage objects are reclaimed as
        /// manifest-absent-below-the-floor, every manifest-REMOTE object survives, and every
        /// retained record still reads back.
        #[test]
        fn clearing_the_sentinel_re_enables_the_sweeps() {
            let (data_fs, cold_fs, old_objects) = build_damaged_manifest_state();
            persist_over_damage(&data_fs, &cold_fs);

            // The explicit operator action (after reconciliation, per docs/TIERED_STORAGE.md).
            data_fs.remove(COLD_MANIFEST_DAMAGED_FILE).unwrap();
            data_fs.sync_dir().unwrap();

            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            // The sweep RAN again: the stranded (manifest-absent, below-the-floor) old objects are
            // reclaimed...
            for key in &old_objects {
                assert!(
                    !cold_fs.exists(key).unwrap(),
                    "{key} is reclaimed once the operator clears the sentinel"
                );
            }
            // ...while every manifest-REMOTE object and every retained record is intact.
            let remote_ids: Vec<u64> = (0..1024).filter(|&id| log.is_segment_remote(id)).collect();
            assert!(!remote_ids.is_empty(), "the persist-over prefix is remote");
            for &id in &remote_ids {
                assert!(cold_fs.exists(&cold_object_name(id)).unwrap());
            }
            let earliest = log.earliest_offset();
            assert!(
                !read_tail(&log, earliest).is_empty(),
                "the retained records read back through the re-enabled state"
            );
        }

        /// The #1188 verify-review MEDIUM: the sentinel's `AlreadyExists` arm must ALSO leave the
        /// directory entry durable. The double-crash repro: boot A detects the damage and CREATES
        /// the sentinel file, but its dir fsync fails (a crash/EIO before the entry is durable);
        /// boot B re-detects the damage and hits `AlreadyExists` — pre-fix it returned WITHOUT
        /// ever fsyncing the directory; B's offload then HEALS the checkpoint (the
        /// manifest-insert file fsync is the commit), and a power cut in the heal→dir-fsync
        /// window drops the never-fsynced sentinel entry while the healed manifest survives. The
        /// next boot then sees a valid manifest, no damaged flag, and no sentinel — and its
        /// attach sweep hard-deletes every formerly-remote SOLE copy. With the fix, boot B's
        /// `AlreadyExists` path re-runs the dir fsync, the sentinel survives the cut, and the
        /// sweeps still refuse.
        #[test]
        fn already_exists_sentinel_must_still_end_up_durable() {
            // Extra sealed LOCAL segments, so boot B can offload (heal) WITHOUT appending —
            // a segment roll's own `sync_dir` would incidentally make the pending sentinel
            // entry durable and mask the hole.
            let (data_fs, cold_fs, objects) = build_damaged_manifest_state_with_local_tail(60);

            // BOOT A: detects the damage and CREATES the sentinel file, but the dir fsync fails
            // — the open fails visibly, leaving a sentinel entry that is present but NOT durable.
            let (fault_fs, control) = FaultFs::new(data_fs.clone());
            control.set_fail_sync_dir(true);
            assert!(
                Log::open(fault_fs.clone(), ManualClock::new(), cold_cfg()).is_err(),
                "boot A must surface the failed sentinel dir fsync"
            );
            assert!(
                data_fs.exists(COLD_MANIFEST_DAMAGED_FILE).unwrap(),
                "the sentinel FILE was created (its directory entry is just not durable yet)"
            );

            // BOOT B: the transient fault is gone; the still-damaged manifest re-detects, and
            // `record_cold_manifest_damage` takes the AlreadyExists arm. THE FIX: this boot must
            // re-fsync the directory, making the sentinel entry durable.
            control.set_fail_sync_dir(false);
            drop(Log::open(fault_fs.clone(), ManualClock::new(), cold_cfg()).unwrap());
            data_fs.simulate_power_loss();
            assert!(data_fs.exists(COLD_MANIFEST_DAMAGED_FILE).unwrap());
            let mut log = Log::open(fault_fs, ManualClock::new(), cold_cfg()).unwrap();
            log.set_cold_store(
                Arc::new(FsColdStore::new(cold_fs.clone())),
                ColdStorageConfig::enabled(1),
            );
            // B's offload HEALS the checkpoint: the manifest insert's own file fsync commits a
            // valid slot over the damaged file. The re-armed dir-fsync fault then fails the
            // offload's trailing `sync_dir`: the exact window between the heal and the dir fsync. The
            // one before that is for a deletion that the last run may have made.
            control.fail_sync_dir_after(control.sync_dir_count() + 2);
            assert!(
                log.offload_cold_segments().is_err(),
                "the offload must reach (and fail at) the post-heal dir fsync"
            );
            drop(log);

            // The power cut: every non-durable directory entry drops; every surviving file
            // reverts to its last-fsynced content — which for the manifest INCLUDES the heal.
            data_fs.simulate_power_loss();

            // The next boot: a VALID (healed) manifest, no in-memory damaged flag. Only a
            // DURABLE sentinel entry still remembers the damage.
            let mut log = Log::open(data_fs.clone(), ManualClock::new(), cold_cfg()).unwrap();
            assert!(
                log.cold_offloaded_count() >= 1,
                "the healed manifest must survive the cut (the delayed-destruction precondition)"
            );
            assert!(
                data_fs.exists(COLD_MANIFEST_DAMAGED_FILE).unwrap(),
                "the sentinel must survive the power cut: the AlreadyExists boot must have \
                 re-fsynced its directory entry"
            );
            let warnings = logged(|| {
                log.set_cold_store(
                    Arc::new(FsColdStore::new(cold_fs.clone())),
                    ColdStorageConfig::enabled(1),
                );
            });
            let joined = warnings.join("\n");
            assert!(
                joined.contains("sweep REFUSED"),
                "the attach sweep must still REFUSE on the surviving sentinel, got: {joined}"
            );
            for key in &objects {
                assert!(
                    cold_fs.exists(key).unwrap(),
                    "formerly-remote sole copy {key} must survive the double-crash sequence"
                );
            }
        }
    }
}
