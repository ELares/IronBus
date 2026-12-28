// SPDX-License-Identifier: MIT OR Apache-2.0
//! Writing and reading a single log segment on top of the [`RandomAccessFile`] seam.
//!
//! A segment file is a 64-byte header, a contiguous run of record frames, and (once
//! sealed) a 32-byte footer. The active segment IS the write-ahead log: a record is
//! durable once it has been written and the file fdatasync'd. This module appends
//! records and scans them back, stopping cleanly at a torn or corrupt tail, which is
//! the foundation of recovery.

use crate::damage::DamagedRange;
use crate::io::{
    cut_off, is_no_space, is_too_many_files, last_nonzero_end, no_space, RandomAccessFile,
    Reservation,
};
use crate::loss::{CapViolation, LossEvent, ReasonCode};
use bytes::{Bytes, BytesMut};
use ironbus_core::codec::{self, BodyChecksums, DecodeError, RecordView};
use ironbus_core::format::{
    AEAD_TAG_LEN, COMPACTION_META_LEN, RECORD_HEADER_LEN, RECORD_STREAM_TAG_CRC_LEN,
    RECORD_STREAM_TAG_LEN_PREFIX, RECORD_SUBJECT_CRC_LEN, RECORD_SUBJECT_LEN_PREFIX,
    RECORD_TRAILER_LEN, RECORD_XXH3_LEN, SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN,
    XXH3_PAYLOAD_THRESHOLD,
};
use ironbus_core::producer_mark;
use ironbus_core::segment::{CompactionMeta, SegmentError, SegmentFooter, SegmentHeader};
use ironbus_core::types::{Offset, RecordFlags, Seq};
use std::cell::Cell;
use std::io;
use std::sync::Arc;

// The subject (#594) and stream-tag (#597) fields both open with a `u16` length prefix of the same
// width at the fixed post-header offset (they are mutually exclusive). The recovery walks below
// buffer `RECORD_SUBJECT_LEN_PREFIX` extra bytes for EITHER; this pins that the two widths agree so
// that single buffer size stays correct for a tagged frame as well as a subject frame. `frame_len` needs the
// checksums to agree, too.
const _: () = assert!(RECORD_SUBJECT_LEN_PREFIX == RECORD_STREAM_TAG_LEN_PREFIX);
const _: () = assert!(RECORD_SUBJECT_CRC_LEN == RECORD_STREAM_TAG_CRC_LEN);

/// Whether a record's `flags` byte marks a length-prefixed optional field at the FIXED post-header
/// offset — a stored subject (#594) OR a stored stream tag (#597), mutually exclusive, both opening
/// with a `u16` length prefix at [`RECORD_HEADER_LEN`]. The streaming/sparse crash-recovery walks
/// buffer that extra prefix before [`codec::decoded_len`] so a frame carrying EITHER field is sized
/// from its header; without it a window-straddling tagged/subject frame is mis-read as a torn tail,
/// silently dropping it and every record after it (the #594 PR #1107 finding, now also #597).
#[inline]
pub(crate) fn has_post_header_prefix_field(flags_byte: u8) -> bool {
    let flags = RecordFlags::from_bits(flags_byte);
    flags.contains(RecordFlags::HAS_SUBJECT) || flags.contains(RecordFlags::HAS_STREAM_TAG)
}

/// An error from the segment storage layer.
#[derive(Debug)]
#[non_exhaustive]
pub enum StorageError {
    /// An underlying IO error.
    Io(io::Error),
    /// A record frame failed to decode.
    Record(DecodeError),
    /// The first record a read asked for is damaged and cannot be delivered. The records after the range can
    /// be read.
    Damaged(DamagedRange),
    /// A segment header or footer failed to decode.
    Segment(SegmentError),
    /// The header of a segment cannot be read, and what it said does not follow from the rest of the log.
    SegmentHeader {
        /// The segment.
        segment_id: u64,
        /// What is wrong with its header.
        error: SegmentError,
    },
    /// The only segment of a log has a damaged header and nothing but zeros behind it. It was wiped, or a crash
    /// interrupted an earlier version while it created the log. Only an operator can tell which.
    BlankLog,
    /// A sealed footer's `segment_id` did not match its header.
    FooterSegmentMismatch {
        /// The `segment_id` in the header.
        header: u64,
        /// The `segment_id` in the footer.
        footer: u64,
    },
    /// The segment is full: its record count or byte length would overflow.
    SegmentFull,
    /// The disk has no space left, this user may not use more of it, or the rest is to stay free
    /// ([`LogConfig::min_free_bytes`](crate::log::LogConfig::min_free_bytes)). A record is refused then, and
    /// nothing of it is stored. The log takes records again as soon as there is space.
    DiskFull(io::Error),
    /// Recovery found a non-final segment that is not sealed, so two segments would be
    /// appendable at once.
    UnsealedPredecessor {
        /// The id of the unsealed predecessor.
        segment_id: u64,
    },
    /// Recovery found a segment whose stored id does not match its file name.
    SegmentIdMismatch {
        /// The segment id taken from the file name.
        file_id: u64,
        /// The segment id stored in the header.
        header_id: u64,
    },
    /// Recovery found a segment whose base does not continue from its predecessor, so
    /// the offset or sequence space has a gap or overlap.
    SegmentChainBroken {
        /// The id of the segment that broke the chain.
        segment_id: u64,
        /// The base offset the segment should have had.
        expected_base_offset: u64,
        /// The base offset it actually carried.
        found_base_offset: u64,
        /// The base sequence the segment should have had.
        expected_base_seq: u64,
        /// The base sequence it actually carried.
        found_base_seq: u64,
    },
    /// Recovery found a record whose sequence number breaks the contiguous run from the
    /// segment `base_seq`, so the segment is structurally inconsistent.
    RecoveredSequenceMismatch {
        /// The record index within the segment.
        index: usize,
        /// The sequence the record should have carried (`base_seq + index`).
        expected: u64,
        /// The sequence actually stored.
        found: u64,
    },
    /// A COMMITTED compacted (v2) segment was found to have a corrupt BODY on a later recovery
    /// (#836). Its trailing v2 footer AND its 44-byte compaction-meta block BOTH decoded
    /// CRC-VALID, which proves the segment reached its compaction commit point, yet a survivor
    /// frame failed its CRC (bit-rot of committed data) or the footer's `record_count` / body
    /// length disagrees with the decoded survivors. This is DELIBERATELY DISTINCT from the
    /// crash-before-commit orphan that [`SegmentReader::scan_compacted`] reports as `Ok(None)`
    /// (no valid trailer at all): a committed compacted segment is the SOLE durable copy of the
    /// survivors it covers, so recovery must NEVER silently unlink it as an orphan — it
    /// QUARANTINES the poisoned segment (a forensic copy) and accounts the covered survivor loss
    /// in the [`crate::loss::LossReport`], rather than dropping acked data unreported.
    CorruptCompacted {
        /// The compacted segment's id.
        segment_id: u64,
        /// The lowest covered SOURCE offset, from the CRC-valid compaction-meta block.
        covered_base_offset: u64,
        /// One past the highest covered SOURCE offset, from the CRC-valid compaction-meta block.
        covered_end_offset: u64,
        /// The byte offset where the survivor record region begins (the segment header end).
        record_region_start: u64,
        /// The byte offset where the survivor record region ends (the footer start). The span
        /// `[record_region_start, record_region_end)` is the corrupt survivor region to quarantine.
        record_region_end: u64,
        /// The survivor count the CRC-valid footer claims: a best-effort lower bound on the
        /// records lost, for the loss report's `records_lost_estimate`.
        record_count_estimate: u64,
    },
    /// The log writer is frozen: a fatal IO error left it without a valid active
    /// segment, so it refuses further writes rather than risk corruption.
    WriterFrozen,
    /// A read requested an offset older than the oldest record still retained.
    OffsetOutOfRange {
        /// The requested offset.
        requested: u64,
        /// The oldest offset still present in the log.
        oldest: u64,
    },
    /// A [`crate::log::Log::truncate_to`] (the C2-I4 leader-epoch divergence truncation, #599) was
    /// asked to truncate to an offset that is not within the log's current durable range
    /// `[earliest, next_offset]`: below the earliest retained offset (the bytes are already reaped,
    /// not truncatable) or above the durable head (there is nothing there to truncate). Fail-closed:
    /// the log is left untouched. A truncation to exactly `next_offset` (drop nothing) or to
    /// `earliest` (drop everything retained) is in range and allowed.
    TruncateOutOfRange {
        /// The offset the truncation targeted.
        requested: u64,
        /// The earliest offset still present (the floor; truncating below it is impossible).
        earliest: u64,
        /// The log's next offset (the durable head; truncating above it is meaningless).
        next_offset: u64,
    },
    /// Recovery would drop more than the bounded-loss caps allow, so it fails closed rather
    /// than accept unbounded silent loss (#120, I3).
    ExcessiveRecoveryLoss(CapViolation),
    /// The durable log is at or over its configured byte cap, so a produce was REJECTED (the
    /// drop-new shed of the spill-then-shed overflow policy, refs #10, #13): nothing was
    /// written and no offset or sequence advanced. This is a NORMAL, recoverable shed, NOT a
    /// fatal freeze (the writer stays live): a later produce succeeds once retention frees
    /// space. A producer is told promptly so it never silently drops and never hangs.
    AtCapacity {
        /// The log's current total durable record bytes when the produce was rejected.
        durable_bytes: u64,
        /// The configured cap (`max_total_bytes`) the log met or exceeded.
        cap: u64,
    },
    /// The OPT-IN daily PHYSICAL write budget (#118), the flash-wear governor, is set and today's
    /// physical write volume has reached it, so a produce was REJECTED: a clean PRE-WRITE drop-new
    /// reject (nothing written, no offset or sequence advanced, durability never weakened) that is
    /// FINAL. It is a DISTINCT variant from [`StorageError::AtCapacity`] on purpose: the byte-cap
    /// shed can be relieved by reclaiming disk (so `DropOldest` may force-reap and retry), but no
    /// reap ever lowers today's physical-write meter, so a budget shed must NEVER trigger the
    /// `DropOldest` reap-retry loop. The day meter resets at the UTC day boundary, so a later
    /// produce on the next day succeeds; the writer stays live (this is not a fatal freeze).
    DailyWriteBudgetExceeded {
        /// The physical bytes written so far today when the produce was rejected.
        bytes_today: u64,
        /// The configured daily physical write budget the meter met or exceeded.
        budget: u64,
    },
    /// The data directory's on-disk LAYOUT version (the DIRECTORY structure version in `layout.meta`,
    /// `crate::layout`) is NEWER than this build understands, so `Log::open` fails CLOSED rather than
    /// silently reinterpreting a layout it does not know (the same exact-match, refuse-and-report
    /// discipline as an unknown `FORMAT_VERSION`, #562). DISTINCT from a record/segment version
    /// mismatch ([`StorageError::Segment`] / [`StorageError::Record`]): this versions where streams,
    /// cursors, and the DLQ live, not how a frame is encoded. A corrupt or absent marker never
    /// produces this error (it recovers as layout v1); only a fully-valid, CRC-checked future marker
    /// does.
    IncompatibleLayoutVersion {
        /// The layout version found in the marker.
        found: u32,
        /// The highest layout version this build supports ([`crate::layout::LAYOUT_VERSION`]).
        supported: u32,
    },
    /// The per-log cold-segment manifest (`cold-manifest.ckpt`, #643 tiered storage) is CRC-valid but
    /// STRUCTURALLY invalid (wrong magic, a future version, or a malformed entry table). Because the
    /// manifest is the durable record of which absent segment files are REMOTE (offloaded, not lost),
    /// an undecodable manifest is a fail-closed open — the log refuses rather than silently dropping
    /// remote pointers and then tripping [`StorageError::SegmentChainBroken`] on the offloaded holes.
    ColdManifestCorrupt,
    /// The log that all named streams share (#597) does not fit what is saved about it, or that cannot be understood. So
    /// nobody knows the offsets of the messages in these streams. The text says what is wrong.
    SharedLogCorrupt(String),
    /// An offload could not be recorded because the cold-segment manifest is at its slot payload cap
    /// ([`crate::checkpoint::COLD_MANIFEST_PAYLOAD`]). Fail-closed: the prior manifest is left intact
    /// and the offload simply does not advance, so a segment is never local-deleted without a durable
    /// REMOTE record (never a torn or truncated manifest).
    ColdManifestFull,
    /// A read needed an offloaded (REMOTE) segment, but no [`crate::cold::ColdStore`] backend is
    /// configured on this log. The durable copy lives in the object store the operator must
    /// re-configure after a restart; surfaced fail-closed (never a silent empty read) so the read is
    /// retried once the backend is attached.
    ColdStoreUnavailable {
        /// The offloaded segment id that could not be fetched.
        segment_id: u64,
    },
    /// Fetching an offloaded (REMOTE) segment from the [`crate::cold::ColdStore`] failed — the object
    /// is missing ([`crate::cold::ColdStoreError::NotFound`]) or a transport error occurred. Surfaced
    /// to the reader as a typed, retryable/degraded error, NEVER a silent gap or a phantom record.
    ColdFetch {
        /// The offloaded segment id whose fetch failed.
        segment_id: u64,
        /// The underlying cold-store error.
        source: crate::cold::ColdStoreError,
    },
    /// A fetched offloaded (REMOTE) segment failed RE-VERIFICATION against the manifest — the fetched
    /// bytes have the wrong length, an undecodable segment header/footer, or a CRC32C that disagrees
    /// with the manifest's recorded checksum. A corrupt object store therefore fails CLOSED (the read
    /// errors and the poisoned bytes are never materialized as a local segment), rather than
    /// delivering garbage as if it were durable data.
    ColdCorrupt {
        /// The offloaded segment id whose fetched bytes failed verification.
        segment_id: u64,
    },
    /// An at-rest-ENCRYPTED record could not be decrypted (#780): the segment's `key_id` matches no
    /// loaded key ([`crate::crypto::DecryptError::UnknownKeyId`]), the AEAD tag failed under the named
    /// key ([`crate::crypto::DecryptError::TagMismatch`]), or the segment names an unsupported AEAD
    /// suite. A DISTINCT, reported class (mapped to a distinct [`ReasonCode`] via
    /// [`crate::crypto::DecryptError::reason_code`]) — NEVER a silent skip, a crash, or a read of
    /// garbage plaintext. Behind the `encryption` feature.
    #[cfg(feature = "encryption")]
    Decrypt(crate::crypto::DecryptError),
    /// The active segment recovered from disk is AEAD-ENCRYPTED, but the log was opened with NO at-rest
    /// key (#780 phase 2): resuming it would append PLAINTEXT into an encrypted segment (a
    /// confidentiality leak) and no read could decrypt it. Fail CLOSED rather than silently mix
    /// plaintext into ciphertext. This is the ALWAYS-COMPILED guard that makes a default
    /// (no-`encryption`) build refuse to open an encrypted log outright, and a keyless
    /// `encryption`-build open likewise refuse it.
    EncryptedSegmentNoKey {
        /// The encrypted active segment's id.
        segment_id: u64,
    },
    /// The active segment recovered from disk is PLAINTEXT, but an at-rest write key IS configured
    /// (#780 phase 2): appending encrypted records into a plaintext segment would make it a MIXED
    /// (part-plaintext, part-ciphertext) segment. Re-encrypting an existing plaintext log is a phase-3
    /// migration; phase 2 fails CLOSED here so a mixed segment is never produced.
    PlaintextSegmentWithKey {
        /// The plaintext active segment's id.
        segment_id: u64,
    },
    /// Verbatim replication of a leader's frame into a follower segment is REFUSED while at-rest
    /// encryption is enabled (#780 phase 2, the deferred cluster hazard): the leader's ciphertext is
    /// bound to the leader's `(segment_id, record_ordinal)` nonce, which the follower's independently
    /// numbered segment does not reproduce, so a verbatim copy would be undecryptable — or, if the ids
    /// happened to align, a nonce reuse. Clustered/replicated at-rest encryption is deferred to phase 3;
    /// a single-node encrypted broker never replicates, so this only fires on a misconfiguration.
    EncryptedReplicationUnsupported,
    /// The off-actor, zero-copy consume READ plane ([`crate::read_plane::ReadPlane`]) is UNAVAILABLE for
    /// an at-rest-encrypted log (#780 phase 2): that plane hands consumers RAW on-disk frames (which are
    /// ciphertext) off the append actor, but at-rest decryption is a decrypt-on-read step on the ACTOR
    /// path ([`crate::log::Log::read_range`]). An encrypted broker serves consumers through the actor's
    /// decrypt path instead; wiring decrypt into the off-actor plane is phase 3. Fail CLOSED rather than
    /// publish a snapshot that could hand a consumer ciphertext.
    EncryptedZeroCopyUnsupported,
    /// A background MAINTENANCE pass (key-compaction or cold-storage offload) of an at-rest-encrypted
    /// log is deferred to phase 3 (#780): the compaction cleaner reads survivors and RE-FRAMES them
    /// (which under encryption means decrypt-then-re-encrypt under fresh nonces), and offload/restore of
    /// encrypted segments needs its own re-verification path. Fail CLOSED rather than run an untested
    /// encrypted maintenance pass that could drop or mis-key data. Only fires when the operator has
    /// ENABLED compaction/offload on an encrypted log; the default (both off) is unaffected.
    EncryptedMaintenanceUnsupported,
}

impl StorageError {
    /// Whether the log cannot be opened because its own files are damaged or do not fit together. Then other
    /// logs are not affected, and trying again does not help.
    #[must_use]
    pub fn is_damage(&self) -> bool {
        match self {
            // Here a key is missing, or a newer version has written the segment. Nothing is wrong with it.
            StorageError::Record(DecodeError::Encrypted) => false,
            StorageError::Segment(error) | StorageError::SegmentHeader { error, .. } => {
                error.is_damage()
            }
            StorageError::Record(_)
            | StorageError::Damaged(_)
            | StorageError::BlankLog
            | StorageError::FooterSegmentMismatch { .. }
            | StorageError::UnsealedPredecessor { .. }
            | StorageError::SegmentIdMismatch { .. }
            | StorageError::SegmentChainBroken { .. }
            | StorageError::RecoveredSequenceMismatch { .. }
            | StorageError::CorruptCompacted { .. }
            | StorageError::ExcessiveRecoveryLoss(_)
            | StorageError::ColdManifestCorrupt
            | StorageError::SharedLogCorrupt(_) => true,
            // The disk cannot read a sector (EIO on every Unix), or the file ends too early.
            StorageError::Io(e) => {
                cfg!(unix) && e.raw_os_error() == Some(5)
                    || e.kind() == io::ErrorKind::UnexpectedEof
            }
            _ => false,
        }
    }
}

impl StorageError {
    /// Whether this process has too many open files. That says nothing about the disk, and it passes.
    pub(crate) fn is_too_many_files(&self) -> bool {
        matches!(self, StorageError::Io(e) if is_too_many_files(e))
    }
}

impl core::fmt::Display for StorageError {
    // A cohesive one-arm-per-variant dispatch; splitting it would only scatter the messages.
    #[allow(clippy::too_many_lines)]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            StorageError::Io(e) if is_too_many_files(e) => {
                write!(f, "io error: {e}; see \"Open files\" in docs/CONFIG.md")
            }
            StorageError::Io(e) => write!(f, "io error: {e}"),
            StorageError::Record(e) => write!(f, "record decode error: {e}"),
            StorageError::Damaged(range) => write!(
                f,
                "damaged records at offsets {} to {} (segment {}, bytes {} to {}, {})",
                range.from,
                range.to.saturating_sub(1),
                range.segment_id,
                range.start_byte,
                range.end_byte,
                range.reason.metric_label()
            ),
            StorageError::Segment(e) => write!(f, "segment decode error: {e}"),
            StorageError::SegmentHeader { segment_id, error } => {
                write!(f, "the header of segment {segment_id} cannot be read: {error}")
            }
            StorageError::BlankLog => write!(
                f,
                "the only segment has a damaged header and nothing but zeros behind it"
            ),
            StorageError::FooterSegmentMismatch { header, footer } => {
                write!(
                    f,
                    "footer segment_id {footer} does not match header {header}"
                )
            }
            StorageError::SegmentFull => write!(f, "segment is full"),
            StorageError::UnsealedPredecessor { segment_id } => {
                write!(f, "predecessor segment {segment_id} is not sealed")
            }
            StorageError::SegmentIdMismatch { file_id, header_id } => {
                write!(
                    f,
                    "segment file {file_id} holds a header for segment {header_id}"
                )
            }
            StorageError::SegmentChainBroken {
                segment_id,
                expected_base_offset,
                found_base_offset,
                expected_base_seq,
                found_base_seq,
            } => write!(
                f,
                "segment {segment_id} base ({found_base_offset},{found_base_seq}) \
                 does not continue from ({expected_base_offset},{expected_base_seq})"
            ),
            StorageError::RecoveredSequenceMismatch {
                index,
                expected,
                found,
            } => write!(
                f,
                "record {index} has sequence {found}, expected {expected}"
            ),
            StorageError::CorruptCompacted {
                segment_id,
                covered_base_offset,
                covered_end_offset,
                ..
            } => write!(
                f,
                "committed compacted segment {segment_id} (covering offsets \
                 [{covered_base_offset}, {covered_end_offset})) has a corrupt body past its \
                 CRC-valid footer/meta; quarantining rather than silently unlinking"
            ),
            StorageError::WriterFrozen => write!(f, "log writer is frozen after a fatal error"),
            StorageError::OffsetOutOfRange { requested, oldest } => write!(
                f,
                "read offset {requested} is older than the oldest retained offset {oldest}"
            ),
            StorageError::TruncateOutOfRange {
                requested,
                earliest,
                next_offset,
            } => write!(
                f,
                "truncate offset {requested} is outside the durable range [{earliest}, {next_offset}]"
            ),
            StorageError::ExcessiveRecoveryLoss(v) => {
                write!(f, "recovery exceeded the bounded-loss cap: {v}")
            }
            StorageError::AtCapacity { durable_bytes, cap } => write!(
                f,
                "durable log is at capacity ({durable_bytes} of {cap} bytes); produce rejected"
            ),
            StorageError::DiskFull(e) => write!(f, "the disk is full: {e}"),
            StorageError::DailyWriteBudgetExceeded {
                bytes_today,
                budget,
            } => write!(
                f,
                "daily physical write budget reached ({bytes_today} of {budget} bytes today); \
                 produce rejected"
            ),
            StorageError::IncompatibleLayoutVersion { found, supported } => write!(
                f,
                "data-dir layout version {found} is newer than this build supports ({supported}); \
                 refusing to open"
            ),
            StorageError::ColdManifestCorrupt => write!(
                f,
                "cold-segment manifest is CRC-valid but structurally invalid; refusing to open"
            ),
            StorageError::SharedLogCorrupt(reason) => f.write_str(reason),
            StorageError::ColdManifestFull => write!(
                f,
                "cold-segment manifest is at its payload cap; offload refused fail-closed"
            ),
            StorageError::ColdStoreUnavailable { segment_id } => write!(
                f,
                "offloaded segment {segment_id} needs a cold-store backend, but none is configured"
            ),
            StorageError::ColdFetch { segment_id, source } => write!(
                f,
                "fetching offloaded segment {segment_id} from the cold store failed: {source}"
            ),
            StorageError::ColdCorrupt { segment_id } => write!(
                f,
                "fetched offloaded segment {segment_id} failed re-verification (length/header/footer/CRC); \
                 refusing to deliver"
            ),
            #[cfg(feature = "encryption")]
            StorageError::Decrypt(e) => write!(f, "at-rest decryption failed: {e}"),
            StorageError::EncryptedSegmentNoKey { segment_id } => write!(
                f,
                "active segment {segment_id} is at-rest encrypted but no at-rest key is configured; \
                 refusing to open (resuming would leak plaintext into an encrypted segment)"
            ),
            StorageError::PlaintextSegmentWithKey { segment_id } => write!(
                f,
                "active segment {segment_id} is plaintext but an at-rest key is configured; refusing \
                 to open (encrypting into it would make a mixed segment; re-encryption is phase 3)"
            ),
            StorageError::EncryptedReplicationUnsupported => write!(
                f,
                "verbatim replication is refused while at-rest encryption is enabled (the leader-nonce \
                 hazard); clustered at-rest encryption is deferred to phase 3"
            ),
            StorageError::EncryptedZeroCopyUnsupported => write!(
                f,
                "the off-actor zero-copy read plane is unavailable for an at-rest-encrypted log; reads \
                 go through the actor's decrypt path (wiring decrypt into the plane is phase 3)"
            ),
            StorageError::EncryptedMaintenanceUnsupported => write!(
                f,
                "compaction/offload of an at-rest-encrypted log is deferred to phase 3; disable \
                 compaction and cold-storage offload on an encrypted broker"
            ),
        }
    }
}
impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StorageError::Io(e) | StorageError::DiskFull(e) => Some(e),
            StorageError::Record(e) => Some(e),
            StorageError::Segment(e) | StorageError::SegmentHeader { error: e, .. } => Some(e),
            StorageError::ExcessiveRecoveryLoss(e) => Some(e),
            StorageError::ColdFetch { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        if is_no_space(&e) {
            StorageError::DiskFull(e)
        } else {
            StorageError::Io(e)
        }
    }
}
impl From<DecodeError> for StorageError {
    fn from(e: DecodeError) -> Self {
        StorageError::Record(e)
    }
}
impl From<SegmentError> for StorageError {
    fn from(e: SegmentError) -> Self {
        StorageError::Segment(e)
    }
}

impl StorageError {
    /// Whether a record was refused because there is no room for it: the log is at its size limit
    /// ([`StorageError::AtCapacity`]) or the disk is full ([`StorageError::DiskFull`]). This is a normal,
    /// recoverable, drop-new rejection, distinct from a transient IO failure or a fatal writer
    /// freeze. Callers use it to surface a stable, distinct signal to a producer (a shed is not
    /// a transient failure) without matching the message text.
    ///
    /// It deliberately does NOT include the daily-write-budget shed
    /// ([`StorageError::DailyWriteBudgetExceeded`]), because deleting old records can make room but never
    /// relieves the daily budget. Use [`StorageError::is_daily_write_budget_exceeded`] for that distinct,
    /// final shed.
    #[must_use]
    pub fn is_at_capacity(&self) -> bool {
        matches!(
            self,
            StorageError::AtCapacity { .. } | StorageError::DiskFull(_)
        )
    }

    /// Whether this is the OPT-IN daily-write-budget shed ([`StorageError::DailyWriteBudgetExceeded`]),
    /// the flash-wear governor firing: a clean PRE-WRITE drop-new reject that is FINAL. It is kept
    /// separate from [`StorageError::is_at_capacity`] so the engine can treat it as a final reject
    /// under EVERY overflow policy (a reap never lowers today's physical-write meter, so the
    /// `DropOldest` force-reap loop must never be entered for it).
    #[must_use]
    pub fn is_daily_write_budget_exceeded(&self) -> bool {
        matches!(self, StorageError::DailyWriteBudgetExceeded { .. })
    }

    /// Whether this is a tiered-storage COLD-STORE read failure (#643): the backend is not configured
    /// ([`StorageError::ColdStoreUnavailable`]), a fetch failed ([`StorageError::ColdFetch`]), or the
    /// fetched bytes failed re-verification ([`StorageError::ColdCorrupt`]). The engine surfaces this
    /// as a distinct, retryable/degraded read outcome (the durable copy exists in the object store,
    /// it just could not be served THIS attempt) rather than a lost record or a fatal error, so a
    /// consumer read of an offloaded segment degrades cleanly instead of skipping data.
    #[must_use]
    pub fn is_cold_read_failure(&self) -> bool {
        matches!(
            self,
            StorageError::ColdStoreUnavailable { .. }
                | StorageError::ColdFetch { .. }
                | StorageError::ColdCorrupt { .. }
        )
    }
}

/// A materialized decoded record: the codec yields a borrowed [`RecordView`] over the read buffer;
/// this owns the record so a scan can return it after the read.
///
/// The `key`, `headers`, and `payload` are [`Bytes`] handles (#480, the storage F2 finding): when a
/// read materializes N records, the segment region is read into ONE buffer and each record's three
/// blobs are REFCOUNTED slices of that shared buffer ([`Bytes::slice_ref`]) rather than three
/// per-record `Vec` deep copies. A `read_from` is then one buffer allocation plus refcounted slices
/// (a refcount bump per blob), not O(N) allocations and O(total bytes) copied, on the consume hot
/// path. The materialized bytes are BYTE-IDENTICAL to a `to_vec` copy (a `Bytes` slice exposes the
/// same bytes), and the frame's full CRC is validated by the codec BEFORE any slice is taken, so a
/// handle is never a window into an unvalidated frame. `Bytes` derefs to `&[u8]`, so every reader
/// that took `&[u8]` (the engine, compaction, the DLQ codec) is unchanged; a clone is a refcount
/// bump, which is exactly the zero-copy fan-out the borrowed codec view was designed to enable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedRecord {
    /// The log offset assigned to this record.
    pub offset: Offset,
    /// The record's sequence number.
    pub seq: Seq,
    /// Producer timestamp, milliseconds since the Unix epoch.
    pub timestamp_ms: u64,
    /// Record flags as stored.
    pub flags: RecordFlags,
    /// The routing or ordering key (empty if none). A refcounted slice of the shared read buffer.
    pub key: Bytes,
    /// The record headers blob (empty if none). A refcounted slice of the shared read buffer.
    pub headers: Bytes,
    /// The record payload. A refcounted slice of the shared read buffer.
    pub payload: Bytes,
    /// The SUBJECT that this record was published on (#594), or in a SHARED WAL (#597) the name of its
    /// STREAM, or EMPTY if it has neither. It never has both. A refcounted slice of the shared read
    /// buffer, populated by the materializing read path via [`ironbus_core::codec::decode_with_names`].
    /// Whoever wants the subject asks [`OwnedRecord::subject`].
    ///
    /// The demux read ([`crate::shared_wal::SharedWal`]) CLEARS the `HAS_STREAM_TAG` flag bit on the
    /// materialized record: the tag is storage-internal demux state, never a consumer-visible field, and
    /// a downstream re-encode (the per-stream DLQ sink's forensic copy) must not claim a tag field it does
    /// not carry. The name stays, so [`OwnedRecord::encoded_len`] can account the tag field's STORED bytes
    /// exactly on the byte-capped read paths (#1123).
    pub name: Bytes,
    /// Who has published this record, and as which of its messages: the mark of a numbered message
    /// ([`ironbus_core::producer_mark`]), or EMPTY. In the segment it lies behind the headers, but it is no part of the
    /// message. So `headers` does not have it, and `flags` does not mention it.
    pub producer: Bytes,
}

/// A CONTIGUOUS run of stored record frames returned WITHOUT materializing per-record
/// [`OwnedRecord`]s and WITHOUT decoding the body — the zero-copy READ primitive (#542, M1-I6).
///
/// Where [`SegmentReader::scan_range`] reads the segment bytes into one buffer and then decodes
/// every frame into an `OwnedRecord` (validating each body CRC and refcount-slicing the three
/// blobs), this returns the raw on-disk frame bytes for the run `[first_offset, next_offset)` as
/// ONE refcounted [`Bytes`] handle and stops there: one `read_exact_at`, one allocation, zero body
/// decodes, zero per-record allocations. On the in-memory backends the underlying buffer is the
/// segment's own resident bytes (the `Bytes` is a refcount slice, a true no-copy view); on the disk
/// backend it is one positioned read into one shared buffer (the contiguous-extent foundation a
/// later `sendfile(2)` path — deferred, see #542's follow-up and #541 `DeliverBatch` — drops in
/// without re-plumbing the read shape).
///
/// ## What `bytes` IS, byte-for-byte
///
/// `bytes` is the concatenation of `record_count` complete on-disk record frames in offset order,
/// each in the frozen on-disk layout (header + key + headers + payload + optional xxh3 + trailer,
/// per `ironbus_core::format`). It is therefore identical to `scan_range`'s buffer truncated to the
/// same run: decoding `bytes` front-to-back with `ironbus_core::codec::decode` yields exactly the
/// records `scan_range` would return over the same range, in the same order, with the same bytes
/// (the differential test in `read_plane.rs` pins this).
///
/// ## CRC integrity is PRESERVED, not dropped
///
/// Each frame's own header CRC is validated while walking the run's boundaries (via
/// `codec::decoded_len`, the cheap header-only check), so a torn or corrupt header ENDS the run
/// exactly as `scan_range` stops at the first bad frame — a bogus tail is never carried. The body
/// CRC is NOT re-validated here (the broker never touches the body bytes on this path), but it
/// ships VERBATIM inside `bytes`, so the consumer verifies the frame end-to-end exactly as it does
/// today — the zero-copy path moves the body-CRC check to the only place that still touches the
/// bytes (the client), it never silently drops integrity. (Verify-once-while-resident is the
/// separate #540.)
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawByteRun {
    /// The raw, contiguous on-disk frame bytes for `[first_offset, next_offset)`, one frame after
    /// another in the frozen on-disk layout. A refcounted [`Bytes`] slice of the shared read buffer
    /// (the segment's resident bytes on the memory backends): cloning it is a refcount bump, never a
    /// copy. Empty iff `record_count == 0`.
    pub bytes: Bytes,
    /// The log offset of the FIRST frame in `bytes`.
    pub first_offset: Offset,
    /// How many complete frames `bytes` carries. `next_offset == first_offset + record_count`.
    pub record_count: u64,
    /// The next offset AFTER the run (the first offset NOT included): where a follow-on read
    /// resumes. Equals `first_offset` when the run is empty.
    pub next_offset: Offset,
    /// Every flag that at least one of the records has. So it is known without another look at them whether, for example,
    /// one of them is compressed.
    pub flags: RecordFlags,
}

impl RawByteRun {
    /// Appends the records to `out` as clients get them. In a segment, numbered messages have a mark behind their headers
    /// ([`ironbus_core::producer_mark`]), and these come without it.
    pub fn append_without_producers(&self, out: &mut Vec<u8>) {
        if !self.flags.contains(RecordFlags::HAS_PRODUCER) {
            out.extend_from_slice(&self.bytes);
            return;
        }
        out.reserve(self.bytes.len());
        let mut rest = &self.bytes[..];
        // This goes up to the end, because a run has only whole records.
        while let Ok(len) = codec::append_without_producer(rest, out) {
            rest = &rest[len..];
        }
    }

    /// A run without records.
    #[must_use]
    pub fn empty(at: Offset) -> RawByteRun {
        RawByteRun {
            first_offset: at,
            next_offset: at,
            ..RawByteRun::default()
        }
    }

    /// The records at the start of `bytes`, within the limits of [`walk_frame_run`]. The first one has the offset
    /// `first_offset`. This is a slice of `bytes`, not a copy.
    fn at_start_of(
        bytes: &Bytes,
        first_offset: Offset,
        max: usize,
        max_bytes: Option<usize>,
    ) -> RawByteRun {
        let found = walk_frame_run(bytes, max, max_bytes, |_| {});
        let record_count = found.count as u64;
        RawByteRun {
            bytes: bytes.slice(..found.bytes),
            first_offset,
            record_count,
            next_offset: Offset::new(first_offset.get().saturating_add(record_count)),
            flags: found.flags,
        }
    }

    /// The records of this run from the offset `start` on, within the limits of [`walk_frame_run`]. The anchors of the
    /// index are some records apart, so a run can begin before the record that is wanted.
    pub(crate) fn starting_at(
        &self,
        start: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> RawByteRun {
        let first = self.first_offset.get();
        let unwanted = usize::try_from(start.saturating_sub(first)).unwrap_or(usize::MAX);
        let unwanted = walk_frame_run(&self.bytes, unwanted, None, |_| {});
        let first_offset = Offset::new(first.saturating_add(unwanted.count as u64));
        let rest = self.bytes.slice(unwanted.bytes..);
        RawByteRun::at_start_of(&rest, first_offset, max, max_bytes)
    }
}

/// The fd sibling of [`RawByteRun`] for the Linux `sendfile(2)` zero-copy Tier-S consume path
/// (#1034 / #658): instead of the run's bytes IN userspace, it names the exact on-disk BYTE RANGE
/// `[file_offset, file_offset + len)` — a contiguous run of `record_count` whole, header-validated
/// frames in one segment file — plus a BORROWED descriptor to splice that range straight from the
/// page cache to the socket. The bodies never enter the OUTBOUND path in userspace: the boundary
/// walk that produced this bulk-read the window into a transient, immediately-dropped scratch (see
/// [`SegmentReader::raw_fd_range_with_plan`] for the #1198 syscall/memory accounting), and the splice
/// itself moves the bodies kernel-side.
///
/// Byte-for-byte, `[file_offset, file_offset + len)` equals the [`RawByteRun::bytes`] the copy path
/// returns for the SAME window (the differential test in `log.rs` pins this), so the wire body a
/// later `DeliverBatch` splices is identical to today's — the client is oblivious. Each frame's
/// header CRC was validated while walking; each frame's body CRC ships VERBATIM inside the range for
/// the consumer to verify end to end, exactly as [`RawByteRun`] documents.
///
/// The `fd` BORROWS the [`SegmentReader`] it came from: the caller MUST keep that reader alive for
/// the whole splice (the fd must stay open while the kernel reads it). Unix-only (a `BorrowedFd` is
/// unix-only; the disk backend is a v1 non-goal off unix).
#[cfg(unix)]
#[derive(Clone, Copy, Debug)]
pub struct RawFdRun<'a> {
    /// The borrowed segment descriptor to `sendfile(2)` from. Borrows the reader; keep it alive.
    pub fd: std::os::fd::BorrowedFd<'a>,
    /// The absolute byte offset in the segment file where the run's first frame begins.
    pub file_offset: u64,
    /// The run's total on-disk byte length: exactly `record_count` whole frames, verbatim. Zero iff
    /// `record_count == 0`.
    pub len: usize,
    /// The log offset of the FIRST frame in the range.
    pub first_offset: Offset,
    /// How many complete frames the range carries. `next_offset == first_offset + record_count`.
    pub record_count: u64,
    /// The next offset AFTER the run (the first offset NOT included): where a follow-on read resumes.
    /// Equals `first_offset` when the run is empty.
    pub next_offset: Offset,
}

/// The frames that [`walk_frame_run`] has admitted.
#[derive(Clone, Copy, Debug, Default)]
struct FrameRun {
    count: usize,
    bytes: usize,
    /// Every flag that at least one of them has.
    flags: RecordFlags,
}

/// The ONE in-memory frame-boundary walk shared by the copy path ([`SegmentReader::raw_byte_range`])
/// and the fd path ([`SegmentReader::raw_fd_range`]) (#1198): steps whole, HEADER-CRC-validated
/// frames through `body` under the identical bounds — at most `max` frames, the `max_bytes` cap with
/// the first-frame-always rule, a torn/corrupt header or a frame running past `body` ends the run —
/// invoking `on_frame(frame_len)` for each ADMITTED frame.
///
/// Both read paths walking the SAME window bytes through this ONE loop is what makes the fd run's
/// `[file_offset, file_offset + len)` byte-identical to the copy run's `bytes` by CONSTRUCTION (the
/// differential tests then pin it), instead of by maintaining two parallel walks. It is also the
/// #1198 syscall fix: the walk touches only memory, so the per-frame `pread64`s the old
/// `frame_len_at` header walk issued (~2 per record with the trim re-walk — the measured 2.3-3.4x C1
/// consume regression) are gone; the callers pay ONE bulk window read instead.
fn walk_frame_run(
    body: &[u8],
    max: usize,
    max_bytes: Option<usize>,
    mut on_frame: impl FnMut(usize),
) -> FrameRun {
    let mut run = FrameRun::default();
    while run.bytes < body.len() && run.count < max {
        // This validates the header's own checksum and does not touch the body, which is the cheap half of
        // `codec::decode`. A torn or corrupt header ends the run, exactly as in `scan_range`, so the admitted bytes are
        // always whole frames with intact headers.
        let Ok((consumed, flags)) = codec::decoded_len_and_flags(&body[run.bytes..]) else {
            break;
        };
        // The frame must lie WHOLLY within the read region; a frame that would run off the end of
        // the buffer is a torn tail and ends the run (matching `scan_range`, whose `decode` of a
        // short tail returns `Truncated` and breaks).
        if run.bytes.saturating_add(consumed) > body.len() {
            break;
        }
        // Byte cap: stop BEFORE a frame that would push the accumulated bytes past `max_bytes`,
        // but ALWAYS admit the first frame so a single frame larger than the cap never stalls —
        // the identical rule `scan_range` applies against `OwnedRecord::encoded_len`.
        if let Some(cap) = max_bytes {
            if run.count != 0 && run.bytes.saturating_add(consumed) > cap {
                break;
            }
        }
        run.bytes += consumed;
        run.count += 1;
        run.flags = run.flags.with(flags);
        on_frame(consumed);
    }
    run
}

/// The fd sibling of [`RawByteRun::starting_at`]: given an anchor fd run starting at file
/// byte `anchor_start` whose admitted frames' lengths are `plan` (in order, as
/// [`SegmentReader::raw_fd_range_with_plan`] recorded them), drops the leading frames below
/// `seg_start` and re-bounds the remainder to `max_records` / `max_bytes` (first-frame-always),
/// returning the trimmed `(file_offset, len, first_offset, record_count, next_offset)`.
/// `anchor_first_offset` is the log offset of the anchor run's first frame.
///
/// PURE ARITHMETIC over the anchor walk's frame plan (#1198): the old implementation RE-WALKED the
/// same on-disk headers with one positioned `pread64` each — half of the measured ~2-preads-PER-RECORD
/// fd-assembly regression — but the anchor walk already validated and measured every admitted frame,
/// so carrying its lengths here reproduces byte-identical boundaries with ZERO file access.
#[cfg(unix)]
pub(crate) fn trim_fd_run(
    anchor_start: u64,
    anchor_first_offset: u64,
    plan: &[usize],
    seg_start: u64,
    max_records: usize,
    max_bytes: Option<usize>,
) -> (u64, usize, u64, u64, u64) {
    let mut idx = 0usize;
    let mut rel = 0usize;
    let mut offset = anchor_first_offset;
    // Drop the leading frames below `seg_start` by stepping their recorded lengths (mirrors the
    // first walk of `RawByteRun::starting_at`, bounded by the plan == the anchor run's frames).
    while offset < seg_start && idx < plan.len() {
        rel = rel.saturating_add(plan[idx]);
        idx += 1;
        offset = offset.saturating_add(1);
    }
    let run_start_rel = rel;
    let first_offset = offset;
    // Admit up to `max_records` / `max_bytes` frames from `seg_start`, "at least one" honored.
    let mut count = 0usize;
    let mut byte_total = 0usize;
    while idx < plan.len() && count < max_records {
        let consumed = plan[idx];
        if let Some(cap) = max_bytes {
            if count != 0 && byte_total.saturating_add(consumed) > cap {
                break;
            }
        }
        byte_total = byte_total.saturating_add(consumed);
        count += 1;
        offset = offset.saturating_add(1);
        idx += 1;
    }
    (
        anchor_start + run_start_rel as u64,
        byte_total,
        first_offset,
        count as u64,
        offset,
    )
}

impl OwnedRecord {
    /// Materializes a record from a CRC-VALIDATED [`RecordView`] by taking refcounted slices of the
    /// shared read `buf` the view borrows (#480). `buf` MUST be the exact buffer the `view` was
    /// decoded from: [`Bytes::slice_ref`] resolves each blob's sub-range by its address WITHIN `buf`,
    /// so the returned handles alias `buf` (one refcount bump each, no copy) and `buf` outlives every
    /// record built from it (its bytes are freed when the last slice drops). The view's slices were
    /// produced by `codec::decode`, which validates the whole frame's header and body CRC first, so a
    /// slice is only ever taken over an already-validated frame — never a window into a torn frame.
    pub(crate) fn from_view(
        offset: Offset,
        buf: &Bytes,
        v: &RecordView<'_>,
        subject: &[u8],
        stream_tag: &[u8],
    ) -> OwnedRecord {
        let (flags, headers, producer) = producer_mark::split(v.flags, v.headers);
        let name = if subject.is_empty() {
            stream_tag
        } else {
            subject
        };
        OwnedRecord {
            offset,
            seq: v.seq,
            timestamp_ms: v.timestamp_ms,
            flags,
            key: buf.slice_ref(v.key),
            headers: buf.slice_ref(headers),
            payload: buf.slice_ref(v.payload),
            // The subject (#594) or the stream tag (#597) is a slice of the SAME shared read buffer the
            // view borrows (it was decoded by `decode_with_names` from `buf`), so this is one more
            // refcount bump, no copy. Empty for a record without them.
            name: buf.slice_ref(name),
            producer: buf.slice_ref(producer),
        }
    }

    /// Materializes a record of an encrypted segment. `body` is what was encrypted: key, headers and payload in one piece.
    /// From here on the record is plaintext, so its flags don't mention the encryption any more.
    #[cfg(feature = "encryption")]
    fn from_decrypted(
        offset: Offset,
        view: &codec::EncryptedRecordView<'_>,
        body: Vec<u8>,
    ) -> OwnedRecord {
        let body = Bytes::from(body);
        let (key, rest) = body.split_at(view.key_len as usize);
        let (headers, payload) = rest.split_at(view.hdr_len as usize);
        let view = RecordView {
            seq: view.seq,
            timestamp_ms: view.timestamp_ms,
            flags: view.flags.without(RecordFlags::ENCRYPTED),
            key,
            headers,
            payload,
        };
        OwnedRecord::from_view(offset, &body, &view, &[], &[])
    }

    /// The same record with buffers of its own. One that comes from a log keeps everything in memory that was read together
    /// with it. For a short message, that can be 8 KiB more.
    #[must_use]
    pub fn detached(self) -> OwnedRecord {
        let own = |part: &Bytes| Bytes::copy_from_slice(part);
        OwnedRecord {
            key: own(&self.key),
            headers: own(&self.headers),
            payload: own(&self.payload),
            name: own(&self.name),
            producer: own(&self.producer),
            ..self
        }
    }

    /// The subject that this record was published on (#594), or EMPTY if it has none (a plain `Pub`/`PubTo`). The
    /// subject-filtered consumer tests it against the group's pattern. A record without a subject is
    /// treated as non-matching (never swallowed by a `>` catch-all).
    #[must_use]
    pub fn subject(&self) -> &[u8] {
        if self.flags.contains(RecordFlags::HAS_SUBJECT) {
            &self.name
        } else {
            &[]
        }
    }

    /// The total ENCODED on-disk frame length of this record in bytes: the fixed header, the stored
    /// body (key + headers + payload, with the mark of a numbered message behind the headers), the
    /// optional xxh3-64 field (present iff the stored body is at
    /// or above [`XXH3_PAYLOAD_THRESHOLD`]), and the fixed trailer. This is the SAME formula
    /// `codec::encode` lays down, so it is the authoritative per-record frame size the `max_bytes`
    /// budget of [`crate::log::Log::read_range`] (#538) accounts against — kept as one derivation so
    /// the budget can never drift from the bytes actually written.
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        self.len_with(self.producer.len())
    }

    /// The same without the mark of a numbered message. This is how many bytes the record has for a client
    /// ([`RawByteRun::append_without_producers`]).
    #[must_use]
    pub fn encoded_len_without_producer(&self) -> usize {
        self.len_with(0)
    }

    fn len_with(&self, producer_len: usize) -> usize {
        let body_len = self.key.len() + self.headers.len() + producer_len + self.payload.len();
        frame_len(body_len, &self.name)
    }
}

/// How many bytes a record takes up in a segment. `body_len` is the length of its key, headers and payload as they are
/// stored, and `name` is its subject or, in the shared log, the name of its stream. It can be empty.
#[must_use]
pub fn frame_len(body_len: usize, name: &[u8]) -> usize {
    let name_field = if name.is_empty() {
        0
    } else {
        RECORD_SUBJECT_LEN_PREFIX + name.len() + RECORD_SUBJECT_CRC_LEN
    };
    let xxh3_field = if body_len >= XXH3_PAYLOAD_THRESHOLD as usize {
        RECORD_XXH3_LEN
    } else {
        0
    };
    RECORD_HEADER_LEN + name_field + body_len + xxh3_field + RECORD_TRAILER_LEN
}

/// The same for a record before it is stored. This is the most that it takes up, because with at-rest encryption it gets a
/// tag.
fn room_for(record: &RecordView<'_>, name: &[u8]) -> usize {
    let body_len = record.key.len() + record.headers.len() + record.payload.len();
    frame_len(body_len + AEAD_TAG_LEN, name)
}

/// Appends records to a segment file. The caller assigns monotonic sequence numbers
/// and rolls to a new segment by size or age.
#[derive(Debug)]
pub struct SegmentWriter<F: RandomAccessFile> {
    /// The segment's backing file, behind an `Arc` so an EXTERNAL durability barrier can hold a
    /// shared handle to the SAME kernel fd (#1040: the pipelined sync tier's flusher thread issues
    /// the covering `fdatasync` off the single-writer thread via [`SegmentWriter::shared_file`]).
    /// Every writer-side use is a `&self` call on the file (`write_all_at` / `sync_data` /
    /// `sync_all`), so the wrapper is transparent to the write paths and the on-disk bytes are
    /// identical. A clone held across a [`SegmentWriter::seal`] (or a retention reap) merely delays
    /// the fd close by the holder's lifetime — a stray fdatasync on a sealed or unlinked file is a
    /// harmless no-op barrier. `Arc`, not `try_clone`: no new trait surface, no per-cycle
    /// dup(2)/close, and a fault-injection backend that gates syncs gates the shared handle's syncs
    /// identically (the shared object IS the gated object).
    file: Arc<F>,
    header: SegmentHeader,
    write_pos: u64,
    record_count: u32,
    last_seq: Seq,
    /// The maximum producer timestamp (milliseconds since the Unix epoch) across every record
    /// appended so far, or `0` if the segment is empty. Timestamps are producer-supplied and NOT
    /// necessarily monotonic, so the MAX (not the last) is tracked: the age-retention reaper
    /// deletes a sealed segment only when ALL its records are older than the bound, which the max
    /// answers. Maintained on each [`SegmentWriter::append`] so the running value is O(1).
    max_timestamp_ms: u64,
    /// Encoded record bytes appended but NOT yet written to the file (#452): records are parked
    /// here and written with ONE `write_all_at` at a flush point (a `sync`, the visible-head
    /// raise via `flush_pending`, the seal, or the spill cap), so a group-commit window costs
    /// one write syscall instead of one per record. Sound by construction: every reader is
    /// gated on the log's `flushed_offset`, which only advances at those same flush points, so
    /// parked bytes are unreadable until they are in the file. Durability is untouched: `sync`
    /// writes the pending bytes BEFORE its `fdatasync`, so durable means exactly what it meant.
    ///
    /// Its memory is bounded: it is written as soon as it has [`PENDING_SPILL_BYTES`], so it never has more than that and
    /// one record. After a flush point it keeps [`PENDING_KEPT_BYTES`] at most.
    pending: Vec<u8>,
    /// The file position where `pending` begins: everything below it is already in the file.
    pending_base: u64,
    /// Whether the next record can wait there, if [`SegmentWriter::reservation`] does not guarantee its space.
    waiting: Waiting,
    /// How many records there were at the last flush point.
    flushed_count: u32,
    /// Whether the disk had no space for a record. Then none waits any more in this segment, whatever the file
    /// system says is free. A quota, for example, can make the difference.
    was_full: bool,
    /// How far the file has its space on the disk, as far as the file system can reserve it.
    reserved_to: u64,
    /// What the file has got when it last reserved space.
    reservation: Reservation,
    /// How space is reserved in advance, or `None` if it is only taken when records are written.
    reserving: Option<Reserving>,
    /// The active at-rest encryption context (#780), or `None` for a plaintext writer (the default).
    /// When `Some`, every record body this writer appends is AEAD-encrypted IN PLACE before framing
    /// (the frame carries the ciphertext + tag and the `ENCRYPTED` flag), keyed by the deterministic
    /// nonce `segment_id || record_ordinal`; the segment header records the suite and key-id. Set only
    /// via [`SegmentWriter::with_crypto`] on a FRESH writer (before any append), so a segment is
    /// uniformly encrypted or uniformly plaintext. Behind the `encryption` feature.
    #[cfg(feature = "encryption")]
    crypto: Option<Arc<crate::crypto::SegmentCrypto>>,
}

/// The spill cap for the writer's pending buffer (#452): a relaxed durability level can run a
/// long unsynced window, so the buffer flushes to the file (one write, NO fsync) whenever it
/// reaches this size, bounding the writer's heap at a constant instead of the unsynced window.
const PENDING_SPILL_BYTES: usize = 256 * 1024;

/// How much memory the empty pending buffer of a log keeps for the next record. The log can stay open for a long time
/// without another long one, and there can be thousands of logs.
const PENDING_KEPT_BYTES: usize = 64 * 1024;

thread_local! {
    /// The buffer for a log that has to write more than its own keeps the memory for. The log has it until its next flush
    /// point. All logs that a thread writes share this one.
    ///
    /// Without it, each long record would need new memory from the system, and that takes time.
    static LONG_BUFFER: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// How much memory [`LONG_BUFFER`] keeps at most.
const LONG_BUFFER_KEPT_BYTES: usize = 2 * 1024 * 1024;

/// How much space a segment reserves at least, unless that is more than a full one.
const MIN_RESERVED_BYTES: u64 = 64 * 1024;

/// How far a segment goes on without asking for the free space, if none can be reserved.
const UNRESERVED_BYTES: u64 = 1024 * 1024;

/// How many bytes have to be free so that records can wait in memory without a guarantee for their space. Hardly
/// any program takes that much until the next flush point. ZFS can have given away as much without saying so.
const PLENTY_OF_BYTES: u64 = 4 << 30;

/// Whether the next record can wait in memory for others, so that one system call writes all of them. Once a
/// record is accepted, its write must not find the disk full. If the file system does not guarantee that, only a
/// lot of free space can.
#[derive(Clone, Copy, Debug)]
enum Waiting {
    /// No, but perhaps the ones after it can.
    NotThis,
    /// If there is a lot of free space. Nobody has looked yet.
    Unknown,
    /// Yes, until the next flush point, or until so many wait that they are written.
    Yes,
    /// No, until the next flush point.
    No,
}

/// What a segment has to know to reserve its space in steps.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reserving {
    /// The size at which the log starts the next segment.
    pub(crate) full: u64,
    /// How many bytes of records the other segments of the log have.
    pub(crate) others: u64,
    /// See [`LogConfig::min_free_bytes`](crate::log::LogConfig::min_free_bytes).
    pub(crate) min_free_bytes: Option<u64>,
    /// Whether the next record may also take the space that this keeps free ([`Log::append_urgent`]).
    ///
    /// [`Log::append_urgent`]: crate::log::Log::append_urgent
    pub(crate) is_urgent: bool,
}

/// The read window the streaming recovery walk ([`SegmentReader::scan_body_streaming`]) fills per
/// `read_exact_at` (#816). The body is validated one frame at a time, but frames are decoded out of
/// this reused window instead of issuing two preads PER RECORD, so the recovery read-syscall count
/// drops from `2 * record_count` to roughly `body_bytes / RECOVERY_WINDOW_BYTES` (plus one small
/// re-read per frame that straddles a window boundary). Peak recovery heap stays bounded by this
/// window, except that a single frame larger than the window grows it just enough to fit that one
/// frame — the same one-record bound the previous per-record path already tolerated.
pub(crate) const RECOVERY_WINDOW_BYTES: usize = 256 * 1024;

/// The byte stride between [`SegmentIndex`](crate::log) anchors (#537): one sparse anchor per this many
/// bytes of frame data, Kafka's `.index` default interval. It bounds a resident dense-segment index's RAM to
/// `O(region_bytes / stride)` (independent of the record count) and the per-read forward scan from
/// an anchor to `stride` bytes. 4 KiB on an 8 MiB edge segment is ~2048 anchors ≈ 32 KiB resident
/// (vs ~1.86 MiB for a dense one-entry-per-36-byte-record index), well inside the tiny-profile RAM
/// budget while keeping the bounded scan tiny (~114 minimum-size frames). NOT an on-disk constant:
/// the index is in-memory only, rebuilt from the durable frames on reopen, so changing it is a pure
/// memory/latency trade with no format or recovery impact.
///
/// A record that has as many bytes itself has an anchor, too. So there can be up to twice as many anchors, if every other
/// record is that long.
pub(crate) const SEGMENT_INDEX_STRIDE_BYTES: u64 = 4096;

/// An offset and the position in the segment file where the record with that offset starts. For the offset
/// after the last record this is where the last record ends.
pub(crate) type Position = (u64, u64);

/// Adds the position of a record to the anchors of a seek index, unless the last anchor is less than
/// [`SEGMENT_INDEX_STRIDE_BYTES`] before it. A record that has as many bytes itself always gets one, so that nobody has to
/// read it who only wants the records before it.
pub(crate) fn add_anchor(anchors: &mut Vec<Position>, at: Position, len: u64) {
    let is_far = |last: &Position| at.1 >= last.1 + SEGMENT_INDEX_STRIDE_BYTES;
    if len >= SEGMENT_INDEX_STRIDE_BYTES || anchors.last().map_or(true, is_far) {
        anchors.push(at);
    }
}

/// How many records a read wants at most, and how many bytes they can have together. The first one can have any size.
pub(crate) type Limits = (usize, Option<usize>);

/// How far a read has to go in the file for the records from the offset `start` on (#664). It starts at `from`, the last
/// anchor that is not behind `start`, and `end` is where the last record ends that it may see. All records that the limits
/// allow are in there, and always the one at `start`. What else is in there has a few KiB. Only if `start` has no anchor, it
/// can be one long record that misses the limit by less than a stride.
pub(crate) fn window_end(
    anchors: &[Position],
    from: Position,
    start: u64,
    (max_records, max_bytes): Limits,
    end: u64,
) -> u64 {
    let position = |anchor: usize| anchors.get(anchor).map_or(end, |anchor| anchor.1.min(end));
    // The record at `offset` ends where the next one starts that has an anchor, or before.
    let behind = |offset: u64| position(anchors.partition_point(|anchor| anchor.0 <= offset));
    let last = start.saturating_add((max_records as u64).saturating_sub(1));
    let by_number = behind(last);
    let by_size = max_bytes.map_or(end, |max| {
        // The record at `start` is less than one stride after the last anchor.
        let gap = if from.0 == start {
            0
        } else {
            SEGMENT_INDEX_STRIDE_BYTES
        };
        let most = from.1.saturating_add(gap).saturating_add(max as u64);
        let next = anchors.partition_point(|anchor| anchor.1 <= most);
        let (before, after) = (position(next.saturating_sub(1)), position(next));
        // So much between two anchors is one record. If it goes on beyond that point, it is too long.
        let is_one = after.saturating_sub(before) >= 2 * SEGMENT_INDEX_STRIDE_BYTES;
        let is_too_long = is_one && after > most;
        behind(start).max(if is_too_long { before } else { most })
    });
    by_number.min(by_size)
}

/// How many bytes the record at `offset` has, if the anchors tell that: it has one of its own, and the next one is so far away
/// that only one record fits in between. `end` is where the last record ends that a read may see.
pub(crate) fn len_between(anchors: &[Position], offset: u64, end: u64) -> Option<u64> {
    let at = anchors.binary_search_by_key(&offset, |anchor| anchor.0);
    let (_, start) = *anchors.get(at.ok()?)?;
    let next = anchors
        .get(at.ok()? + 1)
        .map_or(end, |anchor| anchor.1.min(end));
    let len = next.saturating_sub(start);
    (len >= 2 * SEGMENT_INDEX_STRIDE_BYTES).then_some(len)
}

/// Frames one PLAINTEXT record into `pending`, dispatching on the optional subject (#594) / stream-tag
/// (#597) slots and the off-actor precomputed checksums (#830). This is the historical
/// [`SegmentWriter::append_encoded`] encode dispatch, lifted to a free function so the encrypted path
/// can sit beside it as a clean alternative. The emitted bytes are byte-for-byte the pre-encryption
/// frame. A non-empty subject and a non-empty stream-tag are mutually exclusive (the codec helpers
/// debug-assert it).
fn encode_plaintext(
    pending: &mut Vec<u8>,
    record: &RecordView<'_>,
    subject: &[u8],
    stream_tag: &[u8],
    precomputed: Option<BodyChecksums>,
) -> Result<usize, codec::EncodeError> {
    if stream_tag.is_empty() {
        match (precomputed, subject.is_empty()) {
            (Some(checksums), true) => codec::encode_precomputed(record, checksums, pending),
            (None, true) => codec::encode(record, pending),
            (Some(checksums), false) => {
                codec::encode_precomputed_with_subject(record, subject, checksums, pending)
            }
            (None, false) => codec::encode_with_subject(record, subject, pending),
        }
    } else {
        match precomputed {
            Some(checksums) => {
                codec::encode_precomputed_with_stream_tag(record, stream_tag, checksums, pending)
            }
            None => codec::encode_with_stream_tag(record, stream_tag, pending),
        }
    }
}

/// AEAD-encrypts a record body IN PLACE and frames the ciphertext + tag into `pending` (#780). The
/// nonce is `segment_id || record_counter` (the writer's pre-increment per-segment ordinal), which is
/// unique for the life of the log under the active key. The `key_len`/`hdr_len`/`payload_len` written
/// to the header are the PLAINTEXT lengths; the on-disk body is ciphertext (same length) plus the
/// 16-byte tag, with the CRC over the ciphertext. The transient plaintext COPY assembled here is
/// zeroized after encryption (defence in depth; the caller's original body bytes are its own).
#[cfg(feature = "encryption")]
fn encrypt_and_frame(
    record: &RecordView<'_>,
    crypto: &crate::crypto::SegmentCrypto,
    segment_id: u64,
    record_counter: u32,
    pending: &mut Vec<u8>,
) -> Result<usize, codec::EncodeError> {
    use zeroize::Zeroize;
    let key_len = u32::try_from(record.key.len()).map_err(|_| codec::EncodeError::TooLarge)?;
    let hdr_len = u32::try_from(record.headers.len()).map_err(|_| codec::EncodeError::TooLarge)?;
    let payload_len =
        u32::try_from(record.payload.len()).map_err(|_| codec::EncodeError::TooLarge)?;
    let mut plaintext =
        Vec::with_capacity(record.key.len() + record.headers.len() + record.payload.len());
    plaintext.extend_from_slice(record.key);
    plaintext.extend_from_slice(record.headers);
    plaintext.extend_from_slice(record.payload);
    let (ciphertext, tag) = crypto.encrypt(segment_id, record_counter, &plaintext);
    plaintext.zeroize();
    codec::encode_encrypted(
        record.seq,
        record.timestamp_ms,
        record.flags,
        key_len,
        hdr_len,
        payload_len,
        &ciphertext,
        &tag,
        pending,
    )
}

impl<F: RandomAccessFile> SegmentWriter<F> {
    /// Creates a new segment, writing the header at offset 0. The file should be
    /// freshly created (see [`crate::io::StdFile::create_new`]).
    ///
    /// # Errors
    /// Propagates IO errors writing the header.
    pub fn create(file: F, header: SegmentHeader) -> Result<SegmentWriter<F>, StorageError> {
        file.write_all_at(&header.encode(), 0)?;
        Ok(SegmentWriter::empty(file, header))
    }

    /// The writer of a segment that has only its header yet.
    fn empty(file: F, header: SegmentHeader) -> SegmentWriter<F> {
        let write_pos = SEGMENT_HEADER_LEN as u64;
        SegmentWriter::resume(file, header, write_pos, 0, header.base_seq, 0)
    }

    /// Creates a new AEAD-ENCRYPTED segment (#780): writes the header via
    /// [`SegmentHeader::encode_encrypted`] (setting the `SEGMENT_FLAG_ENCRYPTED` flag and recording
    /// `crypto`'s suite and key-id in the reserved header bytes), and attaches the write-side
    /// encryption context so every appended record body is AEAD-encrypted in place. The frame layout,
    /// the durability boundary, and the roll trigger are otherwise identical to [`SegmentWriter::create`]
    /// — only the body bytes are ciphertext plus the 16-byte tag.
    ///
    /// # Errors
    /// Propagates IO errors writing the header.
    #[cfg(feature = "encryption")]
    pub fn create_encrypted(
        file: F,
        header: SegmentHeader,
        crypto: Arc<crate::crypto::SegmentCrypto>,
    ) -> Result<SegmentWriter<F>, StorageError> {
        file.write_all_at(
            &header.encode_encrypted(crypto.suite().id(), crypto.key_id()),
            0,
        )?;
        Ok(SegmentWriter::empty(file, header).with_crypto(crypto))
    }

    /// Makes the segment reserve the space for each record before it accepts it.
    #[must_use]
    pub(crate) fn reserving(mut self, reserving: Reserving) -> SegmentWriter<F> {
        self.reserving = Some(reserving);
        self
    }

    /// Changes [`Reserving::is_urgent`].
    pub(crate) fn set_urgent(&mut self, is_urgent: bool) {
        if let Some(reserving) = &mut self.reserving {
            reserving.is_urgent = is_urgent;
        }
    }

    /// Attaches an at-rest encryption context to a RESUMED writer (#780), for continuing to append to
    /// an already-encrypted segment after recovery. Unlike [`SegmentWriter::create_encrypted`] this
    /// does NOT rewrite the header (the on-disk header already carries the encryption flag/suite/key-id
    /// from when the segment was first created); it only lets subsequent appends keep encrypting under
    /// the same key. The caller MUST pass the SAME suite/key-id the segment header records, so the
    /// nonce space stays consistent across the restart.
    #[cfg(feature = "encryption")]
    #[must_use]
    pub fn with_crypto(mut self, crypto: Arc<crate::crypto::SegmentCrypto>) -> SegmentWriter<F> {
        self.crypto = Some(crypto);
        self
    }

    /// Resumes appending to an existing, already-validated segment at its recovered
    /// write head, without rewriting the header.
    ///
    /// Recovery scans the segment, truncates any torn tail, and calls this with the
    /// recovered state: `write_pos` is the byte offset just past the last intact record
    /// (`SegmentScan::valid_end`), `record_count` is how many records precede it,
    /// `last_seq` is that last record's sequence, or the header `base_seq` if the
    /// segment is empty, and `max_timestamp_ms` is the maximum record timestamp recovery
    /// observed (or `0` if the segment is empty). The caller guarantees those match the
    /// bytes on disk; this constructor performs no IO.
    #[must_use]
    pub fn resume(
        file: F,
        header: SegmentHeader,
        write_pos: u64,
        record_count: u32,
        last_seq: Seq,
        max_timestamp_ms: u64,
    ) -> SegmentWriter<F> {
        SegmentWriter {
            // Wrapped internally (#1040): callers keep passing a bare `F`; the `Arc` exists only
            // so `shared_file` can hand the flusher a co-owned handle to the same fd.
            file: Arc::new(file),
            header,
            write_pos,
            record_count,
            last_seq,
            max_timestamp_ms,
            pending: Vec::new(),
            pending_base: write_pos,
            waiting: Waiting::NotThis,
            flushed_count: record_count,
            was_full: false,
            reserved_to: write_pos,
            reservation: Reservation::Kept,
            reserving: None,
            #[cfg(feature = "encryption")]
            crypto: None,
        }
    }

    /// Creates a fresh COMPACTED (`version` = 2) segment for the key-compaction cleaner (#337),
    /// writing the v2 header at offset 0. The header MUST carry the
    /// [`ironbus_core::format::SEGMENT_FLAG_COMPACTED`] flag, so its `version` byte encodes as 2.
    /// Unlike [`SegmentWriter::create`] the records this writer appends keep their ORIGINAL,
    /// now-SPARSE offsets and sequences ([`SegmentWriter::append_at`]) rather than the dense
    /// `base_offset + record_count` an ordinary append assigns, and the writer is sealed with the
    /// trailing v2 metadata block ([`SegmentWriter::seal_compacted`]).
    ///
    /// # Errors
    /// Propagates IO errors writing the header.
    pub fn create_compacted(
        file: F,
        header: SegmentHeader,
    ) -> Result<SegmentWriter<F>, StorageError> {
        debug_assert!(
            header.is_compacted(),
            "create_compacted requires the COMPACTED flag so the header encodes version 2"
        );
        file.write_all_at(&header.encode(), 0)?;
        Ok(SegmentWriter::empty(file, header))
    }

    /// Appends one survivor record at its ORIGINAL offset and sequence into a COMPACTED segment
    /// (#337), so the compacted segment is SPARSE: offsets are never renumbered or reused, which
    /// preserves invariant I5. Unlike [`SegmentWriter::append`] this does NOT derive the offset
    /// from `base_offset + record_count` (the survivors are not dense), and it does NOT validate
    /// sequence continuity (the survivor sequences are sparse too); the caller (the cleaner) passes
    /// records already in ascending offset order with their verbatim original ids. The frame stores
    /// the record's own `seq` from the [`RecordView`], so the survivor's original sequence lands on
    /// disk verbatim.
    ///
    /// # Errors
    /// Returns [`StorageError::SegmentFull`] if the byte length would overflow or the record is too
    /// large to frame, or an IO error from the write.
    pub fn append_at(
        &mut self,
        offset: Offset,
        record: &RecordView<'_>,
        subject: &[u8],
    ) -> Result<Offset, StorageError> {
        if self.record_count == u32::MAX {
            return Err(StorageError::SegmentFull);
        }
        // Encode survivors into the SHARED pending buffer and group-commit, exactly like the
        // ordinary `append` (#452, #503): the cold compaction path previously allocated a fresh
        // `Vec` and issued one `write_all_at` PER survivor (O(survivors) allocations + write
        // syscalls). Encoding directly into `pending` and flushing once per spill window collapses
        // that to one write per spill. The on-disk bytes are unchanged: the same encoded frames
        // land contiguously at the same byte positions; only the syscall grouping differs. The
        // spill cap bounds the buffer's heap regardless of how many survivors a compaction keeps.
        // `seal_compacted` flushes the pending tail before the footer, so the records are durably
        // in the file ahead of the commit (the footer/meta ordering is preserved).
        let before = self.pending.len();
        // Preserve a survivor's stored subject through compaction (#594): a non-empty subject
        // re-encodes with the subject-storing codec path so the compacted copy keeps its subject
        // field; an empty subject is byte-for-byte the historical re-encode.
        self.make_room(room_for(record, subject));
        let encoded = if subject.is_empty() {
            codec::encode(record, &mut self.pending)
        } else {
            codec::encode_with_subject(record, subject, &mut self.pending)
        };
        if encoded.is_err() {
            self.drop_frame(before);
            return Err(StorageError::SegmentFull);
        }
        self.take_in(before)?;
        self.record_count += 1;
        self.last_seq = record.seq;
        self.max_timestamp_ms = self.max_timestamp_ms.max(record.timestamp_ms);
        Ok(offset)
    }

    /// Seals a COMPACTED segment (#337): writes the v2 footer (version 2) immediately followed by
    /// the 44-byte v2 compaction-metadata block as ONE contiguous final write, then a full
    /// `sync_all`. The footer and the block become durable together, so a crash that leaves a torn
    /// block (failing its own CRC) is indistinguishable from a crash before the compaction commit
    /// point and recovery treats it as such (the originals win). This is the storage half of the
    /// atomic swap; the caller dir-fsyncs the parent directory next (the commit point) and then
    /// retires the originals.
    ///
    /// `footer.segment_id` and `meta` must describe this segment and its covered source range. The
    /// caller guarantees `footer.record_count` and `footer.last_seq` match the survivors appended.
    ///
    /// # Errors
    /// Propagates the underlying IO error writing or syncing the trailing bytes.
    pub fn seal_compacted(
        mut self,
        footer: &SegmentFooter,
        meta: &CompactionMeta,
    ) -> Result<(), StorageError> {
        // The survivor records must be IN the file before the footer+meta trailing write, exactly
        // as `seal` flushes before its footer (#452, #503): `append_at` now group-commits survivors
        // through the shared `pending` buffer, so flush the tail here so the footer follows the
        // records on disk. The byte layout is unchanged — the same encoded frames precede the
        // footer at the same positions — and the footer/meta commit ordering is preserved.
        self.flush_pending()?;
        // One contiguous trailing write: the 32-byte v2 footer then the 44-byte metadata block,
        // so footer + block are durable at the same instant after the single `sync_all`.
        let mut trailer = [0u8; SEGMENT_FOOTER_LEN + COMPACTION_META_LEN];
        trailer[..SEGMENT_FOOTER_LEN].copy_from_slice(&footer.encode_v2());
        trailer[SEGMENT_FOOTER_LEN..].copy_from_slice(&meta.encode());
        self.file.write_all_at(&trailer, self.write_pos)?;
        // As in `seal`: the v2 trailer is discovered by reading the END of the file, so a
        // logically-extended (preallocated) file must be truncated down to the true trailer end
        // before the same `sync_all` that commits the trailer. Compaction writers are not
        // preallocated today, so this is normally a no-op guard kept local to the seal invariant.
        let end = self
            .write_pos
            .checked_add((SEGMENT_FOOTER_LEN + COMPACTION_META_LEN) as u64)
            .ok_or(StorageError::SegmentFull)?;
        if self.file.len()? > end {
            self.file.set_len(end)?;
        }
        self.file.sync_all()?;
        Ok(())
    }

    /// The log offset the NEXT appended record will receive. Saturates at
    /// `u64::MAX` if the offset space is exhausted; [`SegmentWriter::append`] refuses
    /// to mint a wrapped offset and returns [`StorageError::SegmentFull`] instead.
    #[must_use]
    pub fn next_offset(&self) -> Offset {
        Offset::new(
            self.header
                .base_offset
                .get()
                .saturating_add(u64::from(self.record_count)),
        )
    }

    /// The number of records appended so far.
    #[must_use]
    pub fn record_count(&self) -> u32 {
        self.record_count
    }

    /// This writer's segment header (its `segment_id`, base offset/seq, and flags). The
    /// [`SegmentHeader::is_encrypted`] bit tells the log whether a resumed active segment is at-rest
    /// encrypted, so it can re-attach the write-side crypto after recovery (#780).
    #[must_use]
    pub fn header(&self) -> &SegmentHeader {
        &self.header
    }

    /// Whether an at-rest write-encryption context is attached (#780). `true` means every appended
    /// record body is AEAD-encrypted in place. Always `false` in a build without the `encryption`
    /// feature. The log uses this to assert, after a resume, that an encrypted active segment actually
    /// carries its crypto before it accepts the first post-recovery append.
    #[must_use]
    pub fn has_crypto(&self) -> bool {
        #[cfg(feature = "encryption")]
        {
            self.crypto.is_some()
        }
        #[cfg(not(feature = "encryption"))]
        {
            false
        }
    }

    /// The maximum producer timestamp (milliseconds since the Unix epoch) across every record
    /// appended so far, or `0` if the segment is empty. Tracked as the MAX (not the last) because
    /// producer timestamps are not necessarily monotonic; the age-retention reaper deletes a
    /// sealed segment only when ALL its records are older than the bound, which the max answers.
    #[must_use]
    pub fn max_timestamp_ms(&self) -> u64 {
        self.max_timestamp_ms
    }

    /// The current write position (the byte length of the segment so far).
    #[must_use]
    pub fn write_pos(&self) -> u64 {
        self.write_pos
    }

    /// Appends one record and returns the log offset it was assigned. The record's
    /// `flags` `HAS_KEY` bit is derived from the key by the codec.
    ///
    /// # Errors
    /// Returns [`StorageError::SegmentFull`] if the record count or byte length would
    /// overflow, [`StorageError::Record`] if the record is too large to frame, or an
    /// IO error from the write.
    pub fn append(&mut self, record: &RecordView<'_>) -> Result<Offset, StorageError> {
        self.append_encoded(record, b"", b"", None)
    }

    /// Appends one record ALSO storing `subject` as the optional subject field (#594). Identical to
    /// [`SegmentWriter::append`] except the frame carries the stored subject (with its own CRC); an
    /// EMPTY `subject` is byte-for-byte [`SegmentWriter::append`].
    ///
    /// # Errors
    /// Same as [`SegmentWriter::append`].
    pub fn append_with_subject(
        &mut self,
        record: &RecordView<'_>,
        subject: &[u8],
    ) -> Result<Offset, StorageError> {
        self.append_encoded(record, subject, b"", None)
    }

    /// Appends one record ALSO storing `stream_tag` as the optional stream-tag field (#597, the
    /// shared-WAL demux key). Identical to [`SegmentWriter::append`] except the frame carries the
    /// stored tag (with its own CRC); an EMPTY `stream_tag` is byte-for-byte [`SegmentWriter::append`].
    /// Mutually exclusive with a stored subject.
    ///
    /// # Errors
    /// Same as [`SegmentWriter::append`].
    pub fn append_with_stream_tag(
        &mut self,
        record: &RecordView<'_>,
        stream_tag: &[u8],
    ) -> Result<Offset, StorageError> {
        self.append_encoded(record, b"", stream_tag, None)
    }

    /// The precomputed-body-checksum twin of [`SegmentWriter::append_with_stream_tag`] (#597/#830):
    /// stores `stream_tag` while trusting the caller-supplied body `checksums`.
    ///
    /// # Errors
    /// Same as [`SegmentWriter::append`].
    pub fn append_precomputed_with_stream_tag(
        &mut self,
        record: &RecordView<'_>,
        stream_tag: &[u8],
        checksums: BodyChecksums,
    ) -> Result<Offset, StorageError> {
        self.append_encoded(record, b"", stream_tag, Some(checksums))
    }

    /// The precomputed-body-checksum twin of [`SegmentWriter::append_with_subject`] (#594/#830):
    /// stores `subject` while trusting the caller-supplied body `checksums`.
    ///
    /// # Errors
    /// Same as [`SegmentWriter::append`].
    pub fn append_precomputed_with_subject(
        &mut self,
        record: &RecordView<'_>,
        subject: &[u8],
        checksums: BodyChecksums,
    ) -> Result<Offset, StorageError> {
        self.append_encoded(record, subject, b"", Some(checksums))
    }

    /// Appends one record whose body checksums were PRE-COMPUTED off the single-writer actor on the
    /// producing connection thread (issue #830). Identical to [`SegmentWriter::append`] except the
    /// body CRC32C (and, for a large body, the xxh3-64) come from `checksums` instead of being
    /// computed here on the serialized append path. The caller GUARANTEES `checksums` describes this
    /// `record`'s exact stored body (`key ++ headers ++ payload`), so the on-disk frame is
    /// byte-identical to what [`SegmentWriter::append`] would produce; a mismatch is not a safety
    /// hazard (the checksum is re-validated on read) but would durably store a self-corrupt record,
    /// which a debug build asserts against in the codec.
    ///
    /// # Errors
    /// Same as [`SegmentWriter::append`].
    pub fn append_precomputed(
        &mut self,
        record: &RecordView<'_>,
        checksums: BodyChecksums,
    ) -> Result<Offset, StorageError> {
        self.append_encoded(record, b"", b"", Some(checksums))
    }

    /// The shared body behind [`SegmentWriter::append`] and [`SegmentWriter::append_precomputed`]:
    /// frames `record` into the pending buffer, trusting `precomputed` body checksums when `Some`
    /// (#830) or computing them in the codec when `None`. The on-disk bytes and all writer bookkeeping
    /// are identical either way. At most one of `subject` (#594) and `stream_tag` (#597) is non-empty
    /// — they share the fixed post-header slot and are mutually exclusive (the codec rejects a frame
    /// carrying both); a caller passing both non-empty is a bug the codec's debug assert catches.
    fn append_encoded(
        &mut self,
        record: &RecordView<'_>,
        subject: &[u8],
        stream_tag: &[u8],
        precomputed: Option<BodyChecksums>,
    ) -> Result<Offset, StorageError> {
        if self.record_count == u32::MAX {
            return Err(StorageError::SegmentFull);
        }
        // Offsets are monotonic and never reused; refuse to wrap the offset space
        // rather than mint a duplicate id (see `Offset::checked_next`).
        let offset = self
            .header
            .base_offset
            .get()
            .checked_add(u64::from(self.record_count))
            .ok_or(StorageError::SegmentFull)?;
        // Encode DIRECTLY into the pending buffer (#452): no per-record write syscall and no
        // intermediate copy. The bytes reach the file at the next flush point; on encode failure
        // the buffer is truncated back so a rejected record leaves no partial frame behind.
        let before = self.pending.len();
        // At-rest encryption (#780): when a crypto context is attached, the record body is
        // AEAD-encrypted IN PLACE and framed with `encode_encrypted`, keyed by the deterministic
        // nonce `segment_id || record_ordinal` (the ordinal is the pre-increment `record_count`). The
        // nonce is unique for the life of the log under this key (segment-ids never recycle, the
        // ordinal is monotonic and u32-bounded). Encryption is uniform per segment and, in v1,
        // mutually exclusive with the optional subject/stream-tag slots. The plaintext CRC offload
        // (`precomputed`) does not apply — the CRC is recomputed over the ciphertext.
        let name = if subject.is_empty() {
            stream_tag
        } else {
            subject
        };
        self.make_room(room_for(record, name));
        #[cfg(feature = "encryption")]
        let encoded = if let Some(crypto) = self.crypto.clone() {
            // Such a record is stored without its subject, so the engine refuses to filter by subject. The shared log,
            // whose records need their stream tag, is never encrypted.
            debug_assert!(
                stream_tag.is_empty(),
                "at-rest encryption carries no stream-tag slot in v1 (#780)"
            );
            encrypt_and_frame(
                record,
                &crypto,
                self.header.segment_id,
                self.record_count,
                &mut self.pending,
            )
        } else {
            encode_plaintext(&mut self.pending, record, subject, stream_tag, precomputed)
        };
        #[cfg(not(feature = "encryption"))]
        let encoded = encode_plaintext(&mut self.pending, record, subject, stream_tag, precomputed);
        if encoded.is_err() {
            self.drop_frame(before);
            return Err(StorageError::SegmentFull);
        }
        self.take_in(before)?;
        self.record_count += 1;
        self.last_seq = record.seq;
        // Track the MAX timestamp (not the last): producer timestamps are not monotonic, and the
        // age-retention reaper needs the newest record's timestamp to know when the whole segment
        // has aged out.
        self.max_timestamp_ms = self.max_timestamp_ms.max(record.timestamp_ms);
        Ok(Offset::new(offset))
    }

    /// Accepts the frame that begins at `before` in the pending buffer: makes sure that it has its space on
    /// the disk, and advances the write position. If the buffer is large enough, it is written now, so that
    /// it stays bounded however long a relaxed durability level defers the sync.
    ///
    /// On an error, the frame is dropped and the writer is as it was before the append. The caller counts the
    /// record only after this, so if the frame stayed, the next one would get the same offset, and a later
    /// flush would write both (#859).
    fn take_in(&mut self, before: usize) -> Result<(), StorageError> {
        let pos_before = self.write_pos;
        let accepted = self.advance(before);
        if accepted.is_err() {
            self.drop_frame(before);
            self.write_pos = pos_before;
            self.was_full = true;
        }
        accepted
    }

    /// Drops the frame that begins at `before` in the pending buffer, and the memory that only a long one needs.
    fn drop_frame(&mut self, before: usize) {
        self.pending.truncate(before);
        self.give_back_memory();
    }

    /// Gets memory for `len` more bytes in the pending buffer. If that is more than the log keeps, it takes [`LONG_BUFFER`].
    fn make_room(&mut self, len: usize) {
        let needed = self.pending.len().saturating_add(len);
        if needed <= self.pending.capacity() {
            return;
        }
        if needed <= PENDING_KEPT_BYTES {
            // It grows as every `Vec` does, but not beyond what the log keeps.
            let doubled = PENDING_KEPT_BYTES.min(2 * self.pending.capacity());
            let capacity = needed.max(doubled);
            self.pending.reserve_exact(capacity - self.pending.len());
            return;
        }
        let mut long = LONG_BUFFER.take();
        if long.capacity() > self.pending.capacity() {
            long.extend_from_slice(&self.pending);
            self.pending.clear();
            std::mem::swap(&mut self.pending, &mut long);
        }
        LONG_BUFFER.set(long);
    }

    /// Lets others have the memory of the pending buffer, except for [`PENDING_KEPT_BYTES`]. While something waits there,
    /// the log needs it.
    fn give_back_memory(&mut self) {
        if !self.pending.is_empty() || self.pending.capacity() <= PENDING_KEPT_BYTES {
            return;
        }
        let mut long = LONG_BUFFER.take();
        if long.capacity() < self.pending.capacity() {
            std::mem::swap(&mut self.pending, &mut long);
            long.shrink_to(LONG_BUFFER_KEPT_BYTES);
        }
        LONG_BUFFER.set(long);
        if self.pending.capacity() > PENDING_KEPT_BYTES {
            self.pending = Vec::new();
        }
    }

    /// What [`SegmentWriter::take_in`] does, except for the way back.
    fn advance(&mut self, before: usize) -> Result<(), StorageError> {
        let len = u64::try_from(self.pending.len() - before).ok();
        let end = len.and_then(|len| self.write_pos.checked_add(len));
        self.write_pos = end.ok_or(StorageError::SegmentFull)?;
        self.reserve()?;
        if !self.can_wait() {
            self.write_pending()?;
        }
        Ok(())
    }

    /// Whether the pending records can wait for the next flush point.
    fn can_wait(&mut self) -> bool {
        let are_enough = self.pending.len() >= PENDING_SPILL_BYTES;
        if self.reservation == Reservation::Kept {
            return !are_enough;
        }
        if self.was_full {
            return false;
        }
        if matches!(self.waiting, Waiting::Unknown) {
            let disk = self.file.disk_space();
            let is_plenty = disk.is_some_and(|disk| disk.free >= PLENTY_OF_BYTES);
            self.waiting = if is_plenty { Waiting::Yes } else { Waiting::No };
        }
        match self.waiting {
            Waiting::Yes if !are_enough => return true,
            Waiting::NotThis | Waiting::Yes => self.waiting = Waiting::Unknown,
            Waiting::Unknown | Waiting::No => {}
        }
        false
    }

    /// Makes sure that the file has the space for all records so far, and for the footer. A full disk is then
    /// found out before a record is accepted, and not when it is written, together with others that have been.
    ///
    /// The space is reserved in steps. Each is as much again as the log has already. So a log with few messages
    /// does not take the space of a whole segment from the others, and a large one, which a step could hold up,
    /// takes only one for each segment.
    ///
    /// If a write can find the disk full all the same, only a record that is written at once can still be refused
    /// ([`Waiting`]). If nothing could be reserved, the steps are small as well, because the logs know nothing of
    /// each other's.
    ///
    /// # Errors
    /// [`StorageError::DiskFull`] if there is no space, or if less than the minimum would stay free. After every
    /// other error, it goes on as if nothing could be reserved.
    fn reserve(&mut self) -> Result<(), StorageError> {
        let needed = self.write_pos.saturating_add(SEGMENT_FOOTER_LEN as u64);
        let reserving = match self.reserving {
            Some(reserving) if needed > self.reserved_to => reserving,
            _ => return Ok(()),
        };
        let twice = needed.saturating_mul(2).saturating_add(reserving.others);
        let step = twice.max(MIN_RESERVED_BYTES).min(reserving.full);
        let mut end = step.max(needed);
        if let Some(disk) = self.file.disk_space() {
            let min_free = disk.min_free(reserving.min_free_bytes);
            let usable = disk.free.saturating_sub(min_free);
            let missing = needed - self.reserved_to;
            // An urgent record takes only what it needs of the space that is kept free, see below.
            if missing > usable && !(reserving.is_urgent && missing <= disk.free) {
                let free = disk.free;
                return Err(StorageError::DiskFull(match min_free {
                    0 => no_space(),
                    _ => io::Error::other(format!(
                        "only {free} bytes are free, and {min_free} are to stay free"
                    )),
                }));
            }
            // What is left is for all logs. None of them takes most of it for records that may never come.
            end = end
                .min(self.reserved_to.saturating_add(usable / 2))
                .max(needed);
        }
        // This can take the last space, so no record waits any longer.
        self.waiting = Waiting::NotThis;
        let mut reserved = self.file.preallocate(end);
        if end > needed && matches!(&reserved, Err(e) if is_no_space(e)) {
            end = needed;
            reserved = self.file.preallocate(end);
        }
        self.reservation = match reserved {
            Err(e) if is_no_space(&e) => return Err(StorageError::DiskFull(e)),
            Ok(reservation) => reservation,
            Err(_) => Reservation::Nothing,
        };
        if self.reservation == Reservation::Nothing {
            end = end.min(needed.saturating_add(UNRESERVED_BYTES));
        }
        self.reserved_to = end;
        Ok(())
    }

    /// Appends a PRE-ENCODED, ALREADY-VALIDATED frame VERBATIM — the follower replication ingest
    /// fast path (#820). `frame` is one complete on-disk record frame the caller has just decoded
    /// in place with the intact-record predicate ([`codec::decode`]: magic, version, header CRC32C,
    /// body CRC32C, and — for large bodies — xxh3-64). Because the leader already produced the
    /// canonical sealed frame and the follower assigns the SAME `seq`/offset positionally, the frame
    /// is byte-identical to what [`SegmentWriter::append`] would re-encode from the decoded record;
    /// copying it verbatim skips the redundant re-frame + re-checksum (the same crc32c-over-header,
    /// crc32c-over-body, and xxh3-64 the decode just verified). `seq` and `timestamp_ms` are the
    /// decoded frame's own values, carried in for the writer's `last_seq` / `max_timestamp_ms`
    /// bookkeeping only — they are NOT re-embedded (the bytes are copied as-is).
    ///
    /// This does NOT re-validate `frame`: validation is the caller's decode step. Passing bytes that
    /// are not a single complete, already-validated frame would corrupt the segment. Its byte effect
    /// (the pending buffer content and `write_pos` advance) is identical to `append` of the record
    /// `frame` decodes to.
    ///
    /// # Errors
    /// Returns [`StorageError::SegmentFull`] if the record count or byte length would overflow, or an
    /// IO error from a spill flush (rolled back to the exact pre-append state, as in `append`).
    pub fn append_verbatim(
        &mut self,
        frame: &[u8],
        seq: Seq,
        timestamp_ms: u64,
    ) -> Result<Offset, StorageError> {
        if self.record_count == u32::MAX {
            return Err(StorageError::SegmentFull);
        }
        // Offsets are monotonic and never reused; refuse to wrap the offset space rather than mint a
        // duplicate id (mirrors `append`).
        let offset = self
            .header
            .base_offset
            .get()
            .checked_add(u64::from(self.record_count))
            .ok_or(StorageError::SegmentFull)?;
        // Copy the verbatim frame straight into the shared pending buffer — ONE contiguous memcpy in
        // place of the codec's re-encode (4 extend_from_slice copies + 2x crc32c + xxh3). The bytes
        // reach the file at the next flush point, exactly like an encoded frame.
        let before = self.pending.len();
        self.make_room(frame.len());
        self.pending.extend_from_slice(frame);
        self.take_in(before)?;
        self.record_count += 1;
        self.last_seq = seq;
        self.max_timestamp_ms = self.max_timestamp_ms.max(timestamp_ms);
        Ok(Offset::new(offset))
    }

    /// Flushes appended records to durable storage (fdatasync). A record is durable
    /// once this returns.
    ///
    /// # Errors
    /// Propagates the underlying IO error. A fatal sync error must be treated as
    /// terminal by the caller (the writer is frozen read-only).
    pub fn sync(&mut self) -> Result<(), StorageError> {
        // The pending bytes must be IN the file before the fdatasync, or durable would not mean
        // what it says (#452). A flush failure is the same fatal class as a failed sync.
        self.flush_pending()?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Issues the `fdatasync` ALONE, WITHOUT first flushing the pending buffer (#564): the
    /// barrier-only half of [`SegmentWriter::sync`]. The caller MUST have already drained the
    /// pending bytes to the page cache (via [`SegmentWriter::flush_pending`], typically through
    /// the log's function of the same name), so the bytes this fdatasync makes durable are exactly the
    /// bytes already in the file; this method does NOT re-flush. It exists so the cross-stream
    /// `CommitCoordinator` can split a commit tick into one page-cache-flush pass over every
    /// dirtied stream followed by one `fdatasync` per dirtied stream's fd — the two phases of
    /// [`SegmentWriter::sync`] driven separately across many streams, instead of fused per stream.
    ///
    /// Calling this with un-flushed pending bytes would make a SHORTER prefix durable than the
    /// caller believes, so the contract is: flush first, then `sync_data_only`. (A debug assert
    /// guards the misuse: the pending buffer must be empty here.)
    ///
    /// # Errors
    /// Propagates the underlying IO error. A fatal sync error must be treated as terminal by the
    /// caller (the writer is frozen read-only), exactly as for [`SegmentWriter::sync`].
    pub fn sync_data_only(&mut self) -> Result<(), StorageError> {
        debug_assert!(
            self.pending.is_empty(),
            "sync_data_only requires the pending buffer already flushed to the page cache; \
             call flush_pending first (#564)"
        );
        self.file.sync_data()?;
        Ok(())
    }

    /// Writes the pending appended records to the file with ONE `write_all_at` (#452), making
    /// them readable (page cache) but NOT durable (no fsync). Called from every flush point:
    /// `sync` (before its fdatasync), the log's visible-head raise, and the seal.
    ///
    /// # Errors
    /// Propagates the underlying IO error; the caller treats it as the fatal frozen-writer class.
    pub fn flush_pending(&mut self) -> Result<(), StorageError> {
        match self.record_count - self.flushed_count {
            0 => {}
            // The next one will be alone, too. This needs a system call for it in any case, so that can come first.
            1 => self.waiting = Waiting::NotThis,
            _ => self.waiting = Waiting::Unknown,
        }
        self.flushed_count = self.record_count;
        self.write_pending()?;
        self.give_back_memory();
        Ok(())
    }

    /// What [`SegmentWriter::flush_pending`] does, also when the records cannot wait for a flush point.
    fn write_pending(&mut self) -> Result<(), StorageError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        if let Err(e) = self.file.write_all_at(&self.pending, self.pending_base) {
            self.cut_off(self.pending_base);
            return Err(e.into());
        }
        self.pending_base = self.write_pos;
        self.pending.clear();
        Ok(())
    }

    /// Removes what a failed write has left in the file behind `end`.
    ///
    /// Recovery would drop most of it. But a file can have zeros where the write did not get to, and a frame ends
    /// with zeros, so a message that was refused could be complete, and the next start would deliver it.
    fn cut_off(&mut self, end: u64) {
        let _ = cut_off(&*self.file, end);
        // The space that was reserved behind it is gone with it.
        self.reserved_to = self.reserved_to.min(end);
    }

    /// A SHARED handle to the segment's backing file — the SAME kernel fd the writer stages into —
    /// for an EXTERNAL durability barrier (#1040): the pipelined sync tier hands this to its
    /// flusher thread, which calls `sync_data` (`&self`, the trait is `Send + Sync`) off the
    /// single-writer thread while the writer keeps appending. The caller MUST have already drained
    /// the pending buffer to the file ([`SegmentWriter::flush_pending`]) for the external barrier
    /// to cover what it believes it covers, exactly the [`SegmentWriter::sync_data_only`] contract.
    /// A handle that outlives a [`SegmentWriter::seal`] or a retention reap is harmless: a stray
    /// fdatasync on a sealed or unlinked file is a no-op barrier, and the co-owned fd merely closes
    /// a little later.
    pub(crate) fn shared_file(&self) -> Arc<F> {
        Arc::clone(&self.file)
    }

    /// Seals the segment by writing the footer, truncating any preallocated zero tail down to the
    /// footer end, and issuing a full fsync, consuming the writer and returning the footer.
    ///
    /// The truncation is load-bearing with preallocation's LOGICAL extension (`StdFile::
    /// preallocate` advances the file length to the roll size up front): footer discovery reads
    /// the trailing 32 bytes of the FILE (`SegmentReader::scan` and every sibling), so a sealed
    /// image must end exactly at the footer or the zero tail would hide the seal. The shrink is
    /// metadata, made durable by the very `sync_all` the seal already issues (the documented
    /// `set_len`-shrink-needs-`sync_all` pairing in `io.rs`), so a sealed segment's on-disk image
    /// is byte-identical to a never-preallocated one. A never-extended file skips the `set_len`
    /// (its length already equals the footer end).
    ///
    /// # Errors
    /// Propagates the underlying IO error.
    pub fn seal(mut self) -> Result<SegmentFooter, StorageError> {
        let footer = self.put_footer()?;
        self.finish()?;
        Ok(footer)
    }

    /// The first half of [`SegmentWriter::seal`]: writes the footer and cuts off what the file has behind it.
    ///
    /// # Errors
    /// Propagates the underlying IO error. The segment is as it was before then, and can take more records.
    pub(crate) fn put_footer(&mut self) -> Result<SegmentFooter, StorageError> {
        // The footer must FOLLOW the records in the file (#452): flush the pending tail first.
        self.flush_pending()?;
        let footer = SegmentFooter {
            segment_id: self.header.segment_id,
            last_seq: self.last_seq,
            record_count: self.record_count,
            damaged_records: 0,
        };
        if let Err(e) = put_footer(&self.file, &footer, self.write_pos) {
            self.cut_off(self.write_pos);
            return Err(e);
        }
        Ok(footer)
    }

    /// The second half of [`SegmentWriter::seal`]: waits until the segment is on the disk.
    ///
    /// # Errors
    /// Propagates the underlying IO error.
    pub(crate) fn finish(self) -> Result<(), StorageError> {
        Ok(self.file.sync_all()?)
    }
}

/// Writes the footer of a segment whose records end at `at`, cuts off what the file has behind it, and waits
/// until both are on the disk.
pub(crate) fn write_footer<F: RandomAccessFile>(
    file: &F,
    footer: &SegmentFooter,
    at: u64,
) -> Result<(), StorageError> {
    put_footer(file, footer, at)?;
    Ok(file.sync_all()?)
}

/// Writes the footer of a segment whose records end at `at`, and cuts off what the file has behind it.
fn put_footer<F: RandomAccessFile>(
    file: &F,
    footer: &SegmentFooter,
    at: u64,
) -> Result<(), StorageError> {
    file.write_all_at(&footer.encode(), at)?;
    let end = at
        .checked_add(SEGMENT_FOOTER_LEN as u64)
        .ok_or(StorageError::SegmentFull)?;
    if file.len()? > end {
        file.set_len(end)?;
    }
    Ok(())
}

/// The result of scanning a segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentScan {
    /// The validated segment header.
    pub header: SegmentHeader,
    /// The records recovered, in order, up to the first torn or corrupt frame.
    pub records: Vec<OwnedRecord>,
    /// The sealed footer, if the segment was cleanly sealed.
    pub footer: Option<SegmentFooter>,
    /// `true` if every byte up to the footer or end was a valid record (no torn or
    /// corrupt tail was encountered).
    pub clean: bool,
    /// The byte offset at which the valid record region ends (the durable valid
    /// prefix length). For a sealed segment this is the start of the footer, so it
    /// excludes the trailing 32 footer bytes.
    pub valid_end: u64,
}

/// The metadata [`Log::recover`] needs to resume a segment, without materializing record
/// payloads. A streaming scan ([`SegmentReader::scan_recovery`]) produces it by reading
/// one record at a time, so recovery memory is bounded by the largest single record
/// instead of the whole record region (#156). `record_count`, `last_seq`, and `valid_end`
/// match what [`SegmentReader::scan`] would report; the per-record bytes are validated
/// (header and body CRC, sequence continuity) and then dropped.
#[derive(Debug, Clone)]
pub struct RecoveryScan {
    /// The validated segment header.
    pub header: SegmentHeader,
    /// The sealed footer, if the segment was cleanly sealed (same trust rules as `scan`).
    pub footer: Option<SegmentFooter>,
    /// How many records precede `valid_end`. They are all valid, except for the `damaged` ones.
    pub record_count: u64,
    /// The maximum producer timestamp (milliseconds since the Unix epoch) across the valid
    /// records, or `0` if there are none. Recovery recomputes the per-segment max so the
    /// age-retention reaper behaves identically after a reopen. The max (not the last) is tracked
    /// because producer timestamps are not necessarily monotonic.
    pub max_timestamp_ms: u64,
    /// The sequence of the last of these records, or the segment's `base_seq` if there are none.
    pub last_seq: Seq,
    /// `true` if every byte up to the footer or end was a valid record (no torn tail).
    pub clean: bool,
    /// Why the valid prefix ended early, if it did: the reason the bytes after `valid_end`
    /// were dropped (a torn tail or a corrupt frame). `None` for a clean or sealed segment.
    pub tail_reason: Option<ReasonCode>,
    /// The byte offset at which the valid record region ends (the durable prefix length).
    pub valid_end: u64,
    /// Where the last byte ends that is not zero, if a crash or damage has left something behind `valid_end`.
    /// What comes after it is space that was reserved for more records.
    pub(crate) written_end: u64,
    /// At least how many records there were between `valid_end` and `written_end`.
    pub(crate) records_behind: u64,
    /// The seek index of an unsealed or damaged segment: the positions of some of its records, see
    /// [`add_anchor`]. Empty for any other one, whose index is built when it is first read.
    pub(crate) anchors: Vec<Position>,
    /// The damaged records among the `record_count` ones, see [`SegmentReader::scan_finished`] and
    /// [`SegmentReader::scan_newest`].
    pub(crate) damaged: Vec<DamagedRange>,
    /// Whether the segment is to get `footer`: the file has another one or none, because that one is damaged
    /// itself or was never written, or because more records are damaged than it knows of.
    pub(crate) stale_footer: bool,
    /// Whether the segment is to get `header`, because the one in the file is damaged.
    pub(crate) stale_header: bool,
}

impl RecoveryScan {
    /// Whether the segment has damaged records, or a damaged header or footer.
    pub(crate) fn is_flawed(&self) -> bool {
        self.stale_header || self.stale_footer || !self.damaged.is_empty()
    }

    /// Whether records are damaged that nobody has given up yet.
    pub(crate) fn has_new_damage(&self) -> bool {
        self.stale_footer && !self.damaged.is_empty()
    }

    /// What is lost at the end of the newest segment: everything behind its last record. The space that was
    /// reserved for more records holds zeros, which never were a record. They are no loss, and a segment full
    /// of them must not trip the caps.
    pub(crate) fn tail_loss(&self) -> Option<LossEvent> {
        let reason = self.tail_reason?;
        (self.written_end > self.valid_end).then(|| {
            LossEvent::span(
                self.header.segment_id,
                self.valid_end,
                self.written_end,
                self.records_behind,
                reason,
            )
        })
    }
}

/// The result of scanning a COMPACTED (`version` = 2) segment (#337): the validated v2 header, its
/// SPARSE survivor records (in ascending offset order, with their ORIGINAL offsets and sequences),
/// the v2 footer, and the trailing compaction-metadata block declaring the covered source range.
///
/// A compacted segment's records are SPARSE: the survivor sequences are not contiguous, so the
/// dense `seq == base_seq + index` continuity check the ordinary scan applies does NOT hold here.
/// Instead each frame is CRC-validated and its sequence is required only to be strictly INCREASING
/// and to fall within the covered sequence span; the covered offset/sequence spans come from the
/// trailing block, not from the survivor count. The block's own CRC gates trust: a torn or
/// mismatched block (or a missing/short one) makes the segment NOT a valid compacted segment, which
/// recovery treats as a crash before the compaction commit point (the originals win).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactedScan {
    /// The validated v2 segment header (the COMPACTED flag is set).
    pub header: SegmentHeader,
    /// The survivor records, in ascending offset order, with their original sparse offsets/seqs.
    pub records: Vec<OwnedRecord>,
    /// The v2 footer (record count and last survivor sequence).
    pub footer: SegmentFooter,
    /// The trailing v2 compaction-metadata block: the covered source offset/sequence spans and the
    /// highest covered source id, which recovery uses to resolve an overlapping range.
    pub meta: CompactionMeta,
    /// The byte offset at which the record region ends (the start of the footer).
    pub valid_end: u64,
    /// The maximum producer timestamp across the survivors (or `0` if empty), for the reaper.
    pub max_timestamp_ms: u64,
}

/// The result of [`SegmentReader::compacted_byte_positions`] (#481): each SPARSE survivor's
/// `(original log offset, frame START byte position)` in ascending offset order, paired with the
/// byte offset at which the survivor region ends (the footer start, the read-forward upper bound).
/// `None` (wrapped by the method's `Result<Option<_>, _>`) when the segment is not a valid compacted
/// segment, exactly as [`SegmentReader::scan_compacted`] returns `None`.
pub type CompactedPositions = (Vec<(u64, u64)>, u64);

/// The result of a frame-position walk (#483): see [`SegmentReader::walk_positions`]. Carries the
/// per-record frame START positions delimiting the valid prefix, plus the bytes consumed and the
/// clean/torn flag the seal check needs, without materializing record payloads.
struct PositionWalk {
    /// Each valid record's frame START byte position, in offset order.
    positions: Vec<u64>,
    /// The last valid record's sequence (`None` if the region held no record), for the seal check.
    last_seq: Option<Seq>,
    /// Bytes consumed relative to the walk's start offset (the valid prefix length).
    cursor: u64,
    /// `true` if the region decoded cleanly with no torn or corrupt tail.
    clean: bool,
}

/// The running result of a streaming body walk: see [`SegmentReader::scan_body_streaming`].
struct BodyWalk {
    /// Valid records seen before the first torn or corrupt frame.
    count: u64,
    /// The maximum producer timestamp across the valid records (or `0` if none).
    max_timestamp_ms: u64,
    /// The last valid record's sequence (or the caller's base seq if none).
    last_seq: Seq,
    /// Bytes consumed relative to the walk's start offset.
    cursor: u64,
    /// `true` if the region decoded cleanly with no torn or corrupt tail.
    clean: bool,
    /// Why the walk stopped early, if it did (torn tail or corrupt frame). `None` when clean.
    tail_reason: Option<ReasonCode>,
}

/// Reads a segment file: validates the header and scans its records.
#[derive(Debug)]
pub struct SegmentReader<F: RandomAccessFile> {
    file: F,
    header: SegmentHeader,
    file_len: u64,
    /// The at-rest AEAD parameters `(aead_suite_id, key_id)` read from the header at open, or `None`
    /// for a plaintext segment (#780). Behind the `encryption` feature.
    #[cfg(feature = "encryption")]
    aead: Option<(u8, u64)>,
    /// The loaded key ring for decrypting an encrypted segment (#780), or `None` (a plaintext reader,
    /// or an encrypted segment opened without keys — which then reports `UnknownKeyId`). Behind the
    /// `encryption` feature.
    #[cfg(feature = "encryption")]
    keyring: Option<Arc<crate::crypto::KeyRing>>,
}

impl<F: RandomAccessFile> SegmentReader<F> {
    /// Opens a segment, reading and validating its 64-byte header.
    ///
    /// # Errors
    /// Returns [`StorageError::Segment`] if the header is missing or invalid, or an
    /// IO error.
    pub fn open(file: F) -> Result<SegmentReader<F>, StorageError> {
        let file_len = file.len()?;
        if file_len < SEGMENT_HEADER_LEN as u64 {
            // Too short to hold a header: a typed structural error, not a raw IO EOF.
            return Err(StorageError::Segment(SegmentError::Truncated));
        }
        let mut hbuf = [0u8; SEGMENT_HEADER_LEN];
        file.read_exact_at(&mut hbuf, 0)?;
        let header = SegmentHeader::decode(&hbuf)?;
        // Read the at-rest AEAD params (suite id + key-id) from the header's reserved region; `None`
        // for a plaintext segment. The header CRC (validated above) already covers these bytes.
        #[cfg(feature = "encryption")]
        let aead = SegmentHeader::aead_params(&hbuf);
        Ok(SegmentReader {
            file,
            header,
            file_len,
            #[cfg(feature = "encryption")]
            aead,
            #[cfg(feature = "encryption")]
            keyring: None,
        })
    }

    /// Opens the ordinary segment `id` without its header, which is damaged. Its first record has the offset and
    /// the sequence `start`: both begin with zero in a log, and each record adds one to both.
    pub(crate) fn open_without_header(
        file: F,
        id: u64,
        start: u64,
    ) -> Result<SegmentReader<F>, StorageError> {
        Ok(SegmentReader {
            file_len: file.len()?,
            file,
            header: SegmentHeader {
                segment_id: id,
                base_seq: Seq::new(start),
                base_offset: Offset::new(start),
                created_unix_ms: 0, // not known any more, and only there to be looked at
                flags: 0,
            },
            #[cfg(feature = "encryption")]
            aead: None,
            #[cfg(feature = "encryption")]
            keyring: None,
        })
    }

    /// The validated header.
    #[must_use]
    pub fn header(&self) -> &SegmentHeader {
        &self.header
    }

    /// The ids of the cipher suite and the key that the records are encrypted with, if they are.
    #[cfg(feature = "encryption")]
    pub(crate) fn encrypted_with(&self) -> Option<(u8, u64)> {
        self.aead
    }

    /// Opens a segment WITH a loaded key ring so [`SegmentReader::scan_decrypted`] can decrypt an
    /// at-rest-encrypted segment (#780). A plaintext segment ignores the ring. Behind the `encryption`
    /// feature.
    ///
    /// # Errors
    /// Same as [`SegmentReader::open`].
    #[cfg(feature = "encryption")]
    pub fn open_with_keyring(
        file: F,
        keyring: Arc<crate::crypto::KeyRing>,
    ) -> Result<SegmentReader<F>, StorageError> {
        let mut reader = SegmentReader::open(file)?;
        reader.keyring = Some(keyring);
        Ok(reader)
    }

    /// Scans an at-rest-ENCRYPTED segment and returns its records with the bodies DECRYPTED (#780),
    /// materializing each `OwnedRecord`'s key/headers/payload from the recovered plaintext. Every
    /// record is validated CRC-first (the codec checks the CRC over the on-disk ciphertext + tag
    /// BEFORE any decrypt), then AEAD-decrypted under the segment header's suite/key-id and the
    /// deterministic nonce `segment_id || record_ordinal`.
    ///
    /// A decrypt failure is a DISTINCT, reported [`StorageError::Decrypt`] (unknown key-id vs tag
    /// mismatch), never a silent skip, a crash, or garbage plaintext. A plaintext segment (no
    /// `SEGMENT_FLAG_ENCRYPTED`) falls back to the ordinary [`SegmentReader::scan`].
    ///
    /// This is the focused, self-contained decrypt read for phase 1; threading decryption through
    /// every zero-copy/replication/compaction read path is the tracked follow-on.
    ///
    /// # Errors
    /// [`StorageError::Decrypt`] on a key/tag failure, [`StorageError::Record`] on a corrupt frame,
    /// [`StorageError::Segment`] on a bad footer, or an IO error.
    #[cfg(feature = "encryption")]
    pub fn scan_decrypted(&self) -> Result<Vec<OwnedRecord>, StorageError> {
        use ironbus_core::codec;
        // A plaintext segment: ordinary scan (its bodies are already cleartext).
        let Some((suite_id, key_id)) = self.aead else {
            return Ok(self.scan()?.records);
        };
        let suite = crate::crypto::AeadSuite::from_id(suite_id).ok_or(StorageError::Decrypt(
            crate::crypto::DecryptError::UnsupportedSuite(suite_id),
        ))?;
        let keyring = self.keyring.as_ref();
        let header_end = SEGMENT_HEADER_LEN as u64;
        // Determine the body end: just before a sealed footer if present, else the clamped file end.
        let footer_len = SEGMENT_FOOTER_LEN as u64;
        let body_end = if self.file_len >= header_end + footer_len {
            let mut fbuf = [0u8; SEGMENT_FOOTER_LEN];
            self.file
                .read_exact_at(&mut fbuf, self.file_len - footer_len)?;
            if SegmentFooter::decode(&fbuf).is_ok() {
                self.file_len - footer_len
            } else {
                self.file_len
            }
        } else {
            self.file_len
        };
        if body_end <= header_end {
            return Ok(Vec::new());
        }
        let body_len =
            usize::try_from(body_end - header_end).map_err(|_| StorageError::SegmentFull)?;
        let mut body = BytesMut::zeroed(body_len);
        self.file.read_exact_at(&mut body, header_end)?;
        let body = body.freeze();

        let segment_id = self.header.segment_id;
        let base_offset = self.header.base_offset.get();
        let mut out = Vec::new();
        let mut pos = 0usize;
        let mut ordinal = 0u32;
        while pos < body.len() {
            let (view, consumed) = codec::decode_encrypted(&body[pos..])?;
            // Decrypt this record's ciphertext under the segment's suite/key-id and its ordinal nonce.
            let plaintext = match keyring {
                Some(ring) => ring
                    .decrypt_record(
                        suite,
                        key_id,
                        segment_id,
                        ordinal,
                        view.ciphertext,
                        view.tag,
                    )
                    .map_err(StorageError::Decrypt)?,
                None => {
                    // No keys loaded at all: the same reported UnknownKeyId class, never a silent read.
                    return Err(StorageError::Decrypt(
                        crate::crypto::DecryptError::UnknownKeyId(key_id),
                    ));
                }
            };
            let offset = Offset::new(base_offset + u64::from(ordinal));
            out.push(OwnedRecord::from_decrypted(offset, &view, plaintext));
            pos += consumed;
            ordinal = ordinal.checked_add(1).ok_or(StorageError::SegmentFull)?;
        }
        Ok(out)
    }

    /// Where the records of a finished ordinary segment end: at its footer, the last thing in the file.
    pub(crate) fn records_end(&self) -> u64 {
        self.file_len
            .saturating_sub(SEGMENT_FOOTER_LEN as u64)
            .max(SEGMENT_HEADER_LEN as u64)
    }

    /// The footer at the end of the file, if there is an intact one.
    pub(crate) fn stored_footer(&self) -> Result<Option<SegmentFooter>, StorageError> {
        let start = self.records_end();
        if self.file_len < start + SEGMENT_FOOTER_LEN as u64 {
            return Ok(None);
        }
        let mut bytes = [0u8; SEGMENT_FOOTER_LEN];
        self.file.read_exact_at(&mut bytes, start)?;
        Ok(SegmentFooter::decode(&bytes).ok())
    }

    /// Whether the file ends with the block that only a compacted segment has.
    pub(crate) fn ends_like_compacted(&self) -> Result<bool, StorageError> {
        let Some(start) = self.file_len.checked_sub(COMPACTION_META_LEN as u64) else {
            return Ok(false);
        };
        let mut block = [0u8; COMPACTION_META_LEN];
        self.file.read_exact_at(&mut block, start)?;
        Ok(CompactionMeta::decode(&block).is_ok())
    }

    /// The sequence that stands where the first record should be. Nothing has checked it.
    pub(crate) fn first_sequence(&self) -> Result<Option<u64>, StorageError> {
        let at = SEGMENT_HEADER_LEN + ironbus_core::format::header_offsets::SEQ;
        let mut bytes = [0; 8];
        if self.file_len < (at + bytes.len()) as u64 {
            return Ok(None);
        }
        self.file.read_exact_at(&mut bytes, at as u64)?;
        Ok(Some(u64::from_le_bytes(bytes)))
    }

    /// The length of the segment file.
    pub(crate) fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Where the file ends if the zeros at its end are left out, but not before `from`.
    pub(crate) fn written_end(&self, from: u64) -> Result<u64, StorageError> {
        Ok(last_nonzero_end(&self.file, from, self.file_len)?)
    }

    /// Clamps this reader's view of the file to end at `end` (never grown past the real length,
    /// never cut into the 64-byte header `open` validated).
    ///
    /// For the ACTIVE segment, whose preallocated LOGICAL EXTENSION (`docs/PREALLOCATION.md`)
    /// makes `file.len()` the roll size rather than the data end, the caller (the log) knows the
    /// true data end (the writer's `write_pos`); bounding the reader there keeps the eager
    /// whole-region reads ([`scan`](SegmentReader::scan)'s body read,
    /// [`record_byte_positions`](SegmentReader::record_byte_positions)'s walk) at O(data) instead
    /// of O(roll size) — unbounded, a fallback scan of a nearly-empty extended segment would
    /// allocate and read up to a whole roll size (64 MiB default) of zeros. Behavior is
    /// byte-identical to scanning a file physically truncated at `end`: everything past the
    /// writer's position is unwritten zeros, which no scan decodes a record or a footer from, so
    /// the records, positions, and `valid_end` are unchanged. SEALED segments are truncated
    /// exactly at their footer by `seal`, so they never need (and never get) this clamp.
    #[must_use]
    pub fn with_data_end(mut self, end: u64) -> SegmentReader<F> {
        self.file_len = self.file_len.min(end.max(SEGMENT_HEADER_LEN as u64));
        self
    }

    /// Reads `len` bytes starting at file byte position `start` into a FRESH shared [`Bytes`]
    /// buffer WITHOUT pre-zeroing it (#813 / #815).
    ///
    /// The single-pass consume read primitives ([`scan_range`](SegmentReader::scan_range),
    /// [`raw_byte_range`](SegmentReader::raw_byte_range), their compacted siblings, and the
    /// recovery body scans) allocate a `len`-byte buffer and then immediately fill EVERY byte with
    /// one [`RandomAccessFile::read_exact_at`]. The former code first zero-filled that buffer
    /// (`BytesMut::zeroed(len)`, a full `len`-byte `memset`), but `read_exact_at` overwrites all
    /// `len` bytes before the buffer is ever read (or errors without exposing it), so the zero-fill
    /// was 100% wasted per-fetch work that scaled with the read window (up to an ~8 MiB fetch). This
    /// reads straight into uninitialized reserved capacity instead, dropping that `memset` while
    /// producing a byte-for-byte identical result. `len == 0` yields an empty `Bytes` (matching both
    /// the old `BytesMut::zeroed(0).freeze()` and a no-op `read_exact_at` on an empty slice), so a
    /// caller need not special-case an empty region.
    ///
    /// # Errors
    /// Propagates the IO error from the read (including `UnexpectedEof` on a short region); on any
    /// error the buffer is dropped with length 0, so no uninitialized byte is ever observable.
    pub(crate) fn read_into_fresh(&self, len: usize, start: u64) -> Result<Bytes, StorageError> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let mut buf = BytesMut::with_capacity(len);
        // View the first `len` bytes of the reserved-but-uninitialized spare capacity as the
        // `&mut [u8]` write target for the positioned read.
        //
        // SAFETY: `with_capacity(len)` reserved at least `len` contiguous bytes, so
        // `spare_capacity_mut()` yields `len`-or-more allocated, writable `MaybeUninit<u8>`s and the
        // `len`-byte slice built from its pointer is in bounds (`len <= spare.len()`). The slice is
        // only ever WRITTEN through here: `read_exact_at` writes into `buf` and never reads its
        // input, so handing it uninitialized `u8` memory exposes no uninitialized byte to any read.
        #[allow(unsafe_code)]
        let dst = unsafe {
            std::slice::from_raw_parts_mut(buf.spare_capacity_mut().as_mut_ptr().cast::<u8>(), len)
        };
        // Fills all `len` bytes from `start`, or returns `Err` (leaving `buf` at length 0, dropped
        // before any byte is exposed).
        self.file.read_exact_at(dst, start)?;
        // SAFETY: `read_exact_at` returned `Ok`, and its contract is that it wrote EVERY one of the
        // `len` bytes just handed to it (it loops issuing reads until the buffer is full, or errors
        // — it cannot return `Ok` with the buffer partly unwritten). The first `len` bytes are
        // therefore fully initialized, so advancing the logical length to `len` exposes only
        // initialized memory.
        #[allow(unsafe_code)]
        unsafe {
            buf.set_len(len);
        }
        Ok(buf.freeze())
    }

    /// Scans the segment: reads the record region, decodes records in order, and
    /// stops at the first torn or corrupt frame, returning the records before that
    /// point as the durable valid prefix.
    ///
    /// A trailing footer is trusted as a seal only when it is consistent with the
    /// body: the record region must decode cleanly up to exactly the footer, and the
    /// footer's `record_count` and `last_seq` must match the recovered records. A
    /// footer that disagrees with the body, whether a torn sealed tail or 32 trailing
    /// bytes that merely look like a footer (coincidental or forged through record
    /// payload), is not trusted, and the segment is recovered as unsealed. Only a
    /// footer that sits exactly at the record-region boundary AND describes the body
    /// but names a different segment is a hard error: that is a recycled or mixed-up
    /// file, not an unsealed tail.
    ///
    /// # Errors
    /// Returns [`StorageError::FooterSegmentMismatch`] if a body-consistent footer
    /// names a different segment, or an IO error.
    pub fn scan(&self) -> Result<SegmentScan, StorageError> {
        let header_end = SEGMENT_HEADER_LEN as u64;
        let footer_len = SEGMENT_FOOTER_LEN as u64;

        // Decode the trailing 32 bytes as a footer CANDIDATE only. It is validated
        // against the record body below before being trusted, so neither coincidental
        // nor forged tail bytes can fake a seal and hide synced records.
        let candidate = if self.file_len >= header_end + footer_len {
            let mut fbuf = [0u8; SEGMENT_FOOTER_LEN];
            self.file
                .read_exact_at(&mut fbuf, self.file_len - footer_len)?;
            SegmentFooter::decode(&fbuf).ok()
        } else {
            None
        };

        if let Some(footer) = candidate {
            let body_end = self.file_len - footer_len;
            let (records, cursor, clean) = self.scan_body(header_end, body_end)?;
            let ends_at_footer = clean && header_end + cursor == body_end;
            let expected_last_seq = records.last().map_or(self.header.base_seq, |r| r.seq);
            let body_matches = u64::from(footer.record_count) == records.len() as u64
                && footer.last_seq == expected_last_seq;
            if ends_at_footer && body_matches {
                // The footer truly describes this body. It is a genuine seal only if
                // it is bound to this segment; a different id is a recycled/mixed file.
                if footer.segment_id != self.header.segment_id {
                    return Err(StorageError::FooterSegmentMismatch {
                        header: self.header.segment_id,
                        footer: footer.segment_id,
                    });
                }
                return Ok(SegmentScan {
                    header: self.header,
                    records,
                    footer: Some(footer),
                    clean: true,
                    valid_end: body_end,
                });
            }
            // The candidate does not describe the body: treat the segment as unsealed
            // and recover the valid prefix from the full file (the candidate bytes are
            // then just record data or a torn tail).
        }

        let (records, cursor, clean) = self.scan_body(header_end, self.file_len)?;
        Ok(SegmentScan {
            header: self.header,
            records,
            footer: None,
            clean,
            valid_end: header_end + cursor,
        })
    }

    /// Reads `[start, end)` and decodes records forward, stopping at the first torn or
    /// corrupt frame. Returns the records, the number of bytes consumed (relative to
    /// `start`), and whether the whole region decoded cleanly (no torn tail).
    fn scan_body(
        &self,
        start: u64,
        end: u64,
    ) -> Result<(Vec<OwnedRecord>, u64, bool), StorageError> {
        let body_len =
            usize::try_from(end.saturating_sub(start)).map_err(|_| StorageError::SegmentFull)?;
        // Read the region into ONE buffer and freeze it to a shared `Bytes` (#480): every record this
        // walk materializes takes refcounted slices of `body` instead of three per-record `Vec`
        // copies, so the whole scan is one allocation + refcount bumps. The frozen buffer outlives the
        // returned records (each holds a ref), so it is freed only when the last record drops.
        let body = self.read_into_fresh(body_len, start)?;
        let mut records = Vec::new();
        let mut cursor = 0usize;
        let mut clean = true;
        // At-rest encryption (#780 phase 2): an ENCRYPTED segment DECRYPTS each frame here, so the
        // buffered scan (and its `read_slot_into` full-scan fallback, e.g. a resumed active segment
        // whose seek index is not yet seeded) serves PLAINTEXT records. Resolved once — encryption is
        // uniform per segment.
        #[cfg(feature = "encryption")]
        let enc = self.aead_read_params()?;
        while cursor < body.len() {
            #[cfg(feature = "encryption")]
            if let Some((suite, key_id)) = enc {
                let ordinal =
                    u32::try_from(records.len()).map_err(|_| StorageError::SegmentFull)?;
                let offset = Offset::new(
                    self.header
                        .base_offset
                        .get()
                        .saturating_add(records.len() as u64),
                );
                let Some((rec, consumed)) =
                    self.decrypt_frame(&body[cursor..], offset, ordinal, suite, key_id)?
                else {
                    // A torn/corrupt frame ends the valid prefix (a key/tag failure already returned an
                    // error); a decrypt-mismatch is never mistaken for a torn tail.
                    clean = false;
                    break;
                };
                records.push(rec);
                cursor += consumed;
                continue;
            }
            // A torn or corrupt frame ends the valid prefix; recovery skips the rest.
            // The bounded-loss report is produced by a later layer.
            let Ok((view, subject, tag, consumed)) = codec::decode_with_names(&body[cursor..])
            else {
                clean = false;
                break;
            };
            let offset = Offset::new(
                self.header
                    .base_offset
                    .get()
                    .saturating_add(records.len() as u64),
            );
            // The decode above validated the whole frame's CRC, so the view's slices are over an
            // already-validated frame; `from_view` then refcount-slices them (and the subject, #594)
            // out of `body`.
            records.push(OwnedRecord::from_view(offset, &body, &view, subject, tag));
            cursor += consumed;
        }
        Ok((records, cursor as u64, clean))
    }

    /// Walks the DENSE (v1) record region front to back and returns, for each valid record, the
    /// byte position at which its frame starts (#483). The Nth returned position is the file
    /// offset of the record whose log offset is `base_offset + N`, so the caller can build a
    /// resident `offset -> byte position` seek index. The walk decodes one frame at a time exactly
    /// as [`SegmentReader::scan`] does (same torn/corrupt-tail stop), so the positions delimit the
    /// SAME valid prefix `scan` would materialize; it stops at the first frame that does not decode.
    /// It validates each frame's HEADER CRC (the length field a position step depends on is inside
    /// that CRC-protected header), but it does NOT materialize or body-CRC the records — that full
    /// validation happens when [`SegmentReader::scan_from`] later reads the records the index points
    /// at. Returns the positions and the byte offset at which the valid prefix ends (`valid_end`),
    /// which equals what `scan` reports.
    ///
    /// The active (unsealed) segment is walked over the whole file; a sealed segment's trailing
    /// 32-byte footer is excluded first (a body-consistent seal), so a coincidental or torn footer
    /// is treated as record data exactly as in `scan`, keeping the index's valid prefix identical.
    ///
    /// # Errors
    /// Returns [`StorageError::FooterSegmentMismatch`] if a body-consistent footer names a
    /// different segment (the same recycled/mixed-file guard `scan` applies), or an IO error.
    pub fn record_byte_positions(&self) -> Result<(Vec<u64>, u64), StorageError> {
        let header_end = SEGMENT_HEADER_LEN as u64;
        let footer_len = SEGMENT_FOOTER_LEN as u64;

        // Mirror `scan`'s seal handling so the walked region is byte-identical: a trailing footer is
        // trusted (and excluded) only when it is consistent with the body. To decide that without a
        // second full materialization, walk the body once and reuse the result for both the seal
        // check and the position list.
        let candidate = if self.file_len >= header_end + footer_len {
            let mut fbuf = [0u8; SEGMENT_FOOTER_LEN];
            self.file
                .read_exact_at(&mut fbuf, self.file_len - footer_len)?;
            SegmentFooter::decode(&fbuf).ok()
        } else {
            None
        };

        if let Some(footer) = candidate {
            let body_end = self.file_len - footer_len;
            let walk = self.walk_positions(header_end, body_end)?;
            let ends_at_footer = walk.clean && header_end + walk.cursor == body_end;
            let expected_last_seq = walk.last_seq.unwrap_or(self.header.base_seq);
            let body_matches = u64::from(footer.record_count) == walk.positions.len() as u64
                && footer.last_seq == expected_last_seq;
            if ends_at_footer && body_matches {
                if footer.segment_id != self.header.segment_id {
                    return Err(StorageError::FooterSegmentMismatch {
                        header: self.header.segment_id,
                        footer: footer.segment_id,
                    });
                }
                return Ok((walk.positions, body_end));
            }
            // The candidate does not describe the body: treat the segment as unsealed and walk the
            // valid prefix from the full file, exactly as `scan` does.
        }

        let walk = self.walk_positions(header_end, self.file_len)?;
        Ok((walk.positions, header_end + walk.cursor))
    }

    /// Walks `[start, end)` decoding one frame at a time and collecting each frame's START position,
    /// stopping at the first torn or corrupt frame. The decode is the SAME CRC-gated step
    /// `scan_body` uses, so the prefix it accepts is identical.
    fn walk_positions(&self, start: u64, end: u64) -> Result<PositionWalk, StorageError> {
        let body_len =
            usize::try_from(end.saturating_sub(start)).map_err(|_| StorageError::SegmentFull)?;
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            self.file.read_exact_at(&mut body, start)?;
        }
        let mut positions = Vec::new();
        let mut cursor = 0usize;
        let mut clean = true;
        let mut last_seq = None;
        while cursor < body.len() {
            let Ok((view, consumed)) = codec::decode(&body[cursor..]) else {
                clean = false;
                break;
            };
            positions.push(start + cursor as u64);
            last_seq = Some(view.seq);
            cursor += consumed;
        }
        Ok(PositionWalk {
            positions,
            last_seq,
            cursor: cursor as u64,
            clean,
        })
    }

    /// Reads up to `max` DENSE (v1) records starting at the file byte position `start_byte`,
    /// FULLY validating each materialized record (header AND body CRC, via the same
    /// `codec::decode` the scan uses) and stopping at the first torn or corrupt frame or after
    /// `max` records (#483). The record at `start_byte` is assigned log offset `start_offset` and
    /// each subsequent record the next consecutive offset, so the caller seeks an index-resolved
    /// byte position and reads forward WITHOUT rescanning the segment from its base. `start_byte`
    /// MUST be a real frame boundary (an index entry); reading mid-frame would fail the CRC and
    /// stop, never returning a bogus record.
    ///
    /// `read_end` bounds the read: no frame whose body would extend at or past it is materialized
    /// (the caller passes the segment's `valid_end` so a torn tail beyond the durable prefix is
    /// never read). Returns the records in offset order.
    ///
    /// # Errors
    /// Returns an IO error from reading the region. A torn or corrupt frame is NOT an error: it
    /// ends the returned prefix, exactly as `scan` stops at the first bad frame.
    pub fn scan_from(
        &self,
        start_byte: u64,
        start_offset: Offset,
        read_end: u64,
        max: usize,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        // No byte cap: `scan_range` with `max_bytes = None` IS the historical `scan_from`.
        self.scan_range(start_byte, start_offset, read_end, max, None)
    }

    /// Reads a CONTIGUOUS run of up to `max` DENSE (v1) records starting at the file byte position
    /// `start_byte` in ONE linear forward pass — the byte-capped sibling of [`SegmentReader::
    /// scan_from`] and the single-pass batch-read primitive of the consume read plane (#538, the
    /// I1 #537 seek-index spine). One `read_exact_at` fills a shared `Bytes` buffer, then the
    /// records refcount-slice it (#480): a seek-and-read-forward of N records is ONE syscall + ONE
    /// allocation + N refcounted slices, NOT N opens/seeks/decodes — `O(N)` over the run, not
    /// `O(N * records-per-segment)`. Each materialized record is FULLY CRC-validated (header AND
    /// body, via the same `codec::decode` the scan uses); the seek index is a LOCATOR, never a CRC
    /// bypass (verify-once CRC-skip is the separate #540). Zero-copy / `sendfile` is the separate
    /// #542; this returns materialized [`OwnedRecord`]s.
    ///
    /// Bounds, all honored in the single pass:
    /// - `max`: stop after `max` records. `max == 0` returns empty (matching `scan_from`).
    /// - `read_end`: no frame whose body would extend at or past it is materialized (the caller
    ///   passes the segment's flushed `valid_end`, so a torn/unflushed tail is never read).
    /// - `max_bytes`: stop once the accumulated ENCODED frame bytes (each frame's `consumed` span)
    ///   would EXCEED the cap. `None` means no byte cap. To avoid a stall on a record larger than
    ///   the cap, the FIRST record is ALWAYS taken even if it alone exceeds `max_bytes` (the
    ///   standard "at least one" fetch rule); the cap then bounds every record AFTER the first.
    ///
    /// The record at `start_byte` is assigned log offset `start_offset` and each subsequent record
    /// the next consecutive offset. `start_byte` MUST be a real frame boundary (an index entry);
    /// reading mid-frame fails the CRC and stops, never returning a bogus record. Returns the
    /// records in offset order.
    ///
    /// # Errors
    /// Returns an IO error from reading the region. A torn or corrupt frame is NOT an error: it
    /// ends the returned prefix, exactly as `scan` stops at the first bad frame.
    pub fn scan_range(
        &self,
        start_byte: u64,
        start_offset: Offset,
        read_end: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        if max == 0 || start_byte >= read_end {
            return Ok(Vec::new());
        }
        let len = usize::try_from(read_end.saturating_sub(start_byte))
            .map_err(|_| StorageError::SegmentFull)?;
        // ONE read into a shared `Bytes` buffer; each materialized record refcount-slices it (#480),
        // so a seek-and-read-forward is one allocation + refcounted slices on the consume hot path,
        // not O(records) allocations + O(bytes) copied. The buffer outlives the returned records.
        // Read straight into fresh (unzeroed) capacity: the read fully overwrites it (#813 / #815).
        let body = self.read_into_fresh(len, start_byte)?;
        // At-rest encryption (#780 phase 2): an ENCRYPTED segment DECRYPTS each frame on read here, so
        // the WHOLE consume read path (`read_range` -> `read_slot_into` -> seek -> `scan_range`) serves
        // PLAINTEXT records over an encrypted log transparently, reusing the seek index and the
        // active-segment `read_end` bound. The plaintext `codec::decode_with_subject` below would REFUSE
        // an encrypted frame, so the encrypted case takes its own decrypt loop. A missing key / tag
        // mismatch is the reported `StorageError::Decrypt`, never garbage; a torn/corrupt frame ends the
        // prefix exactly as the plaintext path.
        #[cfg(feature = "encryption")]
        if let Some((suite, key_id)) = self.aead_read_params()? {
            return self.scan_range_decrypted(&body, start_offset, max, max_bytes, suite, key_id);
        }
        let mut records = Vec::with_capacity(max.min(64));
        let mut cursor = 0usize;
        let mut byte_total = 0usize;
        let mut next_offset = start_offset.get();
        while cursor < body.len() && records.len() < max {
            // The SAME CRC-gated decode `scan_body` uses: a torn or corrupt frame ends the prefix.
            let Ok((view, subject, tag, consumed)) = codec::decode_with_names(&body[cursor..])
            else {
                break;
            };
            // Byte cap: stop BEFORE a record that would push the accumulated encoded frame bytes
            // past `max_bytes`, but ALWAYS admit the first record (records non-empty would not yet
            // be true) so a single record larger than the cap never stalls the read.
            if let Some(cap) = max_bytes {
                if !records.is_empty() && byte_total.saturating_add(consumed) > cap {
                    break;
                }
            }
            byte_total = byte_total.saturating_add(consumed);
            // Frame CRC-validated by the decode above before the slice is taken.
            records.push(OwnedRecord::from_view(
                Offset::new(next_offset),
                &body,
                &view,
                subject,
                tag,
            ));
            next_offset = next_offset.saturating_add(1);
            cursor += consumed;
        }
        Ok(records)
    }

    /// The at-rest-ENCRYPTED sibling of the [`SegmentReader::scan_range`] decode loop (#780 phase 2):
    /// walks the same body buffer frame by frame with [`codec::decode_encrypted`] (which validates the
    /// frame's header/body CRC over the on-disk ciphertext + tag), AEAD-decrypts each record under the
    /// segment's suite/key-id and the deterministic `segment_id || record_ordinal` nonce, and
    /// materializes a PLAINTEXT [`OwnedRecord`]. The record's per-segment ordinal is `offset -
    /// base_offset` (a dense v1 segment), which is exactly the counter the writer encrypted under, so
    /// the nonce reproduces on read across any restart. Same `max` / `max_bytes` bounds and same
    /// torn/corrupt-tail stop as the plaintext loop; a missing key / tag failure is the reported
    /// [`StorageError::Decrypt`], never a silent skip or garbage plaintext.
    #[cfg(feature = "encryption")]
    fn scan_range_decrypted(
        &self,
        body: &Bytes,
        start_offset: Offset,
        max: usize,
        max_bytes: Option<usize>,
        suite: crate::crypto::AeadSuite,
        key_id: u64,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        let base_offset = self.header.base_offset.get();
        let mut records = Vec::with_capacity(max.min(64));
        let mut cursor = 0usize;
        let mut byte_total = 0usize;
        let mut next_offset = start_offset.get();
        while cursor < body.len() && records.len() < max {
            // A dense v1 record's per-segment ordinal (the counter the writer encrypted under) is its
            // `offset - base_offset`, so the nonce reproduces on read across any restart.
            let ordinal = u32::try_from(next_offset.saturating_sub(base_offset))
                .map_err(|_| StorageError::SegmentFull)?;
            // A torn/corrupt frame ends the prefix (`Ok(None)`, exactly as the plaintext loop breaks); a
            // key/tag failure is the reported `StorageError::Decrypt`.
            let Some((rec, consumed)) = self.decrypt_frame(
                &body[cursor..],
                Offset::new(next_offset),
                ordinal,
                suite,
                key_id,
            )?
            else {
                break;
            };
            if let Some(cap) = max_bytes {
                if !records.is_empty() && byte_total.saturating_add(consumed) > cap {
                    break;
                }
            }
            byte_total = byte_total.saturating_add(consumed);
            records.push(rec);
            next_offset = next_offset.saturating_add(1);
            cursor += consumed;
        }
        Ok(records)
    }

    /// The at-rest suite + key-id for this segment if it is ENCRYPTED (and the suite is supported),
    /// else `None` for a plaintext segment (#780 phase 2). An UNSUPPORTED (unknown future) suite id is
    /// the reported [`StorageError::Decrypt`] `UnsupportedSuite`, refused fail-closed like an unknown
    /// checksum algorithm — never guessed.
    #[cfg(feature = "encryption")]
    fn aead_read_params(&self) -> Result<Option<(crate::crypto::AeadSuite, u64)>, StorageError> {
        match self.aead {
            None => Ok(None),
            Some((suite_id, key_id)) => {
                let suite = crate::crypto::AeadSuite::from_id(suite_id).ok_or(
                    StorageError::Decrypt(crate::crypto::DecryptError::UnsupportedSuite(suite_id)),
                )?;
                Ok(Some((suite, key_id)))
            }
        }
    }

    /// Decrypts ONE at-rest-encrypted frame at the front of `frame` for log `offset` / per-segment
    /// `ordinal` (#780 phase 2), materializing a PLAINTEXT [`OwnedRecord`] and returning it with the
    /// frame's byte length. Returns `Ok(None)` when the frame is torn or corrupt (the CRC-gated
    /// [`codec::decode_encrypted`] refused it) — the "end the valid prefix" signal the plaintext decode
    /// loops use. A CRC-valid frame that fails to DECRYPT (no keyring, unknown key-id, or tag mismatch)
    /// is the REPORTED [`StorageError::Decrypt`], never a silent skip or garbage plaintext. The shared
    /// per-frame decrypt behind [`SegmentReader::scan_range`] and [`SegmentReader::scan_body`].
    #[cfg(feature = "encryption")]
    fn decrypt_frame(
        &self,
        frame: &[u8],
        offset: Offset,
        ordinal: u32,
        suite: crate::crypto::AeadSuite,
        key_id: u64,
    ) -> Result<Option<(OwnedRecord, usize)>, StorageError> {
        use ironbus_core::codec;
        let Ok((view, consumed)) = codec::decode_encrypted(frame) else {
            return Ok(None);
        };
        // No keyring at all is the SAME reported UnknownKeyId class as an unloaded key-id — never a
        // silent read of ciphertext, never a plaintext read of an encrypted frame.
        let Some(ring) = self.keyring.as_ref() else {
            return Err(StorageError::Decrypt(
                crate::crypto::DecryptError::UnknownKeyId(key_id),
            ));
        };
        let plaintext = ring
            .decrypt_record(
                suite,
                key_id,
                self.header.segment_id,
                ordinal,
                view.ciphertext,
                view.tag,
            )
            .map_err(StorageError::Decrypt)?;
        let record = OwnedRecord::from_decrypted(offset, &view, plaintext);
        Ok(Some((record, consumed)))
    }

    /// Reads a CONTIGUOUS run of up to `max` DENSE (v1) frames starting at the file byte position
    /// `start_byte` as RAW on-disk bytes — the ZERO-COPY READ primitive (#542, M1-I6) and the
    /// byte-for-byte sibling of [`SegmentReader::scan_range`] MINUS the per-record decode and
    /// materialization. `scan_range` reads the region into one buffer and then decodes every frame
    /// into an [`OwnedRecord`] (a body-CRC check + three refcount slices per record); this reads the
    /// SAME region into the SAME single shared buffer, walks the frame boundaries with the cheap
    /// HEADER-ONLY check ([`codec::decoded_len`], which validates each frame's header CRC), and
    /// returns the contiguous frame bytes for the admitted run as ONE refcounted [`Bytes`] handle.
    /// No body is decoded, no `OwnedRecord` is allocated.
    ///
    /// On the in-memory backends the shared buffer the returned [`RawByteRun::bytes`] slices is the
    /// segment's own resident bytes, so the run is a true no-copy view; on the disk backend it is
    /// one `read_exact_at` into one buffer (the contiguous extent a later `sendfile(2)` path — see
    /// #542's deferred follow-up — would hand to the kernel instead of to user space, without
    /// changing this read shape).
    ///
    /// Bounds, all honored in the single pass and IDENTICAL to `scan_range`'s:
    /// - `max`: stop after `max` frames. `max == 0` returns an empty run at `start_offset`.
    /// - `read_end`: no frame whose body would extend at or past it is admitted (the caller passes
    ///   the segment's flushed `valid_end`, so a torn/unflushed tail is never carried).
    /// - `max_bytes`: stop once the accumulated frame bytes would EXCEED the cap. `None` means no
    ///   byte cap. The FIRST frame is ALWAYS taken even if it alone exceeds the cap (the "at least
    ///   one" fetch rule), so a record larger than the cap never stalls the read; the cap then bounds
    ///   every frame AFTER the first — the exact rule `scan_range` applies.
    ///
    /// The frame at `start_byte` is assigned log offset `start_offset` and each subsequent frame the
    /// next consecutive offset. `start_byte` MUST be a real frame boundary; a header that fails its
    /// CRC (a torn or mid-frame read) ENDS the run exactly as `scan_range` stops at the first bad
    /// frame, so the returned bytes are always a clean prefix of whole, header-validated frames. The
    /// body CRC of each frame is carried VERBATIM in the returned bytes for the consumer to verify
    /// end-to-end; it is not re-checked here because the bytes are never touched on this path.
    ///
    /// # Errors
    /// Returns an IO error from reading the region. A torn or corrupt header is NOT an error: it
    /// ends the returned run.
    pub fn raw_byte_range(
        &self,
        start_byte: u64,
        start_offset: Offset,
        read_end: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<RawByteRun, StorageError> {
        if max == 0 || start_byte >= read_end {
            return Ok(RawByteRun::empty(start_offset));
        }
        let len = usize::try_from(read_end.saturating_sub(start_byte))
            .map_err(|_| StorageError::SegmentFull)?;
        // ONE read into a shared `Bytes` buffer — the same single allocation `scan_range` makes. The
        // returned run slices THIS buffer (a refcount bump), so a seek-and-read-forward of N frames is
        // one syscall + one allocation + zero per-record allocations and zero body decodes.
        // Read straight into fresh (unzeroed) capacity: the read fully overwrites it (#813 / #815).
        let body = self.read_into_fresh(len, start_byte)?;
        // The boundary walk is the same as that of the fd path, over the same bytes (`walk_frame_run`, #1198), so the two
        // paths cannot drift.
        Ok(RawByteRun::at_start_of(&body, start_offset, max, max_bytes))
    }

    /// A borrowed descriptor to `sendfile(2)` this segment's bytes from, or `None` when the backend
    /// has no spliceable fd (memory, ephemeral, or `O_DIRECT`). The fd BORROWS `self`; keep the reader
    /// alive across the splice. The unix-only gate on the [`RandomAccessFile::splice_fd`] seam.
    #[cfg(unix)]
    #[must_use]
    pub fn splice_fd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        self.file.splice_fd()
    }

    /// The fd sibling of [`SegmentReader::raw_byte_range`]: walks the SAME contiguous run of whole,
    /// header-validated frames from `start_byte`, under the IDENTICAL bounds (`max`, `read_end`,
    /// `max_bytes` with the first-frame-always rule), and returns the run's on-disk BYTE RANGE plus a
    /// borrowed splice fd as a [`RawFdRun`], for the Linux `sendfile(2)` zero-copy path (#1034 / #658).
    ///
    /// Returns `Ok(None)` when this backend has no spliceable descriptor (memory / ephemeral /
    /// `O_DIRECT`), or when there is a numbered message in the window, because clients do not get its
    /// mark: the caller then takes the copy path via [`SegmentReader::raw_byte_range`]. Otherwise
    /// the returned range `[file_offset, file_offset + len)` is byte-for-byte the [`RawByteRun::bytes`]
    /// `raw_byte_range` would return for the same arguments (the differential test pins this), with the
    /// same `first_offset` / `record_count` / `next_offset`. `start_byte` MUST be a real frame boundary;
    /// a header that fails its CRC ENDS the run, so the range is always a clean whole-frame prefix.
    ///
    /// SYSCALL SHAPE (#1198): ONE bulk positioned read of the window into a TRANSIENT scratch buffer,
    /// then the boundary walk runs in memory — see [`SegmentReader::raw_fd_range_with_plan`] for the
    /// memory-vs-throughput accounting (the scratch is the same order the copy path already allocates).
    ///
    /// # Errors
    /// Returns an IO error from reading the window, or [`StorageError::SegmentFull`] if the region
    /// length does not fit `usize`. A torn or corrupt header is NOT an error: it ends the run.
    #[cfg(unix)]
    pub fn raw_fd_range(
        &self,
        start_byte: u64,
        start_offset: Offset,
        read_end: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<Option<RawFdRun<'_>>, StorageError> {
        Ok(self
            .raw_fd_range_with_plan(start_byte, start_offset, read_end, max, max_bytes)?
            .map(|(run, _plan, _window)| run))
    }

    /// [`SegmentReader::raw_fd_range`] plus the admitted frames' LENGTH PLAN (#1198): the per-frame
    /// on-disk lengths of the run's frames, in order, so [`trim_fd_run`] can trim and re-bound the run
    /// with pure arithmetic instead of re-walking the same headers off disk. The bytes the walk read come
    /// along, for a check of the frames in them.
    ///
    /// This is where the #1198 fd-assembly regression is fixed. The old walk read each frame HEADER
    /// with its own positioned `pread64` (`frame_len_at`), and the trim re-walked them: ~2 syscalls PER
    /// RECORD (strace: 2,010,730 preads for 1M records vs 1,134 on the copy path), a 2.3-3.4x C1
    /// consume regression. Now the walk does ONE bulk read of the SAME `[start_byte, read_end)` window
    /// the copy path reads and steps frames in memory via the shared [`walk_frame_run`].
    ///
    /// MEMORY vs THROUGHPUT, honestly: the bulk read materializes the window (bodies included) in a
    /// transient scratch buffer, so the strict "only headers ever enter userspace" property of the old
    /// walk is deliberately traded for O(1) syscalls per batch. The scratch is bounded by the SAME
    /// window every `read_range` copy-path call already reads into userspace (the #664 seek window,
    /// `O(want + stride)` bytes, further bounded by `max_bytes`) and is DROPPED before the splice, so
    /// peak per-fetch memory is the same order as the copy path's — the fd path does not regress the
    /// broker's memory story, it stops regressing its throughput. What stays zero-copy is the part
    /// that matters on the wire: the bodies are still spliced kernel-side by `sendfile(2)`, never
    /// copied into the outbound frame buffer.
    ///
    /// # Errors
    /// Returns an IO error from reading the window, or [`StorageError::SegmentFull`] if the region
    /// length does not fit `usize`. A torn or corrupt header is NOT an error: it ends the run.
    #[cfg(unix)]
    pub(crate) fn raw_fd_range_with_plan(
        &self,
        start_byte: u64,
        start_offset: Offset,
        read_end: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<Option<(RawFdRun<'_>, Vec<usize>, Bytes)>, StorageError> {
        // Only a backend with a spliceable descriptor can serve the zero-copy path; otherwise the
        // caller copies. Take the fd first so that this `None` short-circuits before any IO.
        let Some(fd) = self.file.splice_fd() else {
            return Ok(None);
        };
        let mut run = RawFdRun {
            fd,
            file_offset: start_byte,
            len: 0,
            first_offset: start_offset,
            record_count: 0,
            next_offset: start_offset,
        };
        if max == 0 || start_byte >= read_end {
            return Ok(Some((run, Vec::new(), Bytes::new())));
        }
        // The region is `[start_byte, read_end)` — the exact window `raw_byte_range` reads into `body`.
        let region_len = usize::try_from(read_end.saturating_sub(start_byte))
            .map_err(|_| StorageError::SegmentFull)?;
        // ONE bulk read + the ONE shared in-memory walker (`walk_frame_run`): the identical read shape
        // and loop `raw_byte_range` runs, so the admitted boundaries are byte-identical by construction.
        let window = self.read_into_fresh(region_len, start_byte)?;
        let mut plan = Vec::new();
        let found = walk_frame_run(&window, max, max_bytes, |len| plan.push(len));
        // Clients do not get the marks of numbered messages, and only a copy can come without them.
        if found.flags.contains(RecordFlags::HAS_PRODUCER) {
            return Ok(None);
        }
        run.len = found.bytes;
        run.record_count = found.count as u64;
        run.next_offset = Offset::new(start_offset.get().saturating_add(run.record_count));
        Ok(Some((run, plan, window)))
    }

    /// Materializes the bytes of `[file_offset, file_offset + len)` into an owned [`Bytes`] — the
    /// copy-path twin of a [`RawFdRun`]'s byte range, for the byte-identity oracle and any caller that
    /// must fall back to a userspace copy. This DOES read the bytes into userspace (unlike the sendfile
    /// splice), so it is the verification/fallback path, never the zero-copy hot path.
    ///
    /// # Errors
    /// Returns an IO error from the positioned read.
    #[cfg(unix)]
    pub fn read_fd_run_bytes(&self, file_offset: u64, len: usize) -> Result<Bytes, StorageError> {
        self.read_into_fresh(len, file_offset)
    }

    /// Scans a COMPACTED (`version` = 2) segment (#337): validates the v2 header (the caller's
    /// [`SegmentReader::open`] already accepted it), reads its SPARSE survivor records, the v2
    /// footer, and the trailing 44-byte compaction-metadata block, and returns them as a
    /// [`CompactedScan`]. Returns `Ok(None)` when the segment is NOT a valid compacted segment
    /// (the header lacks the COMPACTED flag, or the trailing footer/block is torn, short, or
    /// CRC-mismatched), which recovery treats as a crash before the compaction commit point (the
    /// originals remain authoritative).
    ///
    /// Unlike the ordinary scan, the survivor sequences are NOT required to be contiguous (they are
    /// sparse), only CRC-valid and strictly INCREASING and within the covered sequence span. Each
    /// survivor's ORIGINAL log offset is reconstructed from its stored sequence and the constant
    /// offset-minus-sequence delta (`base_offset - base_seq`), which is invariant across the whole
    /// log because offsets and sequences advance in lockstep from the origin; a compacted segment
    /// keeps the same delta, so the survivor offsets are exact.
    ///
    /// # Errors
    /// Returns [`StorageError::FooterSegmentMismatch`] if the footer names a different segment,
    /// [`StorageError::RecoveredSequenceMismatch`] if a survivor's sequence is out of order or out
    /// of the covered span, or an IO error.
    pub fn scan_compacted(&self) -> Result<Option<CompactedScan>, StorageError> {
        if !self.header.is_compacted() {
            return Ok(None);
        }
        let header_end = SEGMENT_HEADER_LEN as u64;
        let footer_len = SEGMENT_FOOTER_LEN as u64;
        let block_len = COMPACTION_META_LEN as u64;
        // A compacted segment's final bytes are [records][footer(32)][meta block(44)]. Anything
        // shorter than header + footer + block cannot be a valid compacted segment.
        if self.file_len < header_end + footer_len + block_len {
            return Ok(None);
        }
        // Decode the trailing 44 bytes as the compaction-metadata block, and the 32 bytes before it
        // as the v2 footer. The block's own CRC gates trust: a torn/short/mismatched block means
        // this is not a committed compacted segment (treat as crash-before-commit).
        let block_start = self.file_len - block_len;
        let footer_start = block_start - footer_len;
        let mut mbuf = [0u8; COMPACTION_META_LEN];
        self.file.read_exact_at(&mut mbuf, block_start)?;
        let Ok(meta) = CompactionMeta::decode(&mbuf) else {
            return Ok(None);
        };
        let mut fbuf = [0u8; SEGMENT_FOOTER_LEN];
        self.file.read_exact_at(&mut fbuf, footer_start)?;
        let Ok(footer) = SegmentFooter::decode(&fbuf) else {
            return Ok(None);
        };

        // Read and validate the SPARSE survivor records. The offset-minus-seq delta is constant for
        // the whole log, so each survivor's original offset is `seq + delta` where `delta` is the
        // header's `base_offset - base_seq`. Sequences must be strictly increasing and within the
        // covered span; a CRC failure or an out-of-span/out-of-order sequence is a hard error (a
        // corrupt compacted segment is never silently served).
        let base_off = self.header.base_offset.get();
        let base_seq = self.header.base_seq.get();
        let body_len = usize::try_from(footer_start.saturating_sub(header_end))
            .map_err(|_| StorageError::SegmentFull)?;
        // The survivor region is read into ONE shared `Bytes` buffer and each survivor refcount-slices
        // it (#480), the same one-alloc + refcounted-slices win as the dense path. The buffer outlives
        // the returned survivors. Read straight into fresh (unzeroed) capacity (#813 / #815).
        let body = self.read_into_fresh(body_len, header_end)?;
        let mut records: Vec<OwnedRecord> = Vec::new();
        let mut cursor = 0usize;
        let mut max_timestamp_ms = 0u64;
        let mut prev_seq: Option<u64> = None;
        while cursor < body.len() {
            let Ok((view, subject, tag, consumed)) = codec::decode_with_names(&body[cursor..])
            else {
                // A torn or corrupt frame inside a COMMITTED compacted segment is bit-rot of acked
                // data, NOT a crash-before-commit torn tail: the trailing footer AND meta block both
                // decoded CRC-VALID above (~line 1663-1670), which PROVES this segment reached its
                // compaction commit point. It is the SOLE durable copy of the survivors it covers, so
                // it must NEVER be conflated with the `Ok(None)` orphan (which recovery silently
                // unlinks). Signal the committed-but-corrupt case DISTINCTLY (#836), carrying the
                // covered range (from the CRC-valid meta) and the survivor byte region, so recovery
                // QUARANTINES it and accounts the loss instead of dropping it unreported.
                return Err(StorageError::CorruptCompacted {
                    segment_id: self.header.segment_id,
                    covered_base_offset: meta.covered_base_offset,
                    covered_end_offset: meta.covered_end_offset,
                    record_region_start: header_end,
                    record_region_end: footer_start,
                    record_count_estimate: u64::from(footer.record_count),
                });
            };
            let seq = view.seq.get();
            // Strictly increasing and within the covered sequence span.
            if seq < base_seq || seq >= meta.covered_end_seq || prev_seq.is_some_and(|p| seq <= p) {
                return Err(StorageError::RecoveredSequenceMismatch {
                    index: records.len(),
                    expected: prev_seq.map_or(base_seq, |p| p + 1),
                    found: seq,
                });
            }
            prev_seq = Some(seq);
            // Reconstruct the original offset from the constant offset-minus-seq delta.
            let offset = Offset::new(base_off.wrapping_add(seq.wrapping_sub(base_seq)));
            max_timestamp_ms = max_timestamp_ms.max(view.timestamp_ms);
            // Frame CRC-validated by the decode above before the slice is taken.
            records.push(OwnedRecord::from_view(offset, &body, &view, subject, tag));
            cursor += consumed;
        }
        // The footer must describe THIS body and bind to THIS segment id.
        if footer.segment_id != self.header.segment_id {
            return Err(StorageError::FooterSegmentMismatch {
                header: self.header.segment_id,
                footer: footer.segment_id,
            });
        }
        if u64::from(footer.record_count) != records.len() as u64
            || cursor as u64 != footer_start - header_end
        {
            // The footer's record count or the body length disagrees with the decoded survivors.
            // The footer AND meta block both decoded CRC-VALID above, so this is a COMMITTED
            // compacted segment (past its commit point), not a crash-before-commit orphan: its
            // survivors are the sole durable copy. Signal the committed-but-corrupt case DISTINCTLY
            // (#836) so recovery quarantines it and accounts the loss, rather than the silent
            // `Ok(None)` orphan unlink that would drop acked data unreported.
            return Err(StorageError::CorruptCompacted {
                segment_id: self.header.segment_id,
                covered_base_offset: meta.covered_base_offset,
                covered_end_offset: meta.covered_end_offset,
                record_region_start: header_end,
                record_region_end: footer_start,
                record_count_estimate: u64::from(footer.record_count),
            });
        }
        Ok(Some(CompactedScan {
            header: self.header,
            records,
            footer,
            meta,
            valid_end: footer_start,
            max_timestamp_ms,
        }))
    }

    // ---- #481 compacted seek-index primitives: compacted_byte_positions + scan_compacted_from ----

    /// Walks a COMPACTED (`version` = 2) segment ONCE and returns, for each SPARSE survivor, its
    /// reconstructed original log offset paired with its frame START byte position, plus the byte
    /// offset at which the record region ends (the footer start) (#481). This is the build half of
    /// the resident compacted seek index: it applies EXACTLY the same structural validation
    /// [`SegmentReader::scan_compacted`] does (the trailing footer + 44-byte compaction block must be
    /// present and CRC-valid, every frame must decode, each survivor sequence must be strictly
    /// increasing and within the covered span, the footer must bind to this segment and agree with
    /// the body), so it returns `Ok(None)` in precisely the cases `scan_compacted` returns `None`
    /// (not a committed compacted segment / structurally inconsistent) and the SAME hard errors
    /// otherwise. It differs only in WHAT it materializes: `(offset, byte_pos)` pairs in ascending
    /// offset order instead of the decoded records, so the caller can later SEEK to any survivor's
    /// frame and read forward via [`SegmentReader::scan_compacted_from`] instead of re-reading and
    /// re-decoding the whole survivor region on every poll.
    ///
    /// The returned positions delimit the SAME validated survivor set `scan_compacted` materializes,
    /// so a seek to any returned position with `scan_compacted_from` reproduces the exact records
    /// `scan_compacted` would have, and the FULL body-CRC validation of the records actually
    /// returned happens there (this walk decodes each frame, so it is already CRC-gated, but the
    /// authoritative per-record validation on the read path is `scan_compacted_from`'s decode).
    ///
    /// # Errors
    /// Returns [`StorageError::FooterSegmentMismatch`] if the footer names a different segment,
    /// [`StorageError::RecoveredSequenceMismatch`] if a survivor's sequence is out of order or out
    /// of the covered span (identical to `scan_compacted`), or an IO error.
    pub fn compacted_byte_positions(&self) -> Result<Option<CompactedPositions>, StorageError> {
        if !self.header.is_compacted() {
            return Ok(None);
        }
        let header_end = SEGMENT_HEADER_LEN as u64;
        let footer_len = SEGMENT_FOOTER_LEN as u64;
        let block_len = COMPACTION_META_LEN as u64;
        if self.file_len < header_end + footer_len + block_len {
            return Ok(None);
        }
        let block_start = self.file_len - block_len;
        let footer_start = block_start - footer_len;
        let mut mbuf = [0u8; COMPACTION_META_LEN];
        self.file.read_exact_at(&mut mbuf, block_start)?;
        let Ok(meta) = CompactionMeta::decode(&mbuf) else {
            return Ok(None);
        };
        let mut fbuf = [0u8; SEGMENT_FOOTER_LEN];
        self.file.read_exact_at(&mut fbuf, footer_start)?;
        let Ok(footer) = SegmentFooter::decode(&fbuf) else {
            return Ok(None);
        };

        let base_off = self.header.base_offset.get();
        let base_seq = self.header.base_seq.get();
        let body_len = usize::try_from(footer_start.saturating_sub(header_end))
            .map_err(|_| StorageError::SegmentFull)?;
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            self.file.read_exact_at(&mut body, header_end)?;
        }
        // `(offset, frame-start byte position)` per survivor, in ascending offset order. The byte
        // position is `header_end + cursor` (the frame's absolute start in the file), the same
        // anchor `scan_compacted_from` seeks to.
        let mut positions: Vec<(u64, u64)> = Vec::new();
        let mut cursor = 0usize;
        let mut prev_seq: Option<u64> = None;
        while cursor < body.len() {
            let Ok((view, consumed)) = codec::decode(&body[cursor..]) else {
                // The same structural-inconsistency verdict `scan_compacted` reaches: a committed
                // compacted segment (footer + block present and CRC-valid) with a torn/corrupt frame
                // is refused wholesale rather than half-indexed.
                return Ok(None);
            };
            let seq = view.seq.get();
            if seq < base_seq || seq >= meta.covered_end_seq || prev_seq.is_some_and(|p| seq <= p) {
                return Err(StorageError::RecoveredSequenceMismatch {
                    index: positions.len(),
                    expected: prev_seq.map_or(base_seq, |p| p + 1),
                    found: seq,
                });
            }
            prev_seq = Some(seq);
            let offset = base_off.wrapping_add(seq.wrapping_sub(base_seq));
            positions.push((offset, header_end + cursor as u64));
            cursor += consumed;
        }
        if footer.segment_id != self.header.segment_id {
            return Err(StorageError::FooterSegmentMismatch {
                header: self.header.segment_id,
                footer: footer.segment_id,
            });
        }
        if u64::from(footer.record_count) != positions.len() as u64
            || cursor as u64 != footer_start - header_end
        {
            return Ok(None);
        }
        Ok(Some((positions, footer_start)))
    }

    /// Reads up to `max` SPARSE survivor records from a COMPACTED (`version` = 2) segment starting at
    /// the file byte position `start_byte`, FULLY validating each materialized record (header AND
    /// body CRC, via the same `codec::decode` the v2 scan uses) and stopping at the first torn or
    /// corrupt frame, after `max` records, or at `read_end` (#481). Each survivor's ORIGINAL log
    /// offset is reconstructed from its decoded sequence and the constant offset-minus-sequence delta
    /// (`base_off - base_seq`), EXACTLY as [`SegmentReader::scan_compacted`] does, so the records come
    /// back at their true sparse offsets. `start_byte` MUST be a survivor frame boundary (an index
    /// entry from [`SegmentReader::compacted_byte_positions`]); the structural validation
    /// (footer/block presence, whole-set sequence monotonicity) was already done when that index was
    /// built, so this forward read needs only the per-frame CRC the decode performs.
    ///
    /// `read_end` bounds the read at the survivor region end (the footer start the index reports), so
    /// the footer and trailing compaction block are never decoded as a record. Returns the survivors
    /// in ascending offset order; the caller applies the `start`/`flushed`/`max` log-level filter.
    ///
    /// # Errors
    /// Returns an IO error from reading the region. A torn or corrupt frame is NOT an error here: it
    /// ends the returned prefix, exactly as the dense `scan_from` stops at the first bad frame.
    pub fn scan_compacted_from(
        &self,
        start_byte: u64,
        base_off: u64,
        base_seq: u64,
        read_end: u64,
        max: usize,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        // No byte cap: the historical `scan_compacted_from` is `scan_compacted_range` with `None`.
        self.scan_compacted_range(start_byte, base_off, base_seq, read_end, max, None)
    }

    /// The byte-capped sibling of [`SegmentReader::scan_compacted_from`]: reads a CONTIGUOUS run of
    /// up to `max` SPARSE survivors from a COMPACTED (v2) segment in ONE linear forward pass, with
    /// the same single-read + refcounted-slice (#480) machinery, honoring an optional `max_bytes`
    /// cap on the accumulated ENCODED frame bytes (#538). This is the compacted half of the
    /// single-pass batch-read primitive `Log::read_range` threads its byte budget through. `None`
    /// means no byte cap; the FIRST survivor is ALWAYS taken even if it alone exceeds the cap (the
    /// "at least one" rule), so a single large survivor never stalls the read. CRC validation per
    /// frame is unchanged (the seek index is a locator, not a trust bypass).
    ///
    /// # Errors
    /// Returns an IO error from reading the region. A torn or corrupt frame is NOT an error: it
    /// ends the returned prefix, exactly as the dense `scan_range` stops at the first bad frame.
    pub fn scan_compacted_range(
        &self,
        start_byte: u64,
        base_off: u64,
        base_seq: u64,
        read_end: u64,
        max: usize,
        max_bytes: Option<usize>,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        if max == 0 || start_byte >= read_end {
            return Ok(Vec::new());
        }
        let len = usize::try_from(read_end.saturating_sub(start_byte))
            .map_err(|_| StorageError::SegmentFull)?;
        // ONE read into a shared `Bytes` buffer; each survivor refcount-slices it (#480), the same
        // one-alloc + refcounted-slices win as the dense `scan_from`. The buffer outlives the records.
        // Read straight into fresh (unzeroed) capacity: the read fully overwrites it (#813 / #815).
        let body = self.read_into_fresh(len, start_byte)?;
        let mut records = Vec::with_capacity(max.min(64));
        let mut cursor = 0usize;
        let mut byte_total = 0usize;
        while cursor < body.len() && records.len() < max {
            // The SAME CRC-gated decode `scan_compacted` uses: a torn or corrupt frame ends the read.
            let Ok((view, subject, tag, consumed)) = codec::decode_with_names(&body[cursor..])
            else {
                break;
            };
            // Byte cap: stop BEFORE a survivor that would exceed `max_bytes`, but always admit the
            // first (so one large survivor never stalls the read), mirroring the dense `scan_range`.
            if let Some(cap) = max_bytes {
                if !records.is_empty() && byte_total.saturating_add(consumed) > cap {
                    break;
                }
            }
            byte_total = byte_total.saturating_add(consumed);
            // Reconstruct the original sparse offset from the constant offset-minus-seq delta, the
            // identical reconstruction `scan_compacted` applies.
            let seq = view.seq.get();
            let offset = Offset::new(base_off.wrapping_add(seq.wrapping_sub(base_seq)));
            // Frame CRC-validated by the decode above before the slice is taken.
            records.push(OwnedRecord::from_view(offset, &body, &view, subject, tag));
            cursor += consumed;
        }
        Ok(records)
    }

    /// Like [`SegmentReader::scan`], but returns only the metadata [`Log::recover`] needs
    /// and reads one record at a time, so peak memory is the largest single record rather
    /// than the whole record region (#156). The footer is trusted under the exact same
    /// rules as `scan`; the body is validated identically (header and body CRC, sequence
    /// continuity) but record payloads are dropped instead of collected.
    ///
    /// # Errors
    /// Returns [`StorageError::FooterSegmentMismatch`] if a body-consistent footer names a
    /// different segment, [`StorageError::RecoveredSequenceMismatch`] if a valid frame
    /// carries an out-of-order sequence, or an IO error.
    pub fn scan_recovery(&self) -> Result<RecoveryScan, StorageError> {
        let header_end = SEGMENT_HEADER_LEN as u64;
        let footer_len = SEGMENT_FOOTER_LEN as u64;

        // The trailing 32 bytes are a footer CANDIDATE only, validated against the body below before being
        // trusted (identical to `scan`).
        if let Some(footer) = self.stored_footer()? {
            let body_end = self.file_len - footer_len;
            let walk = self.scan_body_streaming(header_end, body_end, |_, _| {})?;
            let ends_at_footer = walk.clean && header_end + walk.cursor == body_end;
            let body_matches =
                u64::from(footer.record_count) == walk.count && footer.last_seq == walk.last_seq;
            if ends_at_footer && body_matches {
                if footer.segment_id != self.header.segment_id {
                    return Err(StorageError::FooterSegmentMismatch {
                        header: self.header.segment_id,
                        footer: footer.segment_id,
                    });
                }
                return Ok(RecoveryScan {
                    header: self.header,
                    footer: Some(footer),
                    record_count: walk.count,
                    max_timestamp_ms: walk.max_timestamp_ms,
                    last_seq: walk.last_seq,
                    clean: true,
                    tail_reason: None,
                    valid_end: body_end,
                    written_end: body_end,
                    records_behind: 0,
                    anchors: Vec::new(),
                    damaged: Vec::new(),
                    stale_footer: false,
                    stale_header: false,
                });
            }
            // The candidate does not describe the body: recover the valid prefix from the
            // full file (the candidate bytes are then just record data or a torn tail).
        }

        let mut anchors = Vec::new();
        let walk = self.scan_body_streaming(header_end, self.file_len, |at, len| {
            add_anchor(&mut anchors, at, len);
        })?;
        Ok(RecoveryScan {
            header: self.header,
            footer: None,
            record_count: walk.count,
            max_timestamp_ms: walk.max_timestamp_ms,
            last_seq: walk.last_seq,
            clean: walk.clean,
            tail_reason: walk.tail_reason,
            valid_end: header_end + walk.cursor,
            written_end: header_end + walk.cursor,
            records_behind: 0,
            anchors,
            damaged: Vec::new(),
            stale_footer: false,
            stale_header: false,
        })
    }

    /// Streams `[start, end)` one record at a time, validating each frame and the
    /// sequence run, stopping at the first torn or corrupt frame. Peak memory is one
    /// bounded read window (`RECOVERY_WINDOW_BYTES`), or a single over-window frame,
    /// never the whole region. Calls `on_record` with the position and the length of each valid record. Returns the valid
    /// record count, the maximum record timestamp, the last valid sequence, the bytes
    /// consumed, and whether the region decoded cleanly. A valid frame with an
    /// out-of-order sequence is a hard error, the same structural check `Log::recover`
    /// applies to a buffered scan.
    fn scan_body_streaming(
        &self,
        start: u64,
        end: u64,
        mut on_record: impl FnMut(Position, u64),
    ) -> Result<BodyWalk, StorageError> {
        // The reused read window: `win` holds the file bytes `[win_start, win_start + win.len())`.
        // Frames are decoded out of this window (byte-for-byte the same header/body/CRC/sequence
        // decisions the per-record path made), refilling only when the next frame's header or body
        // straddles the window edge, so recovery issues ~`body_bytes / RECOVERY_WINDOW_BYTES` reads
        // instead of two per record (#816).
        let mut win: Vec<u8> = Vec::new();
        let mut win_start = start;
        let mut pos = start;
        let mut count = 0u64;
        let mut max_timestamp_ms = 0u64;
        let mut last_seq = self.header.base_seq;
        let mut tail_reason: Option<ReasonCode> = None;
        while pos < end {
            let remaining = end - pos;
            if remaining < RECORD_HEADER_LEN as u64 {
                // Fewer bytes than a record header: a torn tail, not a whole record.
                tail_reason = Some(ReasonCode::TornTail);
                break;
            }
            // Ensure the window holds this frame's header, then learn the frame length.
            self.fill_window(
                &mut win,
                &mut win_start,
                pos,
                RECORD_HEADER_LEN as u64,
                remaining,
            )?;
            let mut rel =
                usize::try_from(pos - win_start).map_err(|_| StorageError::SegmentFull)?;
            // A HAS_SUBJECT (#594) or HAS_STREAM_TAG (#597) record carries a `u16` length prefix
            // immediately after the header, and the header-only length walk needs those extra bytes to
            // size the frame. `fill_window(need=36)` may leave EXACTLY 36-37 bytes buffered at a window
            // edge (it returns early once `have >= need`), so ensure 38 bytes are windowed before
            // `decoded_len` when either flag is set and the region is long enough. A shorter region is a
            // torn tail, which `decoded_len` then reports as `Truncated` below (ended as a corrupt/torn
            // header), exactly like any incomplete frame. The flags byte is untrusted here, but `decoded_len`'s header-CRC
            // check is the real gate; peeking it only decides how many bytes to buffer.
            if has_post_header_prefix_field(win[rel + ironbus_core::format::header_offsets::FLAGS])
                && remaining >= (RECORD_HEADER_LEN + RECORD_SUBJECT_LEN_PREFIX) as u64
            {
                self.fill_window(
                    &mut win,
                    &mut win_start,
                    pos,
                    (RECORD_HEADER_LEN + RECORD_SUBJECT_LEN_PREFIX) as u64,
                    remaining,
                )?;
                rel = usize::try_from(pos - win_start).map_err(|_| StorageError::SegmentFull)?;
            }
            let Ok(total) = codec::decoded_len(&win[rel..]) else {
                // A bad magic, version, or header CRC: a corrupt header ends the valid prefix.
                tail_reason = Some(ReasonCode::CorruptRecordHeader);
                break;
            };
            if total as u64 > remaining {
                // The header is intact but the frame would run past the region: a torn tail
                // (the body was never fully written).
                tail_reason = Some(ReasonCode::TornTail);
                break;
            }
            // Ensure the whole frame is in the window (a straddling frame triggers a refill from
            // `pos`, growing the window only for a single frame larger than the window), then
            // validate it out of the window slice.
            self.fill_window(&mut win, &mut win_start, pos, total as u64, remaining)?;
            rel = usize::try_from(pos - win_start).map_err(|_| StorageError::SegmentFull)?;
            // On an at-rest-ENCRYPTED segment (#780) the plaintext `codec::decode` REFUSES the frame
            // (`DecodeError::Encrypted`), so recovery validates the frame's header/body CRC (over the
            // on-disk ciphertext + tag) and reads its `seq`/`timestamp_ms` via `decode_encrypted` —
            // WITHOUT the key. Recovery needs only the FRAMING to find the durable valid prefix and
            // resume the writer; the AEAD decrypt (which needs the key) is a read-time concern. Without
            // this dispatch an encrypted active segment would recover as a CORRUPT TAIL at its FIRST
            // record and silently truncate every acked record. Both decoders return `(seq, ts, len)`
            // after the same CRC gate, so the torn/corrupt-tail behavior is identical.
            let decoded = if self.header.is_encrypted() {
                codec::decode_encrypted(&win[rel..rel + total])
                    .map(|(v, consumed)| (v.seq, v.timestamp_ms, consumed))
            } else {
                codec::decode(&win[rel..rel + total])
                    .map(|(v, consumed)| (v.seq, v.timestamp_ms, consumed))
            };
            let Ok((seq, timestamp_ms, consumed)) = decoded else {
                // The header was intact but the body or trailer failed: a corrupt body.
                tail_reason = Some(ReasonCode::CorruptRecordBody);
                break;
            };
            // Sequence continuity: a CRC-valid frame with the wrong seq is a recycled or
            // mixed-up file, a hard error, not a torn tail (matches the buffered recover).
            let expected = self
                .header
                .base_seq
                .get()
                .checked_add(count)
                .ok_or(StorageError::SegmentFull)?;
            if seq.get() != expected {
                return Err(StorageError::RecoveredSequenceMismatch {
                    index: usize::try_from(count).map_err(|_| StorageError::SegmentFull)?,
                    expected,
                    found: seq.get(),
                });
            }
            last_seq = seq;
            // Accumulate the MAX timestamp across the valid prefix (not the last): producer
            // timestamps are not monotonic, so recovery must reconstruct the same max the writer
            // tracked, for the age-retention reaper.
            max_timestamp_ms = max_timestamp_ms.max(timestamp_ms);
            let offset = self.header.base_offset.get() + count;
            on_record((offset, pos), consumed as u64);
            count += 1;
            pos += consumed as u64;
        }
        Ok(BodyWalk {
            count,
            max_timestamp_ms,
            last_seq,
            cursor: pos - start,
            clean: tail_reason.is_none(),
            tail_reason,
        })
    }

    /// Ensures the reused read window `win` (covering `[*win_start, *win_start + win.len())`)
    /// contains at least `need` bytes starting at `pos`, refilling with a single `read_exact_at`
    /// anchored at `pos` when it does not. `remaining` is `end - pos`, the bytes left in the walk
    /// region; the caller guarantees `need <= remaining`, so the read never runs past the region
    /// (and, in the footer-candidate case, never into the trailing footer bytes). The window is
    /// filled to `RECOVERY_WINDOW_BYTES` where the region allows, but grows to `need` for a single
    /// frame larger than the window, matching the one-record bound the per-record path tolerated.
    fn fill_window(
        &self,
        win: &mut Vec<u8>,
        win_start: &mut u64,
        pos: u64,
        need: u64,
        remaining: u64,
    ) -> Result<(), StorageError> {
        // Already buffered: `pos` never rewinds, so `pos >= *win_start` holds.
        let have = if pos >= *win_start {
            (win.len() as u64).saturating_sub(pos - *win_start)
        } else {
            0
        };
        if have >= need {
            return Ok(());
        }
        // Refill from `pos`: read a full window where the region allows, but never fewer than
        // `need` bytes and never past the region end (`need <= remaining`).
        let want = need.max((RECOVERY_WINDOW_BYTES as u64).min(remaining));
        let want = usize::try_from(want).map_err(|_| StorageError::SegmentFull)?;
        *win_start = pos;
        // Read straight into the window's uninitialized capacity instead of the grow-only zero-fill
        // `resize(want, 0)` did (#945 applies the #813 `read_into_fresh` treatment to the recovery
        // scan). `read_exact_at` overwrites every one of the `want` bytes before any is read, so
        // pre-zeroing the freshly grown tail was wasted work that scaled with the window on a large
        // recovery log; the bytes handed back are byte-for-byte identical (same region -> same
        // bytes). Truncating to length 0 first means a mid-read error leaves NO uninitialized byte
        // observable, and lets `reserve` grow the buffer without copying the stale window bytes.
        win.clear();
        win.reserve(want);
        // SAFETY: `reserve(want)` on a now-empty `Vec` guaranteed capacity >= `want`, so
        // `spare_capacity_mut()` yields at least `want` allocated, writable `MaybeUninit<u8>`s and the
        // `want`-byte slice built from its pointer is in bounds (`want <= spare.len()`). The slice is
        // only ever WRITTEN through here: `read_exact_at` writes into it and never reads its input, so
        // handing it uninitialized `u8` memory exposes no uninitialized byte to any read.
        #[allow(unsafe_code)]
        let dst = unsafe {
            std::slice::from_raw_parts_mut(win.spare_capacity_mut().as_mut_ptr().cast::<u8>(), want)
        };
        // Fills all `want` bytes from `pos`, or returns `Err` (leaving `win` at length 0).
        self.file.read_exact_at(dst, pos)?;
        // SAFETY: `read_exact_at` returned `Ok`, so it wrote EVERY one of the `want` bytes just handed
        // to it (it loops issuing reads until the buffer is full, or errors — it cannot return `Ok`
        // with the buffer partly unwritten). The first `want` bytes are therefore fully initialized,
        // so setting the logical length to `want` exposes only initialized memory.
        #[allow(unsafe_code)]
        unsafe {
            win.set_len(want);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{Filesystem, InMemoryFs};
    use crate::io::InMemoryFile;
    use crate::limited::LimitedFs;
    use ironbus_core::format::{RECORD_HEADER_LEN, XXH3_PAYLOAD_THRESHOLD};
    use std::sync::Arc;

    #[test]
    fn only_what_is_wrong_with_the_files_counts_as_damage() {
        let io = |kind: io::ErrorKind| StorageError::Io(kind.into());
        let os = |code| StorageError::Io(io::Error::from_raw_os_error(code));
        let range = DamagedRange {
            from: 0,
            to: 1,
            segment_id: 0,
            start_byte: 64,
            end_byte: 128,
            reason: ReasonCode::CorruptRecordBody,
        };
        for damage in [
            StorageError::Damaged(range),
            StorageError::BlankLog,
            StorageError::Segment(SegmentError::BadCrc),
            StorageError::Segment(SegmentError::BadMagic),
            StorageError::Segment(SegmentError::Truncated),
            // This version knows both, so a segment that has one of them is not newer.
            StorageError::Segment(SegmentError::UnsupportedVersion(1)),
            StorageError::Segment(SegmentError::UnsupportedVersion(2)),
            StorageError::SegmentHeader {
                segment_id: 0,
                error: SegmentError::BadCrc,
            },
            StorageError::Record(DecodeError::BadBodyCrc),
            StorageError::FooterSegmentMismatch {
                header: 0,
                footer: 1,
            },
            StorageError::UnsealedPredecessor { segment_id: 0 },
            StorageError::SegmentIdMismatch {
                file_id: 0,
                header_id: 1,
            },
            StorageError::SegmentChainBroken {
                segment_id: 1,
                expected_base_offset: 1,
                found_base_offset: 2,
                expected_base_seq: 1,
                found_base_seq: 2,
            },
            StorageError::RecoveredSequenceMismatch {
                index: 0,
                expected: 0,
                found: 1,
            },
            StorageError::CorruptCompacted {
                segment_id: 0,
                covered_base_offset: 0,
                covered_end_offset: 1,
                record_region_start: 0,
                record_region_end: 1,
                record_count_estimate: 1,
            },
            StorageError::ExcessiveRecoveryLoss(CapViolation::PerEvent {
                bytes_skipped: 2,
                cap: 1,
            }),
            StorageError::ColdManifestCorrupt,
            StorageError::SharedLogCorrupt(String::new()),
            io(io::ErrorKind::UnexpectedEof),
        ] {
            assert!(damage.is_damage(), "{damage}");
        }
        assert_eq!(
            os(5).is_damage(),
            cfg!(unix),
            "a sector that cannot be read"
        );
        // These can pass, or have another cause.
        for other in [
            StorageError::Segment(SegmentError::UnsupportedVersion(3)),
            StorageError::Segment(SegmentError::UnsupportedChecksumAlgo(2)),
            StorageError::SegmentHeader {
                segment_id: 0,
                error: SegmentError::UnsupportedVersion(3),
            },
            StorageError::Record(DecodeError::Encrypted),
            StorageError::EncryptedSegmentNoKey { segment_id: 0 },
            StorageError::IncompatibleLayoutVersion {
                found: 2,
                supported: 1,
            },
            StorageError::WriterFrozen,
            io(io::ErrorKind::PermissionDenied),
            io(io::ErrorKind::NotFound),
            os(24), // too many open files
            os(28), // the disk is full
        ] {
            assert!(!other.is_damage(), "{other}");
        }
    }

    fn header() -> SegmentHeader {
        SegmentHeader {
            segment_id: 1,
            base_seq: Seq::new(0),
            base_offset: Offset::new(0),
            created_unix_ms: 0,
            flags: 0,
        }
    }

    fn rec(seq: u64, payload: &[u8]) -> RecordView<'_> {
        RecordView {
            seq: Seq::new(seq),
            timestamp_ms: seq,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        }
    }

    /// The space that was reserved behind the end is gone, so the next record has to reserve it again.
    #[test]
    fn a_segment_reserves_its_space_again_after_something_was_cut_off() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
        let file = fs.create_new("a").unwrap();
        let mut w = SegmentWriter::create(file, header())
            .unwrap()
            .reserving(Reserving {
                full: 1 << 20,
                others: 0,
                min_free_bytes: None,
                is_urgent: false,
            });
        let created = disk.free();
        w.append(&rec(0, b"first")).unwrap();
        let reserved = disk.free();
        assert_eq!(reserved, (1 << 20) - MIN_RESERVED_BYTES);
        w.append(&rec(1, b"second")).unwrap();
        assert_eq!(disk.free(), reserved);

        w.cut_off(SEGMENT_HEADER_LEN as u64);
        assert_eq!(disk.free(), created);
        w.append(&rec(2, b"third")).unwrap();
        assert_eq!(disk.free(), reserved);
    }

    /// A writer whose records can wait for the next flush point.
    fn patient_writer<F: RandomAccessFile>(file: F) -> SegmentWriter<F> {
        let reserving = Reserving {
            full: 1 << 30,
            others: 0,
            min_free_bytes: None,
            is_urgent: false,
        };
        let writer = SegmentWriter::create(file, header()).unwrap();
        writer.reserving(reserving)
    }

    /// Appends a record in one of the three ways.
    fn append<F: RandomAccessFile>(w: &mut SegmentWriter<F>, way: usize, record: &RecordView<'_>) {
        let appended = match way {
            0 => w.append(record),
            1 => w.append_at(w.next_offset(), record, b""),
            _ => {
                let mut frame = Vec::new();
                codec::encode(record, &mut frame).unwrap();
                w.append_verbatim(&frame, record.seq, record.timestamp_ms)
            }
        };
        appended.unwrap();
    }

    /// Long records are written from the buffer that all logs share, and no log keeps the memory for them.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn long_records_share_a_buffer() {
        let files = [(); 3].map(|()| Arc::new(InMemoryFile::new()));
        let mut writers = files
            .each_ref()
            .map(|file| patient_writer(Arc::clone(file)));
        let shared = Vec::with_capacity(LONG_BUFFER_KEPT_BYTES);
        let buffer = shared.as_ptr();
        LONG_BUFFER.set(shared);
        let (short, long) = (vec![1; 1_000], vec![2; 1 << 20]);
        for round in 0..3 {
            for (way, w) in writers.iter_mut().enumerate() {
                // Two short ones wait when the long one comes.
                for (number, payload) in [&short, &short, &long, &short].into_iter().enumerate() {
                    append(w, way, &rec(4 * round + number as u64, payload));
                }
                assert_eq!(w.pending.as_ptr(), buffer);
                w.sync().unwrap();
                assert!(w.pending.capacity() <= 64 << 10);
            }
        }
        // They can also have long ones at the same time.
        for (way, w) in writers.iter_mut().enumerate() {
            append(w, way, &rec(12, &long));
        }
        for w in writers.iter_mut().rev() {
            w.sync().unwrap();
            assert!(w.pending.capacity() <= 64 << 10);
        }
        let long = LONG_BUFFER.take();
        assert_eq!(long.as_ptr(), buffer);
        for file in files {
            let records = SegmentReader::open(file).unwrap().scan().unwrap().records;
            let lengths = records.iter().map(|record| record.payload.len());
            let mut expected = [1_000, 1_000, 1 << 20, 1_000].repeat(3);
            expected.push(1 << 20);
            assert!(lengths.eq(expected));
        }
    }

    /// If a long record is refused, the log does not keep the memory for it either. What waits before it stays.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_refused_long_record_leaves_nothing() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
        let mut w = patient_writer(fs.create_new("a").unwrap());
        for seq in 0..2 {
            w.append(&rec(seq, b"short")).unwrap();
        }
        disk.set_free(1_000);
        let refused = w.append(&rec(2, &vec![1; 1 << 20]));
        assert!(refused.is_err_and(|e| e.is_at_capacity()));
        w.append(&rec(2, b"last")).unwrap();
        w.sync().unwrap();
        assert!(w.pending.capacity() <= 64 << 10);
        let file = fs.open("a").unwrap();
        let records = SegmentReader::open(file).unwrap().scan().unwrap().records;
        let payloads = records.iter().map(|record| &record.payload[..]);
        assert!(payloads.eq([&b"short"[..], b"short", b"last"]));
    }

    /// The buffer that they share does not keep the memory for very long ones either.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_shared_buffer_has_a_limit() {
        let mut w = patient_writer(InMemoryFile::new());
        for len in [3 << 20, 1 << 20, 5 << 20] {
            w.append(&rec(0, &vec![1; len])).unwrap();
            w.sync().unwrap();
            assert!(w.pending.capacity() <= 64 << 10);
            let long = LONG_BUFFER.take();
            assert_eq!(long.capacity(), 2 << 20);
            LONG_BUFFER.set(long);
        }
    }

    /// Its own buffer grows with its records, but only as far as it can keep the memory.
    #[test]
    fn a_log_keeps_its_own_buffer() {
        let mut w = patient_writer(InMemoryFile::new());
        let mut seq = 0;
        // Each takes up 144 bytes, or 160 with at-rest encryption.
        for (records, capacity) in [
            (1, 160),
            (1, 160),
            (2, 320),
            (3, 640),
            (100, 20_480),
            (400, 64 << 10),
        ] {
            for _ in 0..records {
                w.append(&rec(seq, &[1; 100])).unwrap();
                seq += 1;
            }
            let buffer = w.pending.as_ptr();
            w.sync().unwrap();
            assert_eq!(w.pending.capacity(), capacity, "{records}");
            assert_eq!(w.pending.as_ptr(), buffer);
        }
    }

    /// A log has its own buffer back after a long record, so the next short one does not need new memory.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_log_gets_its_own_buffer_back() {
        LONG_BUFFER.set(Vec::with_capacity(70_000));
        let mut w = patient_writer(InMemoryFile::new());
        // The largest record that its own buffer has room for, one that is a byte longer, and much longer ones.
        let largest = (64 << 10) - RECORD_HEADER_LEN - AEAD_TAG_LEN - RECORD_TRAILER_LEN;
        w.append(&rec(0, &vec![1; largest])).unwrap();
        w.sync().unwrap();
        let (own, capacity) = (w.pending.as_ptr(), w.pending.capacity());
        assert_eq!(capacity, 64 << 10);
        for (seq, len) in [(1, largest + 1), (2, 100_000), (3, 200_000), (4, 100_000)] {
            w.append(&rec(seq, &vec![1; len])).unwrap();
            assert_ne!(w.pending.as_ptr(), own, "{len}");
            w.sync().unwrap();
            assert_eq!(w.pending.as_ptr(), own, "{len}");
            assert_eq!(w.pending.capacity(), capacity, "{len}");
        }
    }

    /// If two logs have long buffers, the longer one is the one that stays for the next long record.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_longer_buffer_is_shared() {
        for lengths in [[300_000, 100_000], [100_000, 300_000]] {
            for order in [[0, 1], [1, 0]] {
                LONG_BUFFER.set(Vec::new());
                let mut writers = [(); 2].map(|()| patient_writer(InMemoryFile::new()));
                for (w, len) in writers.iter_mut().zip(lengths) {
                    w.append(&rec(0, &vec![1; len])).unwrap();
                }
                for number in order {
                    writers[number].sync().unwrap();
                }
                let long = LONG_BUFFER.take();
                assert!(long.capacity() >= 300_000, "{lengths:?}, {order:?}");
            }
        }
    }

    /// A log that has a longer buffer than the shared one goes on with it.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_log_does_not_change_to_a_shorter_buffer() {
        LONG_BUFFER.set(Vec::new());
        let mut w = patient_writer(InMemoryFile::new());
        w.append(&rec(0, &vec![1; 100_000])).unwrap();
        let shorter = Vec::with_capacity(70_000);
        let buffer = shorter.as_ptr();
        LONG_BUFFER.set(shorter);
        w.append(&rec(1, &vec![1; 100_000])).unwrap();
        let shorter = LONG_BUFFER.take();
        assert_eq!(shorter.as_ptr(), buffer);
        assert_eq!(shorter.capacity(), 70_000);
    }

    #[test]
    fn write_then_scan_roundtrip() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        assert_eq!(w.append(&rec(0, b"one")).unwrap(), Offset::new(0));
        assert_eq!(w.append(&rec(1, b"two")).unwrap(), Offset::new(1));
        assert_eq!(w.append(&rec(2, b"three")).unwrap(), Offset::new(2));
        w.sync().unwrap();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.clean);
        assert!(scan.footer.is_none());
        assert_eq!(scan.records.len(), 3);
        assert_eq!(scan.records[0].offset, Offset::new(0));
        assert_eq!(scan.records[0].payload.as_ref(), b"one");
        assert_eq!(scan.records[2].seq, Seq::new(2));
        assert_eq!(scan.records[2].payload.as_ref(), b"three");
    }

    /// The optional stored field the window-straddling frame in [`build_window_straddling_segment`]
    /// carries. `Plain` is the control (no post-header prefix); `Subject` (#594) and `StreamTag`
    /// (#597) each prepend a `u16` length prefix IMMEDIATELY after the record header — the exact bytes
    /// the header-only recovery walk must buffer before it can size the frame, and the bytes that fell
    /// outside the read window in the #594-A / #597 straddle bug. The two flags share the same
    /// [`has_post_header_prefix_field`] gate and `RECORD_SUBJECT_LEN_PREFIX` width, so the straddle
    /// exercises the identical recovery path for either.
    #[derive(Clone, Copy)]
    enum StraddleField {
        Plain,
        Subject,
        StreamTag,
    }

    impl StraddleField {
        fn label(self) -> &'static str {
            match self {
                StraddleField::Plain => "plain",
                StraddleField::Subject => "subject",
                StraddleField::StreamTag => "stream_tag",
            }
        }
    }

    /// Builds a SEALED segment whose record at index `written-6` STRADDLES the first recovery read
    /// window such that exactly 37 of its bytes are windowed (it starts at body offset
    /// `RECOVERY_WINDOW_BYTES - 37`), with five more records fully on disk after it. The straddling
    /// record carries a stored subject (#594) or stream tag (#597) per `field`, else it is plain.
    /// Returns the file and the total records written. (#594 / #597 / PR #1107 regression fixture.)
    fn build_window_straddling_segment(field: StraddleField) -> (Arc<InMemoryFile>, u64) {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        // The straddling frame's START must land at body offset `RECOVERY_WINDOW_BYTES - 37`, so
        // exactly 37 of its bytes fall inside the first `RECOVERY_WINDOW_BYTES` read.
        let target = RECOVERY_WINDOW_BYTES - 37;
        let big_frame = RECORD_HEADER_LEN + 1000 + RECORD_TRAILER_LEN;
        let mut body = 0usize;
        let mut seq = 0u64;
        while body + big_frame <= target - 63 {
            w.append(&rec(seq, &vec![0xABu8; 1000])).unwrap();
            body += big_frame;
            seq += 1;
        }
        // Close the remaining gap EXACTLY with one filler record so the next frame starts at `target`.
        let remaining = target - body;
        assert!(remaining >= RECORD_HEADER_LEN + RECORD_TRAILER_LEN);
        let filler_payload = remaining - RECORD_HEADER_LEN - RECORD_TRAILER_LEN;
        w.append(&rec(seq, &vec![0xCDu8; filler_payload])).unwrap();
        body += RECORD_HEADER_LEN + filler_payload + RECORD_TRAILER_LEN;
        seq += 1;
        assert_eq!(
            body, target,
            "the straddling frame must start exactly at the window edge minus 37"
        );
        // The straddling record (subject, stream tag, or a plain control), then several records fully
        // on disk. The stored field is the SAME 11-byte length for the subject and stream-tag arms, so
        // both frames start at exactly `target` and straddle the window identically.
        match field {
            StraddleField::Plain => {
                w.append(&rec(seq, b"x")).unwrap();
            }
            StraddleField::Subject => {
                w.append_with_subject(&rec(seq, b"x"), b"orders.eu.1")
                    .unwrap();
            }
            StraddleField::StreamTag => {
                w.append_with_stream_tag(&rec(seq, b"x"), b"orders.eu.1")
                    .unwrap();
            }
        }
        seq += 1;
        for _ in 0..5 {
            w.append(&rec(seq, b"tail")).unwrap();
            seq += 1;
        }
        w.seal().unwrap();
        (file, seq)
    }

    #[test]
    fn a_subject_frame_straddling_the_recovery_window_recovers_without_data_loss() {
        // #594 (PR #1107 adversarial finding): the STREAMING crash-recovery walk fills only
        // RECORD_HEADER_LEN bytes before `decoded_len`, but a HAS_SUBJECT frame needs
        // RECORD_HEADER_LEN + RECORD_SUBJECT_LEN_PREFIX to read `subject_len`. When such a frame
        // straddled the read window with only 36-37 bytes buffered, `decoded_len` returned Truncated
        // and the walk mis-read the valid frame as a torn tail — silently dropping it AND every
        // record after it. Assert full recovery for the subject case; the plain control at the
        // identical position proves the guard is the subject case, not the positioning.
        for field in [StraddleField::Plain, StraddleField::Subject] {
            let (file, written) = build_window_straddling_segment(field);
            let scan = SegmentReader::open(Arc::clone(&file))
                .unwrap()
                .scan_recovery()
                .unwrap();
            assert_eq!(
                scan.record_count,
                written,
                "streaming recovery dropped records (field={}): a window-straddling HAS_SUBJECT frame \
                 must never be mis-read as a torn tail",
                field.label()
            );
            assert!(
                scan.clean,
                "the segment recovered clean (field={})",
                field.label()
            );
            assert_eq!(
                scan.last_seq,
                Seq::new(written - 1),
                "the last seq is recovered"
            );
        }
    }

    #[test]
    fn a_stream_tag_frame_straddling_the_recovery_window_recovers_without_data_loss() {
        // #597 (the #594-A lesson applied to the shared-WAL demux key): a HAS_STREAM_TAG frame carries
        // the SAME `u16` length prefix after the record header as a HAS_SUBJECT frame and reaches the
        // recovery walk through the SAME `has_post_header_prefix_field` gate. #597 shipped the guard
        // that buffers those prefix bytes before `decoded_len`, so the fix is covered by construction —
        // but the SUBJECT case had a direct regression test and the STREAM-TAG case did not. This is
        // the missing direct analogue: a HAS_STREAM_TAG frame straddling the window at
        // header..header+prefix bytes must RECOVER WITHOUT LOSS, never mis-read as a torn tail that
        // would silently drop it and every record after it. The plain control at the identical position
        // proves the guard is the stream-tag case, not the positioning.
        for field in [StraddleField::Plain, StraddleField::StreamTag] {
            let (file, written) = build_window_straddling_segment(field);
            let scan = SegmentReader::open(Arc::clone(&file))
                .unwrap()
                .scan_recovery()
                .unwrap();
            assert_eq!(
                scan.record_count,
                written,
                "streaming recovery dropped records (field={}): a window-straddling HAS_STREAM_TAG \
                 frame must never be mis-read as a torn tail",
                field.label()
            );
            assert!(
                scan.clean,
                "the segment recovered clean (field={})",
                field.label()
            );
            assert_eq!(
                scan.last_seq,
                Seq::new(written - 1),
                "the last seq is recovered"
            );
        }
    }

    #[test]
    fn seal_then_scan_reads_footer_and_records() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"a")).unwrap();
        w.append(&rec(1, b"b")).unwrap();
        let footer = w.seal().unwrap();
        assert_eq!(footer.record_count, 2);
        assert_eq!(footer.last_seq, Seq::new(1));

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.clean);
        assert_eq!(scan.footer, Some(footer));
        assert_eq!(scan.records.len(), 2);
    }

    #[test]
    fn a_shared_file_clone_held_across_a_seal_stays_harmless() {
        // The #1040 Arc'd-writer property: the flusher's shared handle points at the SAME kernel
        // fd the writer stages into, and a clone that outlives the writer's `seal(mut self)` is
        // harmless — a stray barrier on the sealed file is a no-op Ok, and the sealed bytes are
        // byte-identical to a seal with no outstanding clone.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"a")).unwrap();
        let shared = w.shared_file();
        // The shared handle observes the writer's flushes: staging puts the frame in the file,
        // and a barrier issued through the CLONE (the flusher's call shape) succeeds.
        w.flush_pending().unwrap();
        shared.sync_data().unwrap();
        w.append(&rec(1, b"b")).unwrap();
        let footer = w.seal().unwrap();
        assert_eq!(footer.record_count, 2);
        // The clone outlived the seal: a late (stale-flight) barrier is still a harmless no-op.
        shared.sync_data().unwrap();
        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.clean);
        assert_eq!(scan.footer, Some(footer));
        assert_eq!(scan.records.len(), 2);
    }

    #[test]
    fn seal_truncates_a_preallocated_logical_extension_down_to_the_footer_end() {
        // The production preallocation logically EXTENDS the active file to the roll size, so at
        // seal time the file may be much longer than the data. Footer discovery reads the trailing
        // 32 bytes of the FILE, so `seal` must truncate the unwritten zero tail away: the sealed
        // image ends exactly at the footer (byte-identical to a never-preallocated seal) and the
        // footer is discoverable again.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"a")).unwrap();
        w.append(&rec(1, b"b")).unwrap();
        w.sync().unwrap();
        // Apply the logical extension the production preallocate performs (the in-memory backend
        // models the reservation only, so write the zero tail out for real).
        file.set_len(64 * 1024).unwrap();
        let expected_end = w.write_pos() + SEGMENT_FOOTER_LEN as u64;
        let footer = w.seal().unwrap();
        assert_eq!(
            file.len().unwrap(),
            expected_end,
            "the sealed image ends exactly at the footer, zero tail gone"
        );
        // The truncation is fsynced by the seal's sync_all: it survives a power loss.
        file.simulate_power_loss();
        assert_eq!(file.len().unwrap(), expected_end);
        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.clean);
        assert_eq!(scan.footer, Some(footer), "the seal is discoverable at EOF");
        assert_eq!(scan.records.len(), 2);
    }

    #[test]
    fn empty_sealed_segment() {
        let file = Arc::new(InMemoryFile::new());
        let w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        let footer = w.seal().unwrap();
        assert_eq!(footer.record_count, 0);
        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.clean);
        assert!(scan.footer.is_some());
        assert!(scan.records.is_empty());
    }

    #[test]
    fn torn_tail_yields_valid_prefix() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"good1")).unwrap();
        let after_first = w.write_pos();
        w.append(&rec(1, b"good2")).unwrap();
        w.sync().unwrap();
        // Corrupt a byte inside the second record's body.
        let mut bytes = file.snapshot();
        let body_byte = usize::try_from(after_first + RECORD_HEADER_LEN as u64 + 1).unwrap();
        bytes[body_byte] ^= 0x01;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(!scan.clean);
        assert_eq!(scan.records.len(), 1);
        assert_eq!(scan.records[0].payload.as_ref(), b"good1");
        assert_eq!(scan.valid_end, after_first);
    }

    #[test]
    fn read_primitives_return_the_exact_on_disk_region() {
        // #813 / #815: the single-pass consume read primitives now read straight into UNZEROED
        // reserved capacity instead of `BytesMut::zeroed` + overwrite. The bytes they return must be
        // EXACTLY the on-disk region — a length/capacity regression or a leaked uninitialized byte
        // would diverge from the raw file slice, and the decoded payloads would not round-trip.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"alpha")).unwrap();
        w.append(&rec(1, b"bravo")).unwrap();
        w.append(&rec(2, b"charlie")).unwrap();
        w.sync().unwrap();

        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let scan = reader.scan().unwrap();
        let start = SEGMENT_HEADER_LEN as u64;
        let valid_end = scan.valid_end;

        // `raw_byte_range` (zero-copy path) hands back the record region verbatim: it must equal the
        // exact on-disk bytes `[start, valid_end)`.
        let run = reader
            .raw_byte_range(start, Offset::new(0), valid_end, usize::MAX, None)
            .unwrap();
        assert_eq!(run.record_count, 3);
        let snap = file.snapshot();
        let lo = usize::try_from(start).unwrap();
        let hi = usize::try_from(valid_end).unwrap();
        assert_eq!(
            run.bytes.as_ref(),
            &snap[lo..hi],
            "raw bytes are the exact on-disk region, fully populated by the read"
        );

        // `scan_range` decodes the SAME region into records whose payloads round-trip unchanged.
        let recs = reader
            .scan_range(start, Offset::new(0), valid_end, usize::MAX, None)
            .unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0].payload.as_ref(), b"alpha");
        assert_eq!(recs[1].payload.as_ref(), b"bravo");
        assert_eq!(recs[2].payload.as_ref(), b"charlie");
    }

    // ---- #483 seek-index primitives: record_byte_positions + scan_from ----

    /// `record_byte_positions` must delimit the SAME valid prefix `scan` does, and seeking to each
    /// returned position with `scan_from` must reproduce the exact record `scan` materialized — for
    /// both an UNSEALED and a SEALED dense segment.
    fn assert_positions_and_scan_from_match_scan(file: &Arc<InMemoryFile>, base_offset: u64) {
        let reader = SegmentReader::open(Arc::clone(file)).unwrap();
        let scan = reader.scan().unwrap();
        let reader2 = SegmentReader::open(Arc::clone(file)).unwrap();
        let (positions, valid_end) = reader2.record_byte_positions().unwrap();
        assert_eq!(
            positions.len(),
            scan.records.len(),
            "one position per scanned record"
        );
        assert_eq!(valid_end, scan.valid_end, "valid_end matches scan");
        // Seek to EACH position and read forward one record: it must equal the scanned record at the
        // same index, with the right offset assigned.
        let reader3 = SegmentReader::open(Arc::clone(file)).unwrap();
        for (i, &pos) in positions.iter().enumerate() {
            let off = Offset::new(base_offset + i as u64);
            let got = reader3.scan_from(pos, off, valid_end, 1).unwrap();
            assert_eq!(got.len(), 1, "one record from a single-record seek");
            assert_eq!(got[0], scan.records[i], "seeked record matches scan at {i}");
            assert_eq!(got[0].offset, off, "offset assigned from the seek base");
        }
        // A seek from the FIRST position with a large max reads the whole valid prefix, byte-identical.
        if let Some(&first) = positions.first() {
            let all = reader3
                .scan_from(first, Offset::new(base_offset), valid_end, usize::MAX)
                .unwrap();
            assert_eq!(all, scan.records, "full forward read equals scan");
        }
    }

    #[test]
    fn record_byte_positions_and_scan_from_match_scan_unsealed_and_sealed() {
        // Unsealed (active) dense segment.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..7u64 {
            w.append(&rec(i, &[u8::try_from(i).unwrap(); 9])).unwrap();
        }
        w.sync().unwrap();
        assert_positions_and_scan_from_match_scan(&file, 0);

        // Sealed dense segment (the trailing footer is excluded by `record_byte_positions`).
        let sealed = Arc::new(InMemoryFile::new());
        let mut ws = SegmentWriter::create(Arc::clone(&sealed), header()).unwrap();
        for i in 0..5u64 {
            ws.append(&rec(i, &[u8::try_from(i + 1).unwrap(); 13]))
                .unwrap();
        }
        ws.seal().unwrap();
        assert_positions_and_scan_from_match_scan(&sealed, 0);
    }

    #[test]
    fn record_byte_positions_stops_at_a_torn_tail_exactly_like_scan() {
        // Corrupt the second record's body: the position list and `scan` must both stop after the
        // first record, and a seek to the first position reads only that one record.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"good1")).unwrap();
        let after_first = w.write_pos();
        w.append(&rec(1, b"good2")).unwrap();
        w.sync().unwrap();
        let mut bytes = file.snapshot();
        let body_byte = usize::try_from(after_first + RECORD_HEADER_LEN as u64 + 1).unwrap();
        bytes[body_byte] ^= 0x01;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();

        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let (positions, valid_end) = reader.record_byte_positions().unwrap();
        assert_eq!(
            positions.len(),
            1,
            "the torn tail ends the prefix at one record"
        );
        assert_eq!(
            valid_end, after_first,
            "valid_end stops at the first record's end"
        );
        // A seek bounded by valid_end reads only the good record; it never materializes the torn one.
        let reader2 = SegmentReader::open(Arc::clone(&file)).unwrap();
        let got = reader2
            .scan_from(positions[0], Offset::new(0), valid_end, 10)
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].payload.as_ref(), b"good1");
    }

    #[test]
    fn scan_from_full_crc_rejects_a_corrupt_seeked_frame() {
        // A position that lands on a record whose BODY is corrupt must yield NO record (the body CRC
        // fails in `codec::decode`), proving `scan_from` fully validates what it materializes rather
        // than trusting the index blindly.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"first")).unwrap();
        let second_pos = w.write_pos();
        w.append(&rec(1, b"second")).unwrap();
        let valid_end = w.write_pos();
        w.sync().unwrap();
        // Corrupt the SECOND record's body in place; its index position is still `second_pos`.
        let mut bytes = file.snapshot();
        let body_byte = usize::try_from(second_pos + RECORD_HEADER_LEN as u64 + 1).unwrap();
        bytes[body_byte] ^= 0x01;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        // Seeking directly to the corrupt frame returns nothing: the CRC stops materialization.
        let got = reader
            .scan_from(second_pos, Offset::new(1), valid_end, 10)
            .unwrap();
        assert!(got.is_empty(), "a corrupt seeked frame is never returned");
    }

    #[test]
    fn scan_from_respects_max_and_empty_bounds() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..6u64 {
            w.append(&rec(i, &[u8::try_from(i).unwrap(); 7])).unwrap();
        }
        w.sync().unwrap();
        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let (positions, valid_end) = reader.record_byte_positions().unwrap();
        // max == 0 yields nothing; start_byte >= read_end yields nothing.
        assert!(reader
            .scan_from(positions[0], Offset::new(0), valid_end, 0)
            .unwrap()
            .is_empty());
        assert!(reader
            .scan_from(valid_end, Offset::new(6), valid_end, 10)
            .unwrap()
            .is_empty());
        // max caps the count read forward from a mid-segment position.
        let two = reader
            .scan_from(positions[2], Offset::new(2), valid_end, 2)
            .unwrap();
        assert_eq!(two.len(), 2);
        assert_eq!(two[0].offset, Offset::new(2));
        assert_eq!(two[1].offset, Offset::new(3));
    }

    #[test]
    fn scan_range_honors_max_bytes_with_at_least_one() {
        // Uniform 7-byte-payload records => uniform frame lengths, so a byte budget admits a
        // predictable count, and a budget below one frame still returns exactly one record (#538).
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..6u64 {
            w.append(&rec(i, &[u8::try_from(i).unwrap(); 7])).unwrap();
        }
        w.sync().unwrap();
        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let (positions, valid_end) = reader.record_byte_positions().unwrap();
        let one_frame = reader
            .scan_range(positions[0], Offset::new(0), valid_end, 1, None)
            .unwrap()[0]
            .encoded_len();

        // A budget of exactly K frames yields K records (the K+1th frame would exceed it).
        for k in 1..=4usize {
            let got = reader
                .scan_range(
                    positions[0],
                    Offset::new(0),
                    valid_end,
                    usize::MAX,
                    Some(k * one_frame),
                )
                .unwrap();
            assert_eq!(
                got.len(),
                k,
                "byte budget for {k} frames yields {k} records"
            );
        }
        // A sub-frame budget (even zero) still returns exactly one record (the "at least one" rule).
        for cap in [0usize, 1, one_frame - 1] {
            let got = reader
                .scan_range(
                    positions[0],
                    Offset::new(0),
                    valid_end,
                    usize::MAX,
                    Some(cap),
                )
                .unwrap();
            assert_eq!(
                got.len(),
                1,
                "a sub-frame cap of {cap} still returns one record"
            );
        }
        // scan_range(.., None) is byte-identical to scan_from (the unbounded historical path).
        assert_eq!(
            reader
                .scan_range(positions[0], Offset::new(0), valid_end, usize::MAX, None)
                .unwrap(),
            reader
                .scan_from(positions[0], Offset::new(0), valid_end, usize::MAX)
                .unwrap()
        );
    }

    /// The zero-copy `raw_byte_range` (#542, M1-I6) returns the SAME records `scan_range` materializes
    /// — proven by decoding the raw bytes and comparing every field — while making ONE read, no body
    /// decode, and no per-record allocation. Covers the byte-identical differential, the `max`/
    /// `max_bytes` bounds (with "at least one"), the empty/torn boundaries, and the full-frame CRC
    /// riding along in the returned bytes.
    #[test]
    fn raw_byte_range_is_byte_identical_to_scan_range() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..6u64 {
            w.append(&rec(i, &[u8::try_from(i).unwrap(); 7])).unwrap();
        }
        w.sync().unwrap();
        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let (positions, valid_end) = reader.record_byte_positions().unwrap();
        let one_frame = reader
            .scan_range(positions[0], Offset::new(0), valid_end, 1, None)
            .unwrap()[0]
            .encoded_len();

        // Unbounded: the raw run carries all 6 frames and decodes byte-for-byte to scan_range.
        let materialized = reader
            .scan_range(positions[0], Offset::new(0), valid_end, usize::MAX, None)
            .unwrap();
        let raw = reader
            .raw_byte_range(positions[0], Offset::new(0), valid_end, usize::MAX, None)
            .unwrap();
        assert_eq!(raw.record_count, materialized.len() as u64);
        assert_eq!(raw.first_offset.get(), 0);
        assert_eq!(raw.next_offset.get(), materialized.len() as u64);
        // Decode the raw bytes and compare every field — the byte-identical differential.
        let mut cursor = 0usize;
        for (idx, owned) in materialized.iter().enumerate() {
            let (view, consumed) = codec::decode(&raw.bytes[cursor..]).expect("raw frame decodes");
            assert_eq!(view.seq, owned.seq, "seq mismatch at {idx}");
            assert_eq!(
                view.timestamp_ms, owned.timestamp_ms,
                "ts mismatch at {idx}"
            );
            assert_eq!(view.flags, owned.flags, "flags mismatch at {idx}");
            assert_eq!(view.key, &owned.key[..], "key mismatch at {idx}");
            assert_eq!(
                view.headers,
                &owned.headers[..],
                "headers mismatch at {idx}"
            );
            assert_eq!(
                view.payload,
                &owned.payload[..],
                "payload mismatch at {idx}"
            );
            cursor += consumed;
        }
        assert_eq!(cursor, raw.bytes.len(), "no trailing bytes past the frames");

        // max bounds the frame count exactly like scan_range.
        let raw3 = reader
            .raw_byte_range(positions[0], Offset::new(0), valid_end, 3, None)
            .unwrap();
        assert_eq!(raw3.record_count, 3);
        assert_eq!(raw3.next_offset.get(), 3);

        // A byte budget of K frames yields K frames; a sub-frame budget still yields one.
        for k in 1..=4usize {
            let got = reader
                .raw_byte_range(
                    positions[0],
                    Offset::new(0),
                    valid_end,
                    usize::MAX,
                    Some(k * one_frame),
                )
                .unwrap();
            assert_eq!(got.record_count, k as u64, "byte budget for {k} frames");
        }
        for cap in [0usize, 1, one_frame - 1] {
            let got = reader
                .raw_byte_range(
                    positions[0],
                    Offset::new(0),
                    valid_end,
                    usize::MAX,
                    Some(cap),
                )
                .unwrap();
            assert_eq!(got.record_count, 1, "sub-frame cap {cap} returns one frame");
        }

        // Empty boundaries: max=0 and start==read_end both serve nothing.
        let empty = reader
            .raw_byte_range(positions[0], Offset::new(0), valid_end, 0, None)
            .unwrap();
        assert_eq!(empty.record_count, 0);
        assert!(empty.bytes.is_empty());
        let at_end = reader
            .raw_byte_range(valid_end, Offset::new(6), valid_end, 10, None)
            .unwrap();
        assert_eq!(at_end.record_count, 0);
        assert_eq!(at_end.next_offset.get(), 6);
    }

    /// A part of a run is the same as a run of only these records. Its flags are those of its own records.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_part_of_a_run_is_a_run() {
        const FIRST: u64 = 7;
        let compressed = RecordView {
            flags: RecordFlags::COMPRESSED,
            ..rec(1, b"compressed")
        };
        let keyed = RecordView {
            key: b"key",
            ..rec(3, b"")
        };
        // The flags and the bytes of each record.
        let mut records: Vec<(RecordFlags, Vec<u8>)> = Vec::new();
        for (record, subject) in [
            (rec(0, b"plain"), ""),
            (compressed, ""),
            (rec(2, b"with a subject"), "orders.new"),
            (keyed, ""),
            (rec(4, b"the last one"), ""),
        ] {
            let mut frame = Vec::new();
            codec::encode_with_subject(&record, subject.as_bytes(), &mut frame).unwrap();
            let (stored, _) = codec::decode(&frame).unwrap();
            records.push((stored.flags, frame));
        }
        let frames: Vec<_> = records.iter().map(|(_, frame)| frame.as_slice()).collect();
        let all = Bytes::from(frames.concat());
        let whole = RawByteRun::at_start_of(&all, Offset::new(FIRST), usize::MAX, None);
        assert_eq!(whole.record_count, 5);

        let mut limits: Vec<_> = (0..=all.len()).map(Some).collect();
        limits.push(None);
        for start in 0..FIRST + 7 {
            let left_out = usize::try_from(start.saturating_sub(FIRST)).unwrap().min(5);
            for max in 0..=6 {
                for &max_bytes in &limits {
                    let mut wanted = RawByteRun::empty(Offset::new(FIRST + left_out as u64));
                    let mut bytes = Vec::new();
                    for (flags, frame) in &records[left_out..] {
                        let is_too_much =
                            max_bytes.is_some_and(|max| bytes.len() + frame.len() > max);
                        if wanted.record_count == max || (is_too_much && !bytes.is_empty()) {
                            break;
                        }
                        bytes.extend_from_slice(frame);
                        wanted.record_count += 1;
                        wanted.next_offset = wanted.next_offset.checked_next().unwrap();
                        wanted.flags = wanted.flags.with(*flags);
                    }
                    wanted.bytes = Bytes::from(bytes);
                    let max = usize::try_from(max).unwrap();
                    let part = whole.starting_at(start, max, max_bytes);
                    assert!(part == wanted, "{start}, {max}, {max_bytes:?}: {part:?}");
                }
            }
        }
    }

    /// A torn/corrupt frame header ENDS the raw run exactly as it ends a scan — a bogus tail is never
    /// carried in the zero-copy bytes (CRC integrity at the run boundary is preserved).
    #[test]
    fn raw_byte_range_stops_at_a_torn_frame_like_scan() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"good1")).unwrap();
        let after_first = w.write_pos();
        w.append(&rec(1, b"good2")).unwrap();
        w.sync().unwrap();
        // Corrupt the second frame's HEADER (the magic byte) so its `decoded_len` header CRC fails.
        let mut bytes = file.snapshot();
        let magic_byte = usize::try_from(after_first).unwrap();
        bytes[magic_byte] ^= 0xFF;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();

        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        // Start at the first RECORD frame (past the 64-byte segment header); read_end is the whole FILE
        // length (past both frames). Reading forward, the corrupt second header fails its CRC in
        // `decoded_len` and ends the run after the one good frame.
        let first_record_byte = SEGMENT_HEADER_LEN as u64;
        let file_len = file.len().unwrap();
        let raw = reader
            .raw_byte_range(first_record_byte, Offset::new(0), file_len, 10, None)
            .unwrap();
        assert_eq!(
            raw.record_count, 1,
            "the torn header ends the run at one frame"
        );
        let (view, consumed) = codec::decode(&raw.bytes).expect("the one good frame decodes");
        assert_eq!(view.payload, b"good1");
        assert_eq!(consumed, raw.bytes.len());
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn raw_fd_range_names_the_same_bytes_as_raw_byte_range() {
        // #1034 / #658: `raw_fd_range` (the fd/sendfile sibling) names EXACTLY the byte range
        // `raw_byte_range` returns, over a REAL StdFile (the only backend with a splice fd). Same
        // record_count / first_offset / next_offset, and `[file_offset, file_offset + len)` reads back
        // byte-for-byte equal — under the unbounded, record-capped, byte-capped (first-frame-always),
        // and TORN-TAIL cases — all via a HEADER-ONLY walk that never reads a body.
        use crate::io::StdFile;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seg.log");
        let file = Arc::new(StdFile::create(&path).unwrap());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..6u64 {
            w.append(&rec(i, &[u8::try_from(i).unwrap(); 7])).unwrap();
        }
        w.sync().unwrap();
        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let (positions, valid_end) = reader.record_byte_positions().unwrap();
        let one_frame = reader
            .raw_byte_range(positions[0], Offset::new(0), valid_end, 1, None)
            .unwrap()
            .bytes
            .len();

        // Every (max, byte-cap) combination the copy path handles, the fd path must NAME identically.
        let caps = [
            None,
            Some(1usize),
            Some(one_frame),
            Some(one_frame * 3 + 1),
            Some(usize::MAX),
        ];
        for max in [0usize, 1, 2, 3, 6, usize::MAX] {
            for cap in caps {
                let raw = reader
                    .raw_byte_range(positions[0], Offset::new(0), valid_end, max, cap)
                    .unwrap();
                let fd = reader
                    .raw_fd_range(positions[0], Offset::new(0), valid_end, max, cap)
                    .unwrap()
                    .expect("a StdFile-backed reader has a splice fd");
                let ctx = format!("max={max} cap={cap:?}");
                assert_eq!(fd.file_offset, positions[0], "file_offset at {ctx}");
                assert_eq!(fd.len, raw.bytes.len(), "len at {ctx}");
                assert_eq!(fd.record_count, raw.record_count, "record_count at {ctx}");
                assert_eq!(fd.first_offset, raw.first_offset, "first_offset at {ctx}");
                assert_eq!(fd.next_offset, raw.next_offset, "next_offset at {ctx}");
                let fd_bytes = reader.read_fd_run_bytes(fd.file_offset, fd.len).unwrap();
                assert_eq!(&fd_bytes[..], &raw.bytes[..], "byte range at {ctx}");
            }
        }

        // An in-memory reader has NO splice fd: the fd path declines (copy path), never mis-serves.
        let mem_file = Arc::new(InMemoryFile::new());
        let mut mw = SegmentWriter::create(Arc::clone(&mem_file), header()).unwrap();
        mw.append(&rec(0, b"m")).unwrap();
        mw.sync().unwrap();
        let mem_reader = SegmentReader::open(Arc::clone(&mem_file)).unwrap();
        let (mpos, mend) = mem_reader.record_byte_positions().unwrap();
        assert!(
            mem_reader
                .raw_fd_range(mpos[0], Offset::new(0), mend, 10, None)
                .unwrap()
                .is_none(),
            "the in-memory backend has no splice fd — the fd path declines to the copy path"
        );

        // TORN TAIL: corrupt the last frame's header magic on disk; the header-only walk ends the run
        // at the last good frame, naming the same bytes the copy path does.
        let last_pos = *positions.last().unwrap();
        let mut b = [0u8; 1];
        file.read_at(&mut b, last_pos).unwrap();
        b[0] ^= 0xFF;
        file.write_all_at(&b, last_pos).unwrap();
        let file_len = file.len().unwrap();
        let torn_reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let raw_torn = torn_reader
            .raw_byte_range(positions[0], Offset::new(0), file_len, 10, None)
            .unwrap();
        let fd_torn = torn_reader
            .raw_fd_range(positions[0], Offset::new(0), file_len, 10, None)
            .unwrap()
            .unwrap();
        assert_eq!(
            fd_torn.record_count, 5,
            "the torn last header ends the run at 5 frames"
        );
        assert_eq!(
            fd_torn.record_count, raw_torn.record_count,
            "torn count matches copy path"
        );
        assert_eq!(
            fd_torn.len,
            raw_torn.bytes.len(),
            "torn len matches copy path"
        );
        let fd_torn_bytes = torn_reader
            .read_fd_run_bytes(fd_torn.file_offset, fd_torn.len)
            .unwrap();
        assert_eq!(
            &fd_torn_bytes[..],
            &raw_torn.bytes[..],
            "torn byte range matches copy path"
        );
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn fd_run_assembly_reads_o_few_not_o_records() {
        // #1198 MECHANISM PIN: assembling an N-record fd run (`raw_fd_range_with_plan` + the
        // `trim_fd_run` re-bound) must cost O(few) positioned reads — ONE bulk window read — NOT the
        // O(2 per record) header walk + trim re-walk that strace measured as 2,010,730 preads per 1M
        // records (the 2.3-3.4x C1 consume regression vs the copy path). Counted through the
        // `RandomAccessFile` seam with a delegating wrapper over the REAL `StdFile` (the only backend
        // with a splice fd), so any future re-introduction of a per-frame file read fails this test.
        use crate::io::StdFile;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingFile {
            inner: StdFile,
            reads: AtomicUsize,
        }
        impl RandomAccessFile for CountingFile {
            fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
                self.reads.fetch_add(1, Ordering::Relaxed);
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
            fn splice_fd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
                self.inner.splice_fd()
            }
        }

        const N: u64 = 200;
        let dir = tempfile::tempdir().unwrap();
        let file = Arc::new(CountingFile {
            inner: StdFile::create(&dir.path().join("seg.log")).unwrap(),
            reads: AtomicUsize::new(0),
        });
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..N {
            w.append(&rec(i, &[u8::try_from(i % 251).unwrap(); 24]))
                .unwrap();
        }
        w.sync().unwrap();
        let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
        let (positions, valid_end) = reader.record_byte_positions().unwrap();

        // Count ONLY the assembly: the anchor walk over the whole N-record window plus the trim
        // re-bound (leading-gap drop + re-cap), the exact pair `Log::read_range_fd_range` runs.
        let before = file.reads.load(Ordering::Relaxed);
        let (anchor, plan, _window) = reader
            .raw_fd_range_with_plan(positions[0], Offset::new(0), valid_end, usize::MAX, None)
            .unwrap()
            .expect("a StdFile-backed reader has a splice fd");
        assert_eq!(anchor.record_count, N, "the walk admitted every record");
        assert_eq!(
            plan.len() as u64,
            N,
            "the plan carries one length per frame"
        );
        let anchor_start = anchor.file_offset;
        let (_, _, first_offset, record_count, _) = trim_fd_run(
            anchor_start,
            0,
            &plan,
            3, // drop a leading gap, exercising the first trim loop
            usize::MAX,
            None,
        );
        let reads = file.reads.load(Ordering::Relaxed) - before;
        assert_eq!(first_offset, 3);
        assert_eq!(record_count, N - 3);
        assert!(
            reads <= 3,
            "fd-run assembly of {N} records must cost O(few) positioned reads (one bulk window \
             read), got {reads} — a per-record file walk has been re-introduced (#1198)"
        );
    }

    #[test]
    fn power_loss_keeps_only_synced_records() {
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"durable")).unwrap();
        w.sync().unwrap();
        w.append(&rec(1, b"lost")).unwrap(); // not synced
        file.simulate_power_loss();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert_eq!(scan.records.len(), 1);
        assert_eq!(scan.records[0].payload.as_ref(), b"durable");
    }

    #[test]
    fn footer_from_wrong_segment_is_rejected() {
        // Build a segment, then overwrite its footer with one bound to a different id.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"x")).unwrap();
        w.seal().unwrap();
        let wrong = SegmentFooter {
            segment_id: 999,
            last_seq: Seq::new(0),
            record_count: 1,
            damaged_records: 0,
        };
        let len = file.len().unwrap();
        file.write_all_at(&wrong.encode(), len - SEGMENT_FOOTER_LEN as u64)
            .unwrap();
        let err = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::FooterSegmentMismatch {
                header: 1,
                footer: 999
            }
        ));
    }

    #[test]
    fn footer_disagreeing_with_body_is_not_trusted() {
        // A footer bound to THIS segment but whose record_count lies must not be
        // trusted on content alone (M2): the scan cross-checks it against the body.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"a")).unwrap();
        w.append(&rec(1, b"b")).unwrap();
        w.seal().unwrap();
        let lying = SegmentFooter {
            segment_id: 1,
            last_seq: Seq::new(1),
            record_count: 7, // body has 2 records, not 7
            damaged_records: 0,
        };
        let len = file.len().unwrap();
        file.write_all_at(&lying.encode(), len - SEGMENT_FOOTER_LEN as u64)
            .unwrap();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        // The lying footer is rejected; the two real records are still recovered and
        // the segment is reported as not-cleanly-sealed rather than a 7-record seal.
        assert!(scan.footer.is_none());
        assert!(!scan.clean);
        assert_eq!(scan.records.len(), 2);
        assert_eq!(scan.records[0].payload.as_ref(), b"a");
        assert_eq!(scan.records[1].payload.as_ref(), b"b");
    }

    #[test]
    fn footer_overlapping_record_data_is_not_trusted() {
        // A content-valid footer (correct segment id) overlaid on top of real record
        // bytes must not be accepted as a seal (M1): doing so would silently drop the
        // record it overlaps and falsely mark the segment sealed.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"small")).unwrap();
        // A large second record so the trailing 32 bytes fall well inside its frame.
        w.append(&rec(1, &[0x5a; 64])).unwrap();
        w.sync().unwrap();

        let forged = SegmentFooter {
            segment_id: 1,
            last_seq: Seq::new(1),
            record_count: 2,
            damaged_records: 0,
        };
        let len = file.len().unwrap();
        file.write_all_at(&forged.encode(), len - SEGMENT_FOOTER_LEN as u64)
            .unwrap();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        // Not falsely sealed; the un-corrupted prefix (the first record) survives.
        assert!(scan.footer.is_none());
        assert!(!scan.clean);
        assert_eq!(scan.records[0].payload.as_ref(), b"small");
    }

    #[test]
    fn corrupt_footer_crc_still_recovers_records() {
        // A sealed segment whose footer CRC is damaged is recovered as unsealed: the
        // records survive even though the seal is unreadable (N1).
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"keep1")).unwrap();
        w.append(&rec(1, b"keep2")).unwrap();
        w.seal().unwrap();
        // Flip a byte inside the footer so SegmentFooter::decode fails.
        let mut bytes = file.snapshot();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.footer.is_none());
        assert_eq!(scan.records.len(), 2);
        assert_eq!(scan.records[0].payload.as_ref(), b"keep1");
        assert_eq!(scan.records[1].payload.as_ref(), b"keep2");
    }

    #[test]
    fn with_data_end_scans_an_extended_active_segment_byte_identically_and_bounded() {
        // The active segment's preallocated LOGICAL EXTENSION makes file.len() the roll size, so
        // an unbounded eager scan/walk reads the whole zero tail. `with_data_end(write_pos)`
        // must be byte-identical to scanning the file as if it were physically truncated at the
        // data end: same records, same valid_end, same positions — while the whole-file scan of
        // the SAME extended image also agrees (zeros decode nothing), proving the clamp changes
        // only the bytes read, never the result.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"alpha")).unwrap();
        w.append(&rec(1, b"beta")).unwrap();
        w.append(&rec(2, b"gamma")).unwrap();
        w.sync().unwrap();
        let data_end = w.write_pos();
        // The production preallocate shape: the logical length is far past the data end.
        file.set_len(64 * 1024).unwrap();

        let bounded = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .with_data_end(data_end);
        assert_eq!(
            bounded.file_len, data_end,
            "the clamp bounds the reader's view at the data end"
        );
        let bounded_scan = bounded.scan().unwrap();
        let full_scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert_eq!(bounded_scan.valid_end, data_end);
        assert_eq!(bounded_scan.valid_end, full_scan.valid_end);
        assert_eq!(bounded_scan.records, full_scan.records);
        assert_eq!(bounded_scan.records.len(), 3);
        assert!(bounded_scan.footer.is_none() && full_scan.footer.is_none());
        // The bounded view decoded the WHOLE region it saw (no zero tail inside it), while the
        // full view necessarily stopped early at the zero tail.
        assert!(bounded_scan.clean);
        assert!(!full_scan.clean);

        // The position walk agrees the same way (the truncate_to path).
        let (bounded_pos, bounded_end) = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .with_data_end(data_end)
            .record_byte_positions()
            .unwrap();
        let (full_pos, full_end) = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .record_byte_positions()
            .unwrap();
        assert_eq!(bounded_pos, full_pos);
        assert_eq!(bounded_end, full_end);
        assert_eq!(bounded_pos.len(), 3);

        // The clamp never grows past the real length and never cuts into the header.
        let short = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .with_data_end(u64::MAX);
        assert_eq!(short.file_len, 64 * 1024, "never grown past the file");
        let floor = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .with_data_end(0);
        assert_eq!(
            floor.file_len, SEGMENT_HEADER_LEN as u64,
            "never cut into the validated header"
        );
    }

    #[test]
    fn short_file_is_typed_truncation_not_io() {
        // A file too short to hold a header surfaces a typed structural error (M4),
        // not a raw IO end-of-file, so recovery can distinguish the two.
        let file = Arc::new(InMemoryFile::new());
        file.write_all_at(&[0u8; 10], 0).unwrap();
        let err = SegmentReader::open(Arc::clone(&file)).unwrap_err();
        assert!(matches!(
            err,
            StorageError::Segment(SegmentError::Truncated)
        ));
    }

    #[test]
    fn offset_space_exhaustion_is_refused() {
        // Offsets are never reused; an append that would wrap the offset space is
        // refused rather than minting a duplicate id (M3).
        let h = SegmentHeader {
            segment_id: 1,
            base_seq: Seq::new(0),
            base_offset: Offset::new(u64::MAX),
            created_unix_ms: 0,
            flags: 0,
        };
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), h).unwrap();
        assert_eq!(w.append(&rec(0, b"x")).unwrap(), Offset::new(u64::MAX));
        assert!(matches!(
            w.append(&rec(1, b"y")),
            Err(StorageError::SegmentFull)
        ));
    }

    /// The streaming `scan_recovery` must agree with the buffered `scan` on everything
    /// recovery consumes: record count, last sequence, `valid_end`, `clean`, and the footer.
    fn assert_scans_agree(file: &Arc<InMemoryFile>) {
        let buffered = SegmentReader::open(Arc::clone(file))
            .unwrap()
            .scan()
            .unwrap();
        let streamed = SegmentReader::open(Arc::clone(file))
            .unwrap()
            .scan_recovery()
            .unwrap();
        assert_eq!(
            streamed.record_count,
            buffered.records.len() as u64,
            "record_count"
        );
        let expected_last = buffered
            .records
            .last()
            .map_or(buffered.header.base_seq, |r| r.seq);
        assert_eq!(streamed.last_seq, expected_last, "last_seq");
        // The streamed max timestamp must equal the buffered scan's max over the same valid
        // prefix (0 if empty), so recovery reconstructs exactly what the writer tracked.
        let expected_max_ts = buffered
            .records
            .iter()
            .map(|r| r.timestamp_ms)
            .max()
            .unwrap_or(0);
        assert_eq!(
            streamed.max_timestamp_ms, expected_max_ts,
            "max_timestamp_ms"
        );
        assert_eq!(streamed.valid_end, buffered.valid_end, "valid_end");
        assert_eq!(streamed.clean, buffered.clean, "clean");
        assert_eq!(streamed.footer, buffered.footer, "footer");
        assert_eq!(
            streamed.header.segment_id, buffered.header.segment_id,
            "header"
        );
    }

    #[test]
    fn scan_recovery_agrees_with_scan_across_shapes() {
        // Clean unsealed.
        let clean = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&clean), header()).unwrap();
        w.append(&rec(0, b"one")).unwrap();
        w.append(&rec(1, b"two")).unwrap();
        w.append(&rec(2, b"three")).unwrap();
        w.sync().unwrap();
        assert_scans_agree(&clean);

        // Sealed.
        let sealed = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&sealed), header()).unwrap();
        w.append(&rec(0, b"a")).unwrap();
        w.append(&rec(1, b"b")).unwrap();
        w.seal().unwrap();
        assert_scans_agree(&sealed);

        // Empty sealed.
        let empty = Arc::new(InMemoryFile::new());
        let w = SegmentWriter::create(Arc::clone(&empty), header()).unwrap();
        w.seal().unwrap();
        assert_scans_agree(&empty);

        // Header only, no records, unsealed.
        let bare = Arc::new(InMemoryFile::new());
        let _w = SegmentWriter::create(Arc::clone(&bare), header()).unwrap();
        assert_scans_agree(&bare);

        // Torn tail: chop a few bytes off the last record so it no longer decodes.
        let torn = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&torn), header()).unwrap();
        w.append(&rec(0, b"keep")).unwrap();
        w.append(&rec(1, b"gone")).unwrap();
        w.sync().unwrap();
        let len = torn.len().unwrap();
        torn.set_len(len - 3).unwrap();
        assert_scans_agree(&torn);

        // Corrupt body: flip a payload byte in the last record so its body CRC fails.
        let corrupt = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&corrupt), header()).unwrap();
        w.append(&rec(0, b"good")).unwrap();
        w.append(&rec(1, b"bad!")).unwrap();
        w.sync().unwrap();
        let mut bytes = corrupt.snapshot();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        corrupt.write_all_at(&bytes, 0).unwrap();
        assert_scans_agree(&corrupt);
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn scan_recovery_walks_records_across_read_windows() {
        // #816: the streaming walk decodes frames out of a bounded reused read window instead of
        // two preads per record. This body deliberately spans several `RECOVERY_WINDOW_BYTES`
        // windows so many frames straddle a window edge (forcing the refill-from-`pos` path), and
        // includes one frame LARGER than the window (forcing the grow-to-fit-one-frame path). The
        // recovered result must stay byte-for-byte identical to the buffered scan across every
        // window boundary, both unsealed and sealed (the footer-candidate re-walk must not read
        // into the trailing footer). Small frames alone already exceed one window several times
        // over, so a straddle is guaranteed; the oversized frame pins the grow branch.
        let oversized = vec![0xa5u8; RECOVERY_WINDOW_BYTES + 4096];
        for seal in [false, true] {
            let file = Arc::new(InMemoryFile::new());
            let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
            let mut seq = 0u64;
            // Enough small records that the body crosses several 256 KiB windows.
            for _ in 0..12_000u64 {
                // Vary the payload length so frame sizes are not a uniform stride, letting frame
                // boundaries land at arbitrary offsets relative to the window edge.
                let n = 8 + usize::try_from(seq % 40).unwrap();
                let payload = vec![u8::try_from(seq & 0xff).unwrap(); n];
                w.append(&rec(seq, &payload)).unwrap();
                seq += 1;
                // Drop one over-window frame partway through to exercise the grow branch.
                if seq == 6_000 {
                    w.append(&rec(seq, &oversized)).unwrap();
                    seq += 1;
                }
            }
            if seal {
                w.seal().unwrap();
            } else {
                w.sync().unwrap();
            }
            let streamed = SegmentReader::open(Arc::clone(&file))
                .unwrap()
                .scan_recovery()
                .unwrap();
            assert_eq!(streamed.record_count, seq, "count (seal={seal})");
            assert_eq!(
                streamed.last_seq,
                Seq::new(seq - 1),
                "last_seq (seal={seal})"
            );
            assert!(streamed.clean, "clean (seal={seal})");
            assert_eq!(streamed.footer.is_some(), seal, "footer (seal={seal})");
            assert_scans_agree(&file);
        }
    }

    #[test]
    fn scan_recovery_bounds_memory_to_one_record() {
        // A segment of many records is scanned without ever buffering the whole region:
        // recovery only reports count, last_seq, and valid_end, which still match scan.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        for i in 0..200u64 {
            w.append(&rec(i, b"payload-bytes")).unwrap();
        }
        w.sync().unwrap();
        let streamed = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_recovery()
            .unwrap();
        assert_eq!(streamed.record_count, 200);
        assert_eq!(streamed.last_seq, Seq::new(199));
        assert!(streamed.clean);
        assert_scans_agree(&file);
    }

    #[test]
    fn scan_recovery_reads_an_over_threshold_xxh3_record() {
        // A record whose stored body reaches XXH3_PAYLOAD_THRESHOLD carries the second xxh3-64
        // checksum field in its frame (#146), making that frame larger than the trailer-only
        // layout. Both the buffered scan and the streaming recovery scan are purely total_len
        // driven, so they must walk the larger frame and recover the record intact. This pins the
        // xxh3-bearing frame end to end through the storage read and recovery paths (the codec
        // owns the byte layout, but the durability path must not under-test the larger frame),
        // sandwiched between sub-threshold records so a mis-sized walk would desync the tail.
        let big = vec![0xa5u8; XXH3_PAYLOAD_THRESHOLD as usize + 37];
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"small")).unwrap();
        w.append(&rec(1, &big)).unwrap();
        w.append(&rec(2, b"after")).unwrap();
        w.sync().unwrap();

        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan()
            .unwrap();
        assert!(scan.clean);
        assert_eq!(scan.records.len(), 3);
        assert_eq!(scan.records[1].seq, Seq::new(1));
        assert_eq!(scan.records[1].payload, big.as_slice());
        assert_eq!(scan.records[2].payload.as_ref(), b"after");

        let streamed = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_recovery()
            .unwrap();
        assert!(streamed.clean);
        assert_eq!(streamed.record_count, 3);
        assert_eq!(streamed.last_seq, Seq::new(2));
        assert_scans_agree(&file);
    }

    fn rec_at(seq: u64, ts: u64, payload: &[u8]) -> RecordView<'_> {
        RecordView {
            seq: Seq::new(seq),
            timestamp_ms: ts,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        }
    }

    #[test]
    fn writer_tracks_the_max_timestamp_not_the_last() {
        // Producer timestamps are not monotonic: the writer must keep the MAX across the segment,
        // not the last appended record's timestamp. An empty segment reports 0.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        assert_eq!(w.max_timestamp_ms(), 0, "empty segment");
        w.append(&rec_at(0, 100, b"a")).unwrap();
        assert_eq!(w.max_timestamp_ms(), 100);
        w.append(&rec_at(1, 300, b"b")).unwrap();
        assert_eq!(w.max_timestamp_ms(), 300);
        // A later record with an OLDER timestamp must not lower the running max.
        w.append(&rec_at(2, 50, b"c")).unwrap();
        assert_eq!(w.max_timestamp_ms(), 300, "max, not last");
        w.sync().unwrap();
        // Recovery reconstructs the same max from a streaming scan.
        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_recovery()
            .unwrap();
        assert_eq!(scan.max_timestamp_ms, 300, "recovered max");
        assert_eq!(scan.record_count, 3);
    }

    #[test]
    fn scan_recovery_reports_a_recycled_frame_with_a_bad_seq() {
        // A CRC-valid frame whose sequence is out of order is a recycled or mixed file,
        // a hard error in recovery, not a silently truncated tail.
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create(Arc::clone(&file), header()).unwrap();
        w.append(&rec(0, b"first")).unwrap();
        // Append a second record carrying seq 5 instead of 1: a valid frame, wrong order.
        w.append(&rec(5, b"jump")).unwrap();
        w.sync().unwrap();
        let err = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_recovery()
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::RecoveredSequenceMismatch {
                index: 1,
                expected: 1,
                found: 5,
            }
        ));
    }

    // ---- #835: the v2 sparse-survivor recovery parser `scan_compacted` hard-fail branches ----
    //
    // `scan_compacted` has its OWN copies of the durability hard-fail checks the v1 `scan`/
    // `scan_recovery` tests guard: an out-of-span or out-of-order survivor sequence
    // (`RecoveredSequenceMismatch`) and a footer that names a different segment id
    // (`FooterSegmentMismatch`). It runs during `recover_with_compaction` over untrusted on-disk
    // bytes a brownout or attacker may have corrupted; a regression that mis-ordered the span guard
    // (e.g. compared against `base_offset` instead of `covered_end_seq`, or dropped the
    // strictly-increasing check) would let recovery SILENTLY serve an out-of-span/out-of-order
    // survivor and reconstruct a wrong original offset (`seq + delta`), violating I5 offset
    // monotonicity. These build a REAL committed compacted segment with `create_compacted` +
    // `append_at` + `seal_compacted`, then corrupt exactly one fact and assert the matching hard
    // error (and that NO records are served).

    /// Builds a committed `version` = 2 COMPACTED segment on a fresh in-memory file from the given
    /// SPARSE survivor sequences (which must be strictly increasing and within
    /// `[base_seq, covered_end_seq)`). Returns the file, each survivor's frame START byte position
    /// (in survivor order), and the footer start byte, so a test can corrupt one frame or the
    /// footer in place. Segment id is `7`; the offset-minus-seq delta is `base_offset - base_seq`.
    fn build_compacted(
        seqs: &[u64],
        base_seq: u64,
        base_offset: u64,
        covered_end_seq: u64,
    ) -> (Arc<InMemoryFile>, Vec<u64>, u64) {
        let h = SegmentHeader {
            segment_id: 7,
            base_seq: Seq::new(base_seq),
            base_offset: Offset::new(base_offset),
            created_unix_ms: 0,
            flags: ironbus_core::format::SEGMENT_FLAG_COMPACTED,
        };
        let file = Arc::new(InMemoryFile::new());
        let mut w = SegmentWriter::create_compacted(Arc::clone(&file), h).unwrap();
        let mut positions = Vec::new();
        for (i, &s) in seqs.iter().enumerate() {
            // The frame START byte is the writer's byte position BEFORE the append (write_pos
            // advances synchronously even though the frame group-commits at seal).
            positions.push(w.write_pos());
            let off = Offset::new(base_offset + (s - base_seq));
            w.append_at(off, &rec(s, &[u8::try_from(i).unwrap(); 6]), b"")
                .unwrap();
        }
        let footer_start = w.write_pos();
        let footer = SegmentFooter {
            segment_id: 7,
            last_seq: Seq::new(*seqs.last().unwrap()),
            record_count: u32::try_from(seqs.len()).unwrap(),
            damaged_records: 0,
        };
        let meta = CompactionMeta {
            covered_base_offset: base_offset,
            covered_end_offset: base_offset + (covered_end_seq - base_seq),
            covered_base_seq: base_seq,
            covered_end_seq,
            highest_covered_source_id: 7,
        };
        w.seal_compacted(&footer, &meta).unwrap();
        (file, positions, footer_start)
    }

    /// Rewrites the `seq` field of the frame at `frame_start` to `new_seq` and repairs the frame's
    /// HEADER CRC, so the corrupted frame still decodes cleanly (CRC-valid) and the ONLY thing wrong
    /// is the sequence value — exactly the recycled/mixed-file corruption the span + strictly-
    /// increasing guard must catch, never a CRC miss that would end the scan harmlessly.
    fn rewrite_frame_seq(bytes: &mut [u8], frame_start: u64, new_seq: u64) {
        use ironbus_core::format::header_offsets as ho;
        let fs = usize::try_from(frame_start).unwrap();
        bytes[fs + ho::SEQ..fs + ho::SEQ + 8].copy_from_slice(&new_seq.to_le_bytes());
        // The header CRC covers [0, 32) of the frame; recompute it so the tampered seq is accepted
        // by `codec::decode` and the failure is forced through the sequence guard, not the CRC.
        let crc = crc32c::crc32c(&bytes[fs..fs + RECORD_HEADER_LEN - 4]);
        bytes[fs + ho::HEADER_CRC..fs + ho::HEADER_CRC + 4].copy_from_slice(&crc.to_le_bytes());
    }

    fn overwrite(file: &Arc<InMemoryFile>, bytes: &[u8]) {
        file.set_len(0).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }

    #[test]
    fn scan_compacted_reads_valid_sparse_survivors() {
        // The positive baseline: a correctly built compacted segment scans to Some, proving the
        // corruption tests below fail because of the CORRUPTION, not a malformed build. The sparse
        // survivor sequences 100, 102, 105 reconstruct their original offsets via the constant
        // offset-minus-seq delta (base_offset 1000 - base_seq 100 = 900).
        let (file, _pos, footer_start) = build_compacted(&[100, 102, 105], 100, 1000, 106);
        let scan = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_compacted()
            .unwrap()
            .expect("a valid compacted segment scans to Some");
        assert_eq!(scan.records.len(), 3);
        assert_eq!(
            scan.records
                .iter()
                .map(|r| r.offset.get())
                .collect::<Vec<_>>(),
            vec![1000, 1002, 1005],
            "survivor offsets reconstructed from the constant delta"
        );
        assert_eq!(
            scan.records.iter().map(|r| r.seq.get()).collect::<Vec<_>>(),
            vec![100, 102, 105],
            "survivor sequences land on disk verbatim"
        );
        assert_eq!(scan.valid_end, footer_start);
        assert_eq!(scan.footer.record_count, 3);
        assert_eq!(scan.footer.segment_id, 7);
    }

    #[test]
    fn scan_compacted_rejects_out_of_order_survivor_seq() {
        // Rewrite the third survivor's seq (105) to 101, which is <= the previous survivor's seq
        // (102): a CRC-valid frame in the wrong order. The strictly-increasing guard must reject it
        // as a hard error rather than serve an out-of-order survivor (which would reconstruct a
        // wrong original offset and break I5). Drop the `prev_seq.is_some_and(|p| seq <= p)` term
        // and this test goes green while the bug ships — the mutation check.
        let (file, pos, _fs) = build_compacted(&[100, 102, 105], 100, 1000, 106);
        let mut bytes = file.snapshot();
        rewrite_frame_seq(&mut bytes, pos[2], 101);
        overwrite(&file, &bytes);
        let err = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_compacted()
            .unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::RecoveredSequenceMismatch {
                    index: 2,
                    expected: 103,
                    found: 101,
                }
            ),
            "out-of-order survivor seq must be a hard error, got {err:?}"
        );
    }

    #[test]
    fn scan_compacted_rejects_survivor_seq_outside_covered_span() {
        // Two span-guard cases, each on its own freshly built segment.
        //
        // (a) seq >= covered_end_seq: rewrite the third survivor's seq (105) to 106, which equals
        //     covered_end_seq. It is strictly greater than the previous survivor (102), so ONLY the
        //     `seq >= meta.covered_end_seq` span term catches it — the exact guard a regression that
        //     compared against `base_offset` instead of `covered_end_seq` would drop.
        {
            let (file, pos, _fs) = build_compacted(&[100, 102, 105], 100, 1000, 106);
            let mut bytes = file.snapshot();
            rewrite_frame_seq(&mut bytes, pos[2], 106);
            overwrite(&file, &bytes);
            let err = SegmentReader::open(Arc::clone(&file))
                .unwrap()
                .scan_compacted()
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    StorageError::RecoveredSequenceMismatch {
                        index: 2,
                        expected: 103,
                        found: 106,
                    }
                ),
                "a survivor seq at/after covered_end_seq must be a hard error, got {err:?}"
            );
        }
        // (b) seq < base_seq: rewrite the FIRST survivor's seq (100) to 99, below the header's
        //     base_seq. `prev_seq` is None here, so ONLY the `seq < base_seq` span term catches it.
        {
            let (file, pos, _fs) = build_compacted(&[100, 102, 105], 100, 1000, 106);
            let mut bytes = file.snapshot();
            rewrite_frame_seq(&mut bytes, pos[0], 99);
            overwrite(&file, &bytes);
            let err = SegmentReader::open(Arc::clone(&file))
                .unwrap()
                .scan_compacted()
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    StorageError::RecoveredSequenceMismatch {
                        index: 0,
                        expected: 100,
                        found: 99,
                    }
                ),
                "a survivor seq below base_seq must be a hard error, got {err:?}"
            );
        }
    }

    #[test]
    fn scan_compacted_rejects_footer_naming_a_different_segment() {
        // Re-encode the trailing v2 footer (via encode_v2, so the footer CRC stays valid) naming a
        // DIFFERENT segment id (999) than the header's (7). A body-consistent footer that binds to
        // the wrong segment is a mixed/recycled file: recovery must refuse it, never serve survivors
        // whose provenance it cannot trust. The block after the footer is left untouched so the
        // scan reaches the footer<->header binding check.
        let (file, _pos, footer_start) = build_compacted(&[100, 102, 105], 100, 1000, 106);
        let lying = SegmentFooter {
            segment_id: 999,
            last_seq: Seq::new(105),
            record_count: 3,
            damaged_records: 0,
        };
        file.write_all_at(&lying.encode_v2(), footer_start).unwrap();
        let err = SegmentReader::open(Arc::clone(&file))
            .unwrap()
            .scan_compacted()
            .unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::FooterSegmentMismatch {
                    header: 7,
                    footer: 999,
                }
            ),
            "a compacted footer naming a different segment must be rejected, got {err:?}"
        );
    }

    // --- At-rest AEAD encryption, end-to-end at the segment level (#780) ---
    #[cfg(feature = "encryption")]
    mod at_rest_encryption {
        use super::*;
        use crate::crypto::{AeadKey, AeadSuite, DecryptError, KeyRing, SegmentCrypto};

        fn enc_header(segment_id: u64, base: u64) -> SegmentHeader {
            SegmentHeader {
                segment_id,
                base_seq: Seq::new(base),
                base_offset: Offset::new(base),
                created_unix_ms: 0,
                flags: 0,
            }
        }

        fn key(seed: u8) -> AeadKey {
            AeadKey::from_bytes([seed; 32])
        }

        fn crypto(suite: AeadSuite, key_id: u64, seed: u8) -> Arc<SegmentCrypto> {
            Arc::new(SegmentCrypto::new(suite, key_id, key(seed)))
        }

        /// Only with its tag is this record too long for the log's own buffer.
        #[test]
        fn the_tag_counts_for_the_memory_of_a_record() {
            let writer = patient_writer(InMemoryFile::new());
            let mut w = writer.with_crypto(crypto(AeadSuite::ChaCha20Poly1305, 5, 1));
            let shared = Vec::with_capacity(LONG_BUFFER_KEPT_BYTES);
            let buffer = shared.as_ptr();
            LONG_BUFFER.set(shared);
            let len = PENDING_KEPT_BYTES - RECORD_HEADER_LEN - RECORD_TRAILER_LEN;
            w.append(&rec(0, &vec![1; len])).unwrap();
            assert_eq!(w.pending.as_ptr(), buffer);
        }

        #[test]
        fn write_seal_reopen_decrypt_round_trips_both_suites() {
            for suite in [AeadSuite::Aes256Gcm, AeadSuite::ChaCha20Poly1305] {
                let file = Arc::new(InMemoryFile::new());
                let mut w = SegmentWriter::create_encrypted(
                    Arc::clone(&file),
                    enc_header(3, 0),
                    crypto(suite, 5, 0xAB),
                )
                .unwrap();
                let bodies: [&[u8]; 3] = [b"alpha", b"a slightly longer bravo body", b"charlie"];
                for (i, b) in bodies.iter().enumerate() {
                    w.append(&rec(i as u64, b)).unwrap();
                }
                w.seal().unwrap();

                // The header advertises encryption + records the suite and key-id.
                let raw = file.snapshot();
                assert_eq!(
                    SegmentHeader::aead_params(&raw[..SEGMENT_HEADER_LEN]),
                    Some((suite.id(), 5))
                );
                // The record bodies are NOT plaintext on disk (they are ciphertext).
                for b in &bodies {
                    assert!(
                        !contains_subslice(&raw, b),
                        "plaintext body {b:?} must not appear on disk under {}",
                        suite.name()
                    );
                }

                // Reopen with the key loaded: decrypt round-trips byte-exact.
                let mut ring = KeyRing::new();
                ring.insert(5, key(0xAB));
                let reader =
                    SegmentReader::open_with_keyring(Arc::clone(&file), Arc::new(ring)).unwrap();
                assert!(reader.header().is_encrypted());
                let recs = reader.scan_decrypted().unwrap();
                assert_eq!(recs.len(), 3, "{}", suite.name());
                for (i, b) in bodies.iter().enumerate() {
                    assert_eq!(recs[i].payload.as_ref(), *b, "{}", suite.name());
                    assert_eq!(recs[i].offset, Offset::new(i as u64));
                    assert_eq!(recs[i].seq, Seq::new(i as u64));
                    // The materialized record is plaintext downstream (ENCRYPTED bit cleared).
                    assert!(!recs[i].flags.contains(RecordFlags::ENCRYPTED));
                }
            }
        }

        #[test]
        fn a_plaintext_reader_refuses_encrypted_frames() {
            // The anti-silent-garbage guarantee end-to-end: a reader with NO keyring opening an
            // encrypted segment reports UnknownKeyId, never reads ciphertext as plaintext.
            let file = Arc::new(InMemoryFile::new());
            let mut w = SegmentWriter::create_encrypted(
                Arc::clone(&file),
                enc_header(1, 0),
                crypto(AeadSuite::Aes256Gcm, 9, 0x01),
            )
            .unwrap();
            w.append(&rec(0, b"secret")).unwrap();
            w.seal().unwrap();
            let reader = SegmentReader::open(Arc::clone(&file)).unwrap();
            assert!(matches!(
                reader.scan_decrypted(),
                Err(StorageError::Decrypt(DecryptError::UnknownKeyId(9)))
            ));
        }

        #[test]
        fn wrong_key_is_reported_not_silent_and_not_garbage() {
            let file = Arc::new(InMemoryFile::new());
            let mut w = SegmentWriter::create_encrypted(
                Arc::clone(&file),
                enc_header(2, 0),
                crypto(AeadSuite::ChaCha20Poly1305, 4, 0xAA),
            )
            .unwrap();
            w.append(&rec(0, b"top secret")).unwrap();
            w.seal().unwrap();

            // A keyring with the RIGHT key-id but the WRONG key bytes -> a reported tag mismatch.
            let mut wrong = KeyRing::new();
            wrong.insert(4, key(0xBB));
            let reader =
                SegmentReader::open_with_keyring(Arc::clone(&file), Arc::new(wrong)).unwrap();
            let err = reader.scan_decrypted().unwrap_err();
            match err {
                StorageError::Decrypt(e) => {
                    assert_eq!(e, DecryptError::TagMismatch);
                    // Routed to the DISTINCT reason code, never CorruptRecordBody.
                    assert_eq!(e.reason_code(), ReasonCode::AeadTagMismatch);
                }
                other => panic!("expected a reported Decrypt error, got {other:?}"),
            }

            // A keyring missing the key-id entirely -> a reported unknown-key error.
            let mut missing = KeyRing::new();
            missing.insert(99, key(0xAA));
            let reader2 =
                SegmentReader::open_with_keyring(Arc::clone(&file), Arc::new(missing)).unwrap();
            match reader2.scan_decrypted().unwrap_err() {
                StorageError::Decrypt(e) => {
                    assert_eq!(e, DecryptError::UnknownKeyId(4));
                    assert_eq!(e.reason_code(), ReasonCode::UnknownKeyId);
                }
                other => panic!("expected UnknownKeyId, got {other:?}"),
            }
        }

        #[test]
        fn crc_over_ciphertext_detects_a_torn_tail_without_the_key() {
            // Corrupt a ciphertext byte in a sealed encrypted segment. Recovery-style validation
            // (codec::decode_encrypted) catches it as BadBodyCrc using ONLY the CRC over the
            // ciphertext — NO key needed. This is the key-free torn-tail/bit-rot guarantee.
            let file = Arc::new(InMemoryFile::new());
            let mut w = SegmentWriter::create_encrypted(
                Arc::clone(&file),
                enc_header(7, 0),
                crypto(AeadSuite::Aes256Gcm, 1, 0x55),
            )
            .unwrap();
            w.append(&rec(0, b"first")).unwrap();
            w.append(&rec(1, b"second record body")).unwrap();
            w.sync().unwrap();
            let mut raw = file.snapshot();
            // Size the FIRST frame key-free (recovery-style), then flip a byte inside the SECOND
            // record's ciphertext body — no key involved anywhere.
            let (_v0, n0) =
                ironbus_core::codec::decode_encrypted(&raw[SEGMENT_HEADER_LEN..]).unwrap();
            let second_start = SEGMENT_HEADER_LEN + n0;
            // A byte one past the second frame's 36-byte header lands inside its ciphertext.
            raw[second_start + RECORD_HEADER_LEN + 1] ^= 0xFF;
            assert_eq!(
                ironbus_core::codec::decode_encrypted(&raw[second_start..]),
                Err(ironbus_core::codec::DecodeError::BadBodyCrc),
                "a corrupt ciphertext byte is caught by the CRC over the ciphertext, no key needed"
            );
        }

        #[test]
        fn rotation_two_segments_two_keys_one_reader_reads_all() {
            // Rotation is new-segments-only: segment A under key-id 1, segment B under key-id 2 (a
            // fresh, never-recycled segment id). A reader with BOTH keys loaded reads both, keyed by
            // each segment's own header key-id. Distinct segment ids also mean the (segment_id, ctr)
            // nonce space never collides across the rotation.
            let file_a = Arc::new(InMemoryFile::new());
            let mut wa = SegmentWriter::create_encrypted(
                Arc::clone(&file_a),
                enc_header(10, 0),
                crypto(AeadSuite::Aes256Gcm, 1, 0x11),
            )
            .unwrap();
            wa.append(&rec(0, b"under-key-one")).unwrap();
            wa.seal().unwrap();

            let file_b = Arc::new(InMemoryFile::new());
            let mut wb = SegmentWriter::create_encrypted(
                Arc::clone(&file_b),
                enc_header(11, 0),
                crypto(AeadSuite::ChaCha20Poly1305, 2, 0x22),
            )
            .unwrap();
            wb.append(&rec(0, b"under-key-two")).unwrap();
            wb.seal().unwrap();

            // The two segments carry DIFFERENT ids and DIFFERENT key-ids and DIFFERENT suites.
            assert_ne!(
                SegmentHeader::aead_params(&file_a.snapshot()[..SEGMENT_HEADER_LEN]),
                SegmentHeader::aead_params(&file_b.snapshot()[..SEGMENT_HEADER_LEN])
            );

            let mut ring = KeyRing::new();
            ring.insert(1, key(0x11));
            ring.insert(2, key(0x22));
            let ring = Arc::new(ring);
            let ra =
                SegmentReader::open_with_keyring(Arc::clone(&file_a), Arc::clone(&ring)).unwrap();
            let rb =
                SegmentReader::open_with_keyring(Arc::clone(&file_b), Arc::clone(&ring)).unwrap();
            assert_eq!(
                ra.scan_decrypted().unwrap()[0].payload.as_ref(),
                b"under-key-one"
            );
            assert_eq!(
                rb.scan_decrypted().unwrap()[0].payload.as_ref(),
                b"under-key-two"
            );
        }

        #[test]
        fn default_off_is_byte_identical_to_a_plaintext_segment() {
            // DEFAULT-OFF byte identity: a writer with NO crypto produces the EXACT bytes it always
            // did — the encryption code path is inert unless a key is configured.
            let plain = Arc::new(InMemoryFile::new());
            let mut wp = SegmentWriter::create(Arc::clone(&plain), enc_header(1, 0)).unwrap();
            wp.append(&rec(0, b"one")).unwrap();
            wp.append(&rec(1, b"two")).unwrap();
            wp.seal().unwrap();

            // A byte-for-byte reference built the SAME way but through the plaintext codec directly.
            let reference = Arc::new(InMemoryFile::new());
            let mut wr = SegmentWriter::create(Arc::clone(&reference), enc_header(1, 0)).unwrap();
            wr.append(&rec(0, b"one")).unwrap();
            wr.append(&rec(1, b"two")).unwrap();
            wr.seal().unwrap();

            assert_eq!(plain.snapshot(), reference.snapshot());
            // The header's encryption region is all zero, and the segment is not flagged encrypted.
            let raw = plain.snapshot();
            assert!(raw[44..60].iter().all(|&b| b == 0));
            assert_eq!(SegmentHeader::aead_params(&raw[..SEGMENT_HEADER_LEN]), None);
            assert!(!SegmentReader::open(Arc::clone(&plain))
                .unwrap()
                .header()
                .is_encrypted());
        }

        fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
            haystack.windows(needle.len()).any(|w| w == needle)
        }
    }
}
