// SPDX-License-Identifier: MIT OR Apache-2.0
//! A crash-safe checkpoint for small durable state (the committed consumer cursor, and
//! the resilience counters).
//!
//! The checkpoint is two fixed-size slots. Each write goes to the slot the sequence
//! number selects, alternating, and is CRC32C-protected over its sequence, length, and
//! payload. On recovery the higher-sequence slot whose CRC validates wins; a slot torn by
//! a crash mid-write fails its CRC and is ignored, so the previous slot survives. The
//! checkpoint may therefore regress to an earlier value after a crash, never to a torn or
//! invented one: for an at-least-once cursor that just means some already-processed
//! messages redeliver, which is safe. It never advances past a value that was not fully,
//! durably written. It does not regress to a value before the last one that was durably written either: a slot is only
//! written when the other one is on the disk, and it says which payload belongs to it ([`check`]).
//!
//! The per-slot payload cap is a const generic, so the same crash-safe machinery serves the
//! small cursor snapshot ([`MAX_PAYLOAD`], the default) and the slightly larger resilience-counter
//! snapshot ([`COUNTERS_PAYLOAD`], #98) without duplicating the dual-slot logic.
//!
//! A cursor that is too long for its slot goes after both of them ([`Checkpoint::write_long`]). The slot says where it is, and
//! has a short form of it.

use crate::fs::Filesystem;
use crate::io::{is_unreadable, RandomAccessFile, Reservation};
use crate::segment::StorageError;
use crate::written::BLOCK_BYTES;
use ironbus_core::segment::SegmentError;
use std::cmp::Reverse;

/// The most payload bytes the cursor checkpoint slot holds (the committed watermark plus the
/// acked-ahead set). Also the DEFAULT payload cap for a [`Checkpoint`], so the existing cursor
/// callers are unchanged.
pub const MAX_PAYLOAD: usize = 64;

/// The most bytes that the short form of a longer cursor can have ([`Checkpoint::write_long`]).
pub const MAX_SHORT_FORM: usize = MAX_PAYLOAD - TAIL_LEN;

/// How long the content of a slot of `counters.ckpt` can be (#98). The counters of the broker take 249 bytes now, so there is no room
/// for another one. A longer slot would be another layout, because the second slot begins after the first one.
pub const COUNTERS_PAYLOAD: usize = 256;

/// The per-slot payload cap for the durable per-message ATTEMPT-COUNT checkpoint (#358): the
/// in-flight `{offset -> attempt_count}` map a poison record's `MaxDeliver` count survives an
/// unclean restart through. The snapshot is a small header plus 12 bytes per in-flight offset, and
/// the in-flight set is bounded by `max_in_flight` per group, so the map is bounded too. At the
/// default `max_in_flight` of 1024 the snapshot is `9 + 1024 * 12` ~= 12 KiB; this 32 KiB cap holds
/// 2,729 counts. If there are more, the server keeps the highest ones, and the others begin at
/// attempt 1 again after a restart.
/// It stays under the slot's `u16` length field (65535), so a snapshot at the cap still frames.
pub const ATTEMPTS_PAYLOAD: usize = 32 * 1024;

/// The per-slot payload cap of `producer-seq.ckpt`, in which older versions of the broker saved the last number of each
/// producer (V2-M8, #638/#639). [`crate::producers`] only reads it now.
pub const PRODUCER_SEQ_PAYLOAD: usize = 60 * 1024;

/// The per-slot payload cap of `reap.ckpt`, in which older versions of the broker saved which records of the shared log no
/// longer count (#597). [`crate::shared_wal`] only reads it now.
pub const SHARED_WAL_REAP_PAYLOAD: usize = 60 * 1024;

/// The per-slot payload cap for the durable subject->stream BINDING TABLE checkpoint (#1106): the
/// full `(pattern -> stream)` registry, rewritten and fsynced on EVERY binding mutation BEFORE the
/// `BindSubject` ack, so an acked bind always survives a restart. Bindings mutate rarely (a bind is
/// an admin-scoped routing declaration), so
/// the full-table rewrite costs nothing at bind frequency and buys the simplest possible recovery:
/// decode one snapshot, rebuild the trie once. Each entry is `4 + pattern + 4 + stream name (<= 127)`
/// bytes — the codec length-prefixes BOTH the pattern and the stream name with a `u32`, so 8 bytes of
/// per-entry framing over a 9-byte-minimum entry (a 1-byte pattern bound to the default `""` stream).
/// After the 5-byte header (a version byte + a `u32` entry count), this 60 KiB cap (under the slot's
/// `u16` length field, like the other large checkpoints) holds ~6.8k worst-case minimal entries and
/// ~1400-1600 typical ones (a ~20-byte pattern + a ~12-byte stream name). Unlike the tolerant
/// cursor checkpoints, this payload is LOAD-BEARING for routing correctness (an acked bind silently
/// dropped would re-open the exact NoStream-after-restart gap #1106 closes), so a
/// CRC-valid-but-undecodable snapshot fails the open closed (see `ironbus-server`'s engine open);
/// the dual-slot discipline still means a TORN (never-acked) write reverts to the prior durable
/// table. A bind whose resulting snapshot would exceed the cap is REFUSED fail-closed with a typed
/// error and the previous table stays installed — never a torn or truncated snapshot.
pub const BINDINGS_PAYLOAD: usize = 60 * 1024;

/// The per-slot payload cap for the durable per-log COLD-SEGMENT MANIFEST (#643, V2-M10 tiered
/// storage): the set of offloaded sealed segments and their fetch-verification metadata, rewritten
/// and fsynced on every offload (BEFORE the local file is deleted) and every reap of a remote
/// segment. Each entry is a fixed 53 bytes (six `u64` fields + a `u32` CRC + a flags byte) after a
/// 9-byte header (magic + version + `u32` count), so this 60 KiB cap (under the slot's `u16` length
/// field like the other large checkpoints) holds ~1150 offloaded segments — at a 64 MiB default
/// segment size, ~70 GiB of tiered data per log. Like the shared-WAL reap floor and the binding
/// table (and UNLIKE the tolerant cursor family) the payload is LOAD-BEARING: an acked REMOTE
/// transition that a restart could not read back would strand a local-deleted segment, so a
/// CRC-valid-but-undecodable snapshot fails the log open closed (see [`crate::cold::ColdManifest`]);
/// the dual-slot discipline still reverts a TORN write to the prior durable manifest, which is
/// always consistent because a local file is unlinked only AFTER its manifest entry is durable. An
/// offload whose resulting manifest would exceed the cap is REFUSED fail-closed and the offload
/// simply does not advance — never a torn or truncated manifest.
pub const COLD_MANIFEST_PAYLOAD: usize = 60 * 1024;

const SEQ_LEN: usize = 8;
const LEN_LEN: usize = 2;
const CRC_LEN: usize = 4;
/// The fixed per-slot framing overhead (sequence + payload length + CRC), so a slot is
/// `SLOT_OVERHEAD + PAYLOAD_CAP` bytes.
const SLOT_OVERHEAD: usize = SEQ_LEN + LEN_LEN + CRC_LEN;

/// How many bytes of a slot say more about its payload ([`Tail`]), if that leaves them free. They are the last ones of its place. The
/// checksum of the slot does not cover them, because versions that do not know them check it, too.
const TAIL_LEN: usize = 4 + 4 + 4;

/// The payload of a slot: where it is in the file, its length, and its [`check`]. If it is in the slot itself, `at` and `len` are 0. In a
/// slot of an older version, `check` is 0 then, too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Tail {
    at: u32,
    len: u32,
    check: u32,
}

/// A checksum that says whether a slot and a payload belong together: the CRC-32C of the number of the slot, the last four bytes of the
/// payload, and the rest of it. It is never 0.
///
/// The order matters. Many payloads end with their own CRC-32C. Whatever such a payload says, the CRC-32C of anything with this payload
/// at its end only depends on how long it is, and on what is in front of it. So the checksum of the slot does not notice if a power
/// loss has left an older payload there, and only the new number is on the disk.
fn check(seq: u64, payload: &[u8]) -> u32 {
    let (rest, last) = payload.split_at(payload.len().saturating_sub(CRC_LEN));
    let parts = [&seq.to_le_bytes(), last, rest];
    let checksum = parts.into_iter().fold(0, crc32c::crc32c_append);
    checksum.max(1)
}

impl Tail {
    /// What a slot says. `unused` is what the payload has left of its place.
    fn decode(unused: &[u8]) -> Option<Tail> {
        let (_, bytes) = unused.split_last_chunk::<TAIL_LEN>()?;
        let number = |at: usize| {
            u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
        };
        let (at, len, check) = (number(0), number(4), number(8));
        Some(Tail { at, len, check })
    }

    fn encode(self) -> [u8; TAIL_LEN] {
        let mut bytes = [0; TAIL_LEN];
        bytes[..4].copy_from_slice(&self.at.to_le_bytes());
        bytes[4..8].copy_from_slice(&self.len.to_le_bytes());
        bytes[8..].copy_from_slice(&self.check.to_le_bytes());
        bytes
    }

    /// What it has, or `None` if that is not in the file, or the disk cannot read it any more. `seq` is the number of its slot.
    fn read<F: RandomAccessFile>(
        self,
        seq: u64,
        file: &F,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let is_there = u64::from(self.at) + u64::from(self.len) <= file.len()?;
        let (Ok(len), true) = (usize::try_from(self.len), is_there) else {
            return Ok(None);
        };
        let mut bytes = vec![0; len];
        match file.read_exact_at(&mut bytes, u64::from(self.at)) {
            // The first version that had tails wrote their plain CRC-32C.
            Ok(()) => Ok(Some(bytes)
                .filter(|bytes| [check(seq, bytes), crc32c::crc32c(bytes)].contains(&self.check))),
            Err(error) if is_unreadable(&error) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

/// The classification of a single slot (#1142). The key distinction the old `Option` lacked is
/// [`SlotDecode::Corrupt`] vs [`SlotDecode::Empty`]: a slot carrying a NONZERO sequence but failing
/// its length bound or CRC was WRITTEN (so its corruption is meaningful), whereas a zero-sequence or
/// short slot was never written. That separation is what lets [`SlotCheckpoint::open`] distinguish
/// provable external damage (both slots `Corrupt`) from a fresh/torn-first file.
enum SlotDecode {
    /// Never written: a zero sequence, or a slot from a short/truncated file.
    Empty,
    /// Written (nonzero sequence) but invalid: an out-of-range length or a CRC mismatch. A torn or
    /// bit-rotted slot.
    Corrupt,
    /// A fully valid slot.
    Valid(Slot),
}

struct Slot {
    seq: u64,
    payload: Vec<u8>,
    /// Where the whole payload is, if `payload` is only its short form.
    tail: Option<Tail>,
}

impl Slot {
    /// Reads the whole payload, if the slot has only the short form. Returns `false` if that is not possible. Then the slot keeps this
    /// form, and no longer says where the other one should be.
    fn get_whole<F: RandomAccessFile>(&mut self, file: &F) -> Result<bool, StorageError> {
        let Some(tail) = self.tail.take() else {
            return Ok(true);
        };
        let Some(payload) = tail.read(self.seq, file)? else {
            return Ok(false);
        };
        (self.payload, self.tail) = (payload, Some(tail));
        Ok(true)
    }
}

/// Reads `[seq, len, payload]` from a `CAP`-payload slot and classifies it. A nonzero sequence, an
/// in-range length, and a matching CRC over the meaningful bytes is [`SlotDecode::Valid`]; a zero
/// sequence or short slot is [`SlotDecode::Empty`] (never written); a nonzero sequence that then
/// fails its length bound or CRC is [`SlotDecode::Corrupt`] (written but torn/damaged).
fn decode_slot<const CAP: usize>(slot: &[u8]) -> SlotDecode {
    if slot.len() != SLOT_OVERHEAD + CAP {
        return SlotDecode::Empty; // a short/truncated file: treat as never-written
    }
    let seq = u64::from_le_bytes(slot[0..SEQ_LEN].try_into().expect("SEQ_LEN bytes present"));
    if seq == 0 {
        return SlotDecode::Empty; // sequence 0 means "never written"
    }
    // The slot carries a nonzero sequence, so it WAS written: any failure below is a written-but-
    // invalid (Corrupt) slot, distinct from a never-written one.
    let len = usize::from(u16::from_le_bytes(
        slot[SEQ_LEN..SEQ_LEN + LEN_LEN]
            .try_into()
            .expect("LEN_LEN bytes present"),
    ));
    if len > CAP {
        return SlotDecode::Corrupt;
    }
    let payload_start = SEQ_LEN + LEN_LEN;
    let crc_start = payload_start + CAP;
    let stored_crc = u32::from_le_bytes(
        slot[crc_start..crc_start + CRC_LEN]
            .try_into()
            .expect("CRC_LEN bytes present"),
    );
    // The CRC covers the sequence, the length field, and the meaningful payload bytes
    // (the padding and the CRC field itself are excluded).
    if crc32c::crc32c(&slot[0..payload_start + len]) != stored_crc {
        return SlotDecode::Corrupt;
    }
    let (payload, unused) = slot[payload_start..crc_start].split_at(len);
    let more = Tail::decode(unused);
    // Only a cursor can be too long for its slot.
    let is_long = |tail: &Tail| {
        CAP == MAX_PAYLOAD && tail.len > 0 && u64::from(tail.at) >= 2 * slot.len() as u64
    };
    let tail = more.filter(is_long);
    let stored_check = more.map_or(0, |more| more.check);
    if tail.is_none() && stored_check != 0 && stored_check != check(seq, payload) {
        return SlotDecode::Corrupt;
    }
    SlotDecode::Valid(Slot {
        seq,
        payload: payload.to_vec(),
        tail,
    })
}

/// A `payload` with a `tail` must leave [`TAIL_LEN`] bytes of its place free. If there is no `tail`, and it leaves them free, they have its
/// [`check`].
fn encode_slot<const CAP: usize>(seq: u64, payload: &[u8], tail: Option<Tail>) -> Vec<u8> {
    let mut slot = vec![0u8; SLOT_OVERHEAD + CAP];
    slot[0..SEQ_LEN].copy_from_slice(&seq.to_le_bytes());
    // payload.len() <= CAP is guaranteed by the caller, so this conversion fits.
    debug_assert!(payload.len() <= CAP, "encode_slot payload over cap");
    let len = payload.len();
    let len_field = u16::try_from(len).unwrap_or(u16::MAX);
    slot[SEQ_LEN..SEQ_LEN + LEN_LEN].copy_from_slice(&len_field.to_le_bytes());
    let payload_start = SEQ_LEN + LEN_LEN;
    slot[payload_start..payload_start + len].copy_from_slice(payload);
    let crc = crc32c::crc32c(&slot[0..payload_start + len]);
    let crc_start = payload_start + CAP;
    slot[crc_start..crc_start + CRC_LEN].copy_from_slice(&crc.to_le_bytes());
    if len + TAIL_LEN <= CAP {
        let (at, len, check) = (0, 0, check(seq, payload));
        let more = tail.unwrap_or(Tail { at, len, check });
        slot[crc_start - TAIL_LEN..crc_start].copy_from_slice(&more.encode());
    }
    slot
}

/// A two-slot crash-safe checkpoint over a [`RandomAccessFile`], with a const-generic per-slot
/// payload cap (`PAYLOAD_CAP`). Two concrete aliases are exported: [`Checkpoint`] (the cursor
/// checkpoint, [`MAX_PAYLOAD`]) and [`CountersCheckpoint`] (the resilience-counters checkpoint,
/// [`COUNTERS_PAYLOAD`], #98). Pinning the cap through an alias keeps every call site free of an
/// explicit const generic, so `Checkpoint::open` infers exactly as before the cap became generic.
#[derive(Debug)]
pub struct SlotCheckpoint<F: RandomAccessFile, const PAYLOAD_CAP: usize> {
    file: F,
    known: KnownSlots,
}

/// What a process knows of the file of a [`SlotCheckpoint`]. If it opens the file again for each write, it has to keep this in between
/// ([`SlotCheckpoint::open_again`]). The file does not say whether the last write has got to the disk, or is only in the memory of the
/// system, because its sync has failed.
#[derive(Clone, Copy, Debug)]
pub struct KnownSlots {
    next_seq: u64,
    /// Whether the file is as long as both slots.
    is_whole: bool,
    /// The tail of the last payload.
    tail: Option<Tail>,
    /// Whether the last payload was already there when the file was opened. If the broker was killed right after it had written it, the
    /// system may still have to put it on the disk.
    is_found: bool,
    /// Whether there is no payload.
    is_empty: bool,
    /// Whether each slot has its space on the disk, all of it.
    has_space: [bool; 2],
}

/// What has become of a payload of any length ([`Checkpoint::write_long`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written {
    /// It is on the disk.
    All,
    /// There was no space for it, so only its short form is on the disk.
    Short,
    /// There was no space for it, and the checkpoint still has the one before, which is better than the short form.
    Nothing,
}

/// The crash-safe checkpoint for the committed consumer cursor (the historical checkpoint): a
/// [`MAX_PAYLOAD`]-per-slot [`SlotCheckpoint`].
pub type Checkpoint<F> = SlotCheckpoint<F, MAX_PAYLOAD>;

/// The crash-safe checkpoint for the resilience COUNTERS (#98): a [`COUNTERS_PAYLOAD`]-per-slot
/// [`SlotCheckpoint`]. It is an OBSERVABILITY aid only: a torn or missing snapshot recovers as
/// all-zeros and never blocks broker startup or touches the durable log, cursors, or DLQ.
pub type CountersCheckpoint<F> = SlotCheckpoint<F, COUNTERS_PAYLOAD>;

/// The crash-safe checkpoint for the durable per-message ATTEMPT-COUNT map (#358): an
/// [`ATTEMPTS_PAYLOAD`]-per-slot [`SlotCheckpoint`]. It reuses the identical dual-slot CRC
/// discipline as the cursor and counters checkpoints, so a torn write reverts to the prior slot and
/// a torn or missing snapshot recovers as "no carried counts" (every in-flight message resumes at
/// attempt 1, the pre-#358 behavior) without ever blocking startup.
pub type AttemptsCheckpoint<F> = SlotCheckpoint<F, ATTEMPTS_PAYLOAD>;

/// The file `producer-seq.ckpt` of older versions (V2-M8, #638/#639): a [`PRODUCER_SEQ_PAYLOAD`]-per-slot
/// [`SlotCheckpoint`]. [`crate::producers`] only reads it now, and it saves the producers in files of its own.
pub type ProducerSeqCheckpoint<F> = SlotCheckpoint<F, PRODUCER_SEQ_PAYLOAD>;

/// The file `reap.ckpt` of older versions (#597): a [`SHARED_WAL_REAP_PAYLOAD`]-per-slot [`SlotCheckpoint`].
/// [`crate::shared_wal`] only reads it now, and has two files of its own.
pub type SharedWalReapCheckpoint<F> = SlotCheckpoint<F, SHARED_WAL_REAP_PAYLOAD>;

/// The crash-safe checkpoint for the durable subject->stream BINDING TABLE (#1106): a
/// [`BINDINGS_PAYLOAD`]-per-slot [`SlotCheckpoint`]. It reuses the identical dual-slot CRC
/// discipline as the other checkpoints — a torn (never-acked) write reverts to the prior durable
/// table — but, like the shared-WAL reap checkpoint and UNLIKE the tolerant cursor family, its
/// payload is LOAD-BEARING routing state: the write-then-ack discipline (the snapshot is fsynced
/// BEFORE the `BindSubject` ack) is what guarantees an acked bind still routes after a restart, so
/// a CRC-valid-but-undecodable snapshot fails the engine open closed rather than silently emptying
/// the routing table.
pub type BindingsCheckpoint<F> = SlotCheckpoint<F, BINDINGS_PAYLOAD>;

/// The crash-safe checkpoint for the durable per-log COLD-SEGMENT MANIFEST (#643, V2-M10 tiered
/// storage): a [`COLD_MANIFEST_PAYLOAD`]-per-slot [`SlotCheckpoint`]. It reuses the identical
/// dual-slot CRC discipline as the other checkpoints — a torn (never-committed) write reverts to the
/// prior durable manifest — and, like [`BindingsCheckpoint`], its payload is LOAD-BEARING: the
/// write-then-delete discipline (the manifest records a segment REMOTE and is fsynced BEFORE its
/// local file is unlinked) is what guarantees an offloaded segment is never stranded across a crash.
pub type ColdManifestCheckpoint<F> = SlotCheckpoint<F, COLD_MANIFEST_PAYLOAD>;

/// The classification a checkpoint file receives on [`SlotCheckpoint::open`] (#1142): the tri-state
/// that separates a value that recovered, a checkpoint that was never durably written, and one that
/// is EXTERNALLY DAMAGED (bit rot / a lost extent), which the old two-state `Option` collapsed into
/// the same `None` as a fresh file.
///
/// The distinction is provable from the dual-slot crash model. Each [`SlotCheckpoint::write`] touches
/// exactly one slot (`slot = seq % 2`), and only when the other one is on the disk, so a crash mid-write
/// tears AT MOST one slot; its sibling stays
/// either durable-valid or zero-sequence ("never written"). Therefore:
/// - a torn slot with a valid sibling recovers the sibling → [`RecoveredCheckpoint::Valid`];
/// - a torn FIRST write (one corrupt slot, the other still zero-sequence) → [`RecoveredCheckpoint::Empty`]
///   (a legitimate crash outcome, NOT damage);
/// - BOTH slots carrying a nonzero sequence yet BOTH failing their CRC is impossible from any crash,
///   so it is provably external damage → [`RecoveredCheckpoint::Damaged`].
///
/// `Damaged` is DETECTABLE (distinguishable from a fresh/absent file) but, per #1142, non-fatal by
/// default: the caller surfaces it (a `warn!` + the `ironbus_checkpoint_damaged_total{artifact}`
/// counter via [`record_checkpoint_damage`]) and then recovers as empty, turning a formerly SILENT
/// empty-recovery into a LOUD, observable data-availability event without turning it into a
/// broker-won't-start regression.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveredCheckpoint {
    /// A fully-valid slot recovered this payload (the highest durable sequence).
    Valid(Vec<u8>),
    /// No slot was ever durably written: a fresh, absent, or short file, OR exactly one slot torn by
    /// a crash with no valid sibling (a torn first write). Recover as empty; NOT an error, no warning.
    Empty,
    /// Both slots carry a nonzero sequence yet both fail their CRC — impossible from any crash, so
    /// EXTERNAL damage. Surfaced (warn + metric) and then recovered as empty by the caller.
    Damaged,
}

impl RecoveredCheckpoint {
    /// The recovered payload if a valid slot was found, else `None`. Both `Empty` and `Damaged` map
    /// to `None` (the pre-#1142 behavior), so a call site that only needs the value — and observes
    /// damage separately, or is a write-handle re-open where a prior read already observed it — reads
    /// exactly as before.
    #[must_use]
    pub fn into_option(self) -> Option<Vec<u8>> {
        match self {
            RecoveredCheckpoint::Valid(payload) => Some(payload),
            RecoveredCheckpoint::Empty | RecoveredCheckpoint::Damaged => None,
        }
    }

    /// Whether the file was classified as externally damaged (both slots nonzero-seq, both CRC-bad).
    #[must_use]
    pub fn is_damaged(&self) -> bool {
        matches!(self, RecoveredCheckpoint::Damaged)
    }
}

/// The bounded, append-only vocabulary of on-disk checkpoint artifacts, for the
/// `ironbus_checkpoint_damaged_total{artifact}` counter (#1142). One label per [`SlotCheckpoint`]
/// consumer, mirroring the frozen [`crate::loss::ReasonCode`]-style discipline: a new variant goes at
/// the END so the counter-array index order never shifts. The label strings are frozen alongside the
/// metric name (a rename is a gated taxonomy change).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointArtifact {
    /// A consumer-cursor checkpoint (`cursor.ckpt` / `cursor-<hex>.ckpt`).
    Cursor,
    /// A durable per-message attempt-count checkpoint (`attempts*.ckpt`, #358).
    Attempts,
    /// The resilience-counters observability checkpoint (`counters.ckpt`, #98).
    Counters,
    /// What is saved of the producers that number their messages (V2-M8): both of `producers-0.ckpt` and
    /// `producers-1.ckpt`, or the file of older versions, `producer-seq.ckpt`.
    ProducerSeq,
    /// The shared-WAL reap (demux-floor) checkpoint (#597): both of `reap-0.ckpt` and `reap-1.ckpt`, or the file of older
    /// versions, `reap.ckpt`.
    SharedWalReap,
    /// The subject->stream binding-table checkpoint (`bindings.ckpt`, #1106).
    Bindings,
    /// The per-log cold-segment manifest checkpoint (`cold-manifest.ckpt`, #643 tiered storage).
    ColdManifest,
    /// How much the broker has written to its disk on one day (`written.ckpt`, #118).
    Written,
}

impl CheckpointArtifact {
    /// Every artifact in a fixed order; the index into the damage-counter array. Append-only.
    pub const ALL: [CheckpointArtifact; 8] = [
        CheckpointArtifact::Cursor,
        CheckpointArtifact::Attempts,
        CheckpointArtifact::Counters,
        CheckpointArtifact::ProducerSeq,
        CheckpointArtifact::SharedWalReap,
        CheckpointArtifact::Bindings,
        CheckpointArtifact::ColdManifest,
        CheckpointArtifact::Written,
    ];

    /// This artifact's index into [`CheckpointArtifact::ALL`]. A total match in `ALL` order, so it is
    /// infallible and stays in sync with the array.
    #[must_use]
    pub fn index(self) -> usize {
        match self {
            CheckpointArtifact::Cursor => 0,
            CheckpointArtifact::Attempts => 1,
            CheckpointArtifact::Counters => 2,
            CheckpointArtifact::ProducerSeq => 3,
            CheckpointArtifact::SharedWalReap => 4,
            CheckpointArtifact::Bindings => 5,
            CheckpointArtifact::ColdManifest => 6,
            CheckpointArtifact::Written => 7,
        }
    }

    /// The frozen Prometheus `artifact` label value.
    #[must_use]
    pub fn metric_label(self) -> &'static str {
        match self {
            CheckpointArtifact::Cursor => "cursor",
            CheckpointArtifact::Attempts => "attempts",
            CheckpointArtifact::Counters => "counters",
            CheckpointArtifact::ProducerSeq => "producer_seq",
            CheckpointArtifact::SharedWalReap => "shared_wal_reap",
            CheckpointArtifact::Bindings => "bindings",
            CheckpointArtifact::ColdManifest => "cold_manifest",
            CheckpointArtifact::Written => "written",
        }
    }
}

/// The process-wide, monotonic `ironbus_checkpoint_damaged_total{artifact}` counter store (#1142),
/// one cell per [`CheckpointArtifact`]. Damage is detected at OPEN time, spread across several crates
/// (the engine, the shared WAL), so a process-global is the low-coupling place to accumulate it
/// without threading a return through every open signature;
/// it is exactly Prometheus counter semantics (a monotonic, process-lifetime total for the one broker
/// this process is). It is NOT part of any durable snapshot, so the on-disk formats are unchanged.
// Eight explicit cells (MSRV 1.78 predates inline-const array repeat).
static CHECKPOINT_DAMAGED: [core::sync::atomic::AtomicU64; CheckpointArtifact::ALL.len()] = [
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
    core::sync::atomic::AtomicU64::new(0),
];

/// Records one externally-damaged-checkpoint detection for `artifact`, bumping the monotonic
/// `ironbus_checkpoint_damaged_total{artifact}` counter (#1142). Saturating; safe to call from any
/// crate/thread on the recovery-read path.
pub fn record_checkpoint_damage(artifact: CheckpointArtifact) {
    CHECKPOINT_DAMAGED[artifact.index()].fetch_add(1, core::sync::atomic::Ordering::Relaxed);
}

/// The current `ironbus_checkpoint_damaged_total{artifact}` value for `artifact` (#1142), for the
/// `/metrics` render and tests.
#[must_use]
pub fn checkpoint_damaged_total(artifact: CheckpointArtifact) -> u64 {
    CHECKPOINT_DAMAGED[artifact.index()].load(core::sync::atomic::Ordering::Relaxed)
}

impl<F: RandomAccessFile, const PAYLOAD_CAP: usize> SlotCheckpoint<F, PAYLOAD_CAP> {
    /// Bytes per slot for this cap: sequence, payload length, payload, CRC.
    const SLOT_LEN: usize = SLOT_OVERHEAD + PAYLOAD_CAP;
    /// The whole checkpoint file is two slots.
    const FILE_LEN: u64 = (Self::SLOT_LEN * 2) as u64;

    /// Opens the checkpoint in the file `name` of `fs`, as [`open`](Self::open) does it.
    ///
    /// If the files must be whole ([`Filesystem::must_be_whole`]), one damaged slot is enough to refuse it. What is in the other one
    /// may be older, and no crash can be the reason: a node of a cluster makes the changes of its log again after one, and a write to a
    /// slot is one of them, never a part of one.
    ///
    /// # Errors
    /// As [`open`](Self::open), or [`StorageError::NotWhole`].
    pub fn open_in<Fs: Filesystem<File = F>>(
        fs: &Fs,
        name: &str,
    ) -> Result<(SlotCheckpoint<F, PAYLOAD_CAP>, RecoveredCheckpoint), StorageError> {
        let (checkpoint, recovered, is_damaged) = Self::read(fs.open(name)?)?;
        if is_damaged && fs.must_be_whole() {
            let text = format!("{name} in {} is damaged", fs.location());
            return Err(StorageError::not_whole(fs, text));
        }
        Ok((checkpoint, recovered))
    }

    /// Opens a checkpoint file, reading both slots to CLASSIFY it (#1142): the higher-sequence valid
    /// slot recovers as [`RecoveredCheckpoint::Valid`]; a fresh/absent/short file — or a torn first
    /// write with no valid sibling — recovers as [`RecoveredCheckpoint::Empty`]; and a file whose BOTH
    /// slots carry a nonzero sequence yet BOTH fail their CRC recovers as [`RecoveredCheckpoint::Damaged`]
    /// (provable external damage — impossible from any crash, since a write touches one slot).
    ///
    /// The caller owns the file's existence: it must create the file (e.g. via
    /// [`crate::fs::Filesystem::create_new`]) and fsync the parent directory (so the file
    /// survives a power loss right after creation) before opening it here.
    ///
    /// # Errors
    /// Propagates an IO error.
    pub fn open(
        file: F,
    ) -> Result<(SlotCheckpoint<F, PAYLOAD_CAP>, RecoveredCheckpoint), StorageError> {
        let (checkpoint, recovered, _) = Self::read(file)?;
        Ok((checkpoint, recovered))
    }

    /// Does what [`open`](Self::open) says, and also returns whether a slot is damaged.
    fn read(file: F) -> Result<(Self, RecoveredCheckpoint, bool), StorageError> {
        let slot_len = Self::SLOT_LEN;
        let len = file.len()?;
        let mut buf = vec![0u8; slot_len * 2];
        if len >= Self::FILE_LEN {
            file.read_exact_at(&mut buf, 0)?;
        }
        let a = decode_slot::<PAYLOAD_CAP>(&buf[0..slot_len]);
        let b = decode_slot::<PAYLOAD_CAP>(&buf[slot_len..slot_len * 2]);
        // Whether each slot was WRITTEN-but-invalid, captured before the by-value match consumes them.
        // Both slots corrupt is the external-damage signature (see below).
        let is_corrupt = [&a, &b].map(|slot| matches!(slot, SlotDecode::Corrupt));
        // The first time, a slot is written as a whole.
        let has_space = [&a, &b].map(|slot| !matches!(slot, SlotDecode::Empty));
        let both_corrupt = is_corrupt == [true, true];
        // The higher valid sequence wins; a torn slot with a valid sibling recovers the sibling.
        let valid = [a, b].into_iter().filter_map(|slot| match slot {
            SlotDecode::Valid(slot) => Some(slot),
            SlotDecode::Empty | SlotDecode::Corrupt => None,
        });
        let mut valid: Vec<Slot> = valid.collect();
        valid.sort_by_key(|slot| Reverse(slot.seq));
        // The same goes for a slot whose payload has not got to the disk as a whole. It was not written over the one of the other slot.
        // If neither is there, the newest short form counts.
        let mut whole = None;
        for (at, slot) in valid.iter_mut().enumerate() {
            if whole.is_none() && slot.get_whole(&file)? {
                whole = Some(at);
            }
        }
        let is_damaged =
            is_corrupt.contains(&true) || !matches!((valid.len(), whole), (0, _) | (_, Some(0)));
        let best = valid.into_iter().nth(whole.unwrap_or(0));
        let is_found = best.is_some();
        let (next_seq, recovered, tail) = if let Some(Slot { seq, payload, tail }) = best {
            (
                seq.checked_add(1).ok_or(StorageError::SegmentFull)?,
                RecoveredCheckpoint::Valid(payload),
                tail,
            )
        } else {
            // No valid slot. Each `write` touches exactly one slot (`slot = seq % 2`), and only if the
            // other one is on the disk, so a crash
            // tears AT MOST one slot while its sibling stays durable-valid or zero-sequence. Both
            // slots carrying a nonzero sequence yet both failing CRC is therefore IMPOSSIBLE from any
            // crash — it is provable external damage (bit rot / a lost extent), and is distinguishable
            // from a fresh/absent file or a torn first write (one corrupt slot, one still zero-seq),
            // which stay `Empty`. Damage recovers as empty here too (the caller surfaces it loudly);
            // `next_seq` starts at 1 so the next two writes heal both slots.
            let recovered = if both_corrupt {
                RecoveredCheckpoint::Damaged
            } else {
                RecoveredCheckpoint::Empty
            };
            (1, recovered, None)
        };
        let known = KnownSlots {
            next_seq,
            is_whole: len >= Self::FILE_LEN,
            tail,
            is_found,
            is_empty: !is_found,
            has_space,
        };
        Ok((SlotCheckpoint { file, known }, recovered, is_damaged))
    }

    /// Opens the file again to write to it. `known` is what this process knows of it ([`SlotCheckpoint::known`]), or `None` if it has not
    /// had it open yet.
    ///
    /// # Errors
    /// An IO error.
    pub fn open_again(file: F, known: Option<KnownSlots>) -> Result<Self, StorageError> {
        let Some(mut known) = known else {
            return Ok(Self::open(file)?.0);
        };
        if file.len()? < Self::FILE_LEN {
            // Nothing has been written to it yet, or somebody has removed it, and it is a new one.
            known.begin_anew();
        }
        Ok(SlotCheckpoint { file, known })
    }

    /// What this process knows of the file, for [`SlotCheckpoint::open_again`]. It is important to keep it if a write has failed, too.
    #[must_use]
    pub fn known(&self) -> KnownSlots {
        self.known
    }

    /// Reserves the space for both slots, if the file is not that long yet, so that the checkpoint can still be
    /// written when the disk is full. If that is not possible, the first write to each slot takes its space.
    pub fn reserve(&mut self) {
        if !self.known.is_whole {
            // The file gets zeros, which are slots that were never written.
            let reserved = self.file.preallocate(Self::FILE_LEN);
            self.known.is_whole = reserved.is_ok();
            if reserved.is_ok_and(|reservation| reservation != Reservation::Nothing) {
                self.known.has_space = [true; 2];
            }
        }
    }

    /// Durably writes a new checkpoint payload (fsync). The previous value remains intact
    /// in the other slot until this one is durable, so a crash mid-write never loses it.
    ///
    /// # Errors
    /// Returns [`StorageError::Segment`] with [`SegmentError::Truncated`] if the payload
    /// exceeds `PAYLOAD_CAP`, or an IO error.
    pub fn write(&mut self, payload: &[u8]) -> Result<(), StorageError> {
        self.keep_found()?;
        self.write_slot(payload, None)
    }

    /// Makes sure that the payload that was there when the file was opened is on the disk. Each write does this first, because the next
    /// payload is written over the one before it. So if the power failed then, neither would be left.
    ///
    /// # Errors
    /// An IO error. The next call tries it again.
    pub fn keep_found(&mut self) -> Result<(), StorageError> {
        if self.known.is_found {
            self.file.sync_all()?;
            self.known.is_found = false;
        }
        Ok(())
    }

    fn write_slot(&mut self, payload: &[u8], tail: Option<Tail>) -> Result<(), StorageError> {
        if payload.len() > PAYLOAD_CAP {
            return Err(StorageError::Segment(SegmentError::Truncated));
        }
        let seq = self.known.next_seq;
        let which = usize::from(seq % 2 == 1);
        let offset = (which * Self::SLOT_LEN) as u64;
        let slot = encode_slot::<PAYLOAD_CAP>(seq, payload, tail);
        self.reserve();
        // What is after the payload and before these last bytes does not count, and it can be a lot.
        let (start, end) = (
            SEQ_LEN + LEN_LEN + payload.len(),
            slot.len() - TAIL_LEN - CRC_LEN,
        );
        if self.known.has_space[which] && start as u64 + BLOCK_BYTES <= end as u64 {
            self.file.write_all_at(&slot[..start], offset)?;
            self.file.write_all_at(&slot[end..], offset + end as u64)?;
        } else {
            self.file.write_all_at(&slot, offset)?;
            self.known.has_space[which] = true;
        }
        self.file.sync_all()?;
        self.known.next_seq = seq.checked_add(1).ok_or(StorageError::SegmentFull)?;
        (self.known.tail, self.known.is_empty) = (tail, false);
        Ok(())
    }

    /// Empties the checkpoint. Whoever opens it after that finds nothing, as in a new one.
    ///
    /// What is written later still counts as newer than everything before.
    ///
    /// # Errors
    /// An IO error. Then the next start may still find what there was.
    pub fn clear(&mut self) -> Result<(), StorageError> {
        self.known.begin_anew();
        self.file.set_len(0)?;
        self.file.sync_all()?;
        self.reserve();
        Ok(())
    }
}

impl KnownSlots {
    /// The file is empty now.
    fn begin_anew(&mut self) {
        // As in a new one, the next write goes to the second slot, so the file has its whole length after it. A start would
        // not read a shorter one, and the file system may not be able to reserve the space.
        self.next_seq |= 1;
        (self.is_whole, self.is_found, self.is_empty, self.tail) = (false, false, true, None);
        self.has_space = [false; 2];
    }
}

impl<F: RandomAccessFile> Checkpoint<F> {
    /// Writes a `payload` of any length, as [`write`](Self::write) does it. If it has more than [`MAX_SHORT_FORM`] bytes, it goes after
    /// the slots. Whoever opens the checkpoint gets all of it then, too. Only a version that does not know long payloads gets the `short`
    /// form.
    ///
    /// If there is no space for all of it now, everybody gets the short form. But that can say less than the payload that the checkpoint
    /// has now. So if the caller does not know that it `is_short_better`, that one stays.
    ///
    /// # Errors
    /// As [`write`](Self::write). `short` may have [`MAX_SHORT_FORM`] bytes.
    pub fn write_long(
        &mut self,
        payload: &[u8],
        short: &[u8],
        is_short_better: bool,
    ) -> Result<Written, StorageError> {
        if short.len() > MAX_SHORT_FORM {
            return Err(StorageError::Segment(SegmentError::Truncated));
        }
        self.keep_found()?;
        if payload.len() <= MAX_SHORT_FORM {
            return self.write_slot(payload, None).map(|()| Written::All);
        }
        let tail = self.write_tail(payload);
        if tail.is_some() && self.write_slot(short, tail).is_ok() {
            return Ok(Written::All);
        }
        if !is_short_better && !self.known.is_empty {
            // Nothing was written over that one, neither over its slot nor over its tail. If the new payload has got to the disk all the
            // same, a start finds the new one.
            return Ok(Written::Nothing);
        }
        // Some file systems only say at the sync that they have no space. Then what it was about has to be written again.
        self.write_slot(short, None)?;
        Ok(Written::Short)
    }

    /// Writes a tail, but not over the last one. That one counts until the slot of this one is on the disk.
    fn write_tail(&mut self, payload: &[u8]) -> Option<Tail> {
        let len = u32::try_from(payload.len()).ok()?;
        let start = u32::try_from(Self::FILE_LEN).ok()?;
        let at = match self.known.tail {
            Some(last) if last.at - start < len => last.at.checked_add(last.len)?,
            _ => start,
        };
        let check = check(self.known.next_seq, payload);
        let written = self.file.write_all_at(payload, u64::from(at));
        written.is_ok().then_some(Tail { at, len, check })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::{Filesystem, InMemoryFs};
    use crate::io::InMemoryFile;
    use crate::limited::LimitedFs;
    use crate::sim::{seeds, SplitMix64};
    use ironbus_core::cursor::AckCursor;
    use ironbus_core::types::Offset;
    use proptest::prelude::*;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    // These tests exercise the DEFAULT (cursor) payload cap, so they bind the const-generic slot
    // helpers and length constants at `MAX_PAYLOAD` for the byte-offset arithmetic below.
    const SLOT_LEN: usize = SLOT_OVERHEAD + MAX_PAYLOAD;
    const CHECKPOINT_LEN: u64 = (SLOT_LEN * 2) as u64;

    fn decode_slot(slot: &[u8]) -> Option<(u64, Vec<u8>)> {
        match super::decode_slot::<MAX_PAYLOAD>(slot) {
            SlotDecode::Valid(slot) => Some((slot.seq, slot.payload)),
            SlotDecode::Empty | SlotDecode::Corrupt => None,
        }
    }

    fn encode_slot(seq: u64, payload: &[u8]) -> Vec<u8> {
        super::encode_slot::<MAX_PAYLOAD>(seq, payload, None)
    }

    fn fresh() -> Arc<InMemoryFile> {
        Arc::new(InMemoryFile::new())
    }

    fn reopen(file: &Arc<InMemoryFile>) -> Option<Vec<u8>> {
        let cp: (Checkpoint<Arc<InMemoryFile>>, _) = Checkpoint::open(Arc::clone(file)).unwrap();
        cp.1.into_option()
    }

    /// The tri-state classification a reopen produces, for the #1142 damage tests.
    fn reopen_state(file: &Arc<InMemoryFile>) -> RecoveredCheckpoint {
        let cp: (Checkpoint<Arc<InMemoryFile>>, _) = Checkpoint::open(Arc::clone(file)).unwrap();
        cp.1
    }

    #[test]
    fn a_fresh_checkpoint_recovers_nothing() {
        assert_eq!(reopen(&fresh()), None);
    }

    /// The other slot could be older. A crash is no reason for a damaged one there: a node of a cluster makes its changes again.
    #[test]
    fn one_damaged_slot_is_enough_to_refuse_files_that_must_be_whole() {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let open = || Checkpoint::open_in(&fs, "a").map(|(_, state)| state);
        fs.create_new("a").unwrap();
        for must_be_whole in [false, true] {
            control.set_must_be_whole(must_be_whole);
            assert_eq!(open().unwrap(), RecoveredCheckpoint::Empty);
        }
        let (mut checkpoint, _) = Checkpoint::open_in(&fs, "a").unwrap();
        for (count, payload) in [b"one", b"two", b"six"].into_iter().enumerate() {
            checkpoint.write(payload).unwrap();
            let intact = fs.inner().open("a").unwrap().snapshot();
            // Which slot has been written at least once?
            for slot in (0..2).filter(|slot| count > 0 || *slot == 1) {
                let file = fs.inner().open("a").unwrap();
                file.write_all_at(&[0xff; 20], slot * SLOT_LEN as u64)
                    .unwrap();
                let error = open().unwrap_err();
                assert_eq!(error.to_string(), "a in memory is damaged");
                assert!(matches!(error, StorageError::NotWhole(_)));
                control.set_must_be_whole(false);
                open().unwrap();
                control.set_must_be_whole(true);
                file.write_all_at(&intact, 0).unwrap();
            }
            let expected = RecoveredCheckpoint::Valid(payload.to_vec());
            assert_eq!(open().unwrap(), expected);
        }
    }

    #[test]
    fn write_then_reopen_round_trips() {
        let file = fresh();
        let (mut cp, recovered) = Checkpoint::open(Arc::clone(&file)).unwrap();
        assert_eq!(recovered, RecoveredCheckpoint::Empty);
        cp.write(b"hello").unwrap();
        assert_eq!(reopen(&file), Some(b"hello".to_vec()));
    }

    /// The first write goes to the second slot. The next one would need space for the first slot, which a file
    /// system can leave out until then.
    #[test]
    fn a_checkpoint_has_the_space_for_both_slots_before_it_is_written() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        assert_eq!(file.preallocated_to(), 0);
        cp.write(b"one").unwrap();
        assert_eq!(file.preallocated_to(), CHECKPOINT_LEN);

        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), CHECKPOINT_LEN);
        let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
        cp.reserve();
        assert_eq!(disk.free(), 0);
        for payload in [b"one", b"two", b"six"] {
            let (_, state) = Checkpoint::open(fs.open("a").unwrap()).unwrap();
            assert_ne!(state, RecoveredCheckpoint::Damaged);
            cp.write(payload).unwrap();
            let (_, state) = Checkpoint::open(fs.open("a").unwrap()).unwrap();
            assert_eq!(state, RecoveredCheckpoint::Valid(payload.to_vec()));
        }
    }

    #[test]
    fn a_checkpoint_can_be_written_once_there_is_space() {
        let inner = InMemoryFs::new();
        let (fs, disk) = LimitedFs::new(inner.clone(), 1);
        let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
        for _ in 0..2 {
            let refused = cp.write(b"one").unwrap_err();
            assert!(matches!(refused, StorageError::DiskFull(_)), "{refused}");
        }
        let (_, state) = Checkpoint::open(fs.open("a").unwrap()).unwrap();
        assert_eq!(state, RecoveredCheckpoint::Empty);
        disk.set_free(CHECKPOINT_LEN);
        cp.write(b"two").unwrap();
        // It has tried again to reserve the space.
        let file = inner.open("a").unwrap();
        assert_eq!(file.preallocated_to(), CHECKPOINT_LEN);
        disk.set_free(0);
        cp.write(b"six").unwrap();
        let (_, state) = Checkpoint::open(fs.open("a").unwrap()).unwrap();
        assert_eq!(state, RecoveredCheckpoint::Valid(b"six".to_vec()));
    }

    /// Nothing is left, not even after a power loss. Then it can be written as before, also where the file system cannot
    /// reserve space. This one only notes that it should.
    #[test]
    fn a_cleared_checkpoint_is_like_a_new_one() {
        for writes in 0..4 {
            let file = fresh();
            let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
            for number in 0..writes {
                cp.write(&[number]).unwrap();
            }
            cp.clear().unwrap();
            assert!(file.durable_snapshot().is_empty(), "{writes}");
            for payload in [b"one", b"two", b"six"] {
                cp.write(payload).unwrap();
                assert_eq!(reopen(&file), Some(payload.to_vec()), "{writes}");
            }
        }
    }

    /// It keeps its space, so it can still be written when the disk is full.
    #[test]
    fn a_cleared_checkpoint_has_its_space() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), CHECKPOINT_LEN);
        let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
        cp.write(b"one").unwrap();
        cp.clear().unwrap();
        assert_eq!(disk.free(), 0);
    }

    /// If the disk refuses to clear it, it can still be written, and that counts as newer than what may be left.
    #[test]
    fn a_checkpoint_that_cannot_be_cleared_can_still_be_written() {
        for writes in 0..4 {
            for is_cut in [false, true] {
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
                for number in 0..writes {
                    cp.write(&[number]).unwrap();
                }
                if is_cut {
                    control.set_fail_sync(true);
                } else {
                    control.fail_change_on(1);
                }
                cp.clear().unwrap_err();
                control.set_fail_sync(false);
                for payload in [b"one", b"two", b"six"] {
                    cp.write(payload).unwrap();
                    let (_, found) = Checkpoint::open(fs.open("a").unwrap()).unwrap();
                    assert_eq!(found.into_option(), Some(payload.to_vec()), "{writes}");
                }
            }
        }
    }

    /// A payload that does not fit in a slot, and its short form.
    fn long(number: u8, len: usize) -> (Vec<u8>, Vec<u8>) {
        (vec![number; len], vec![number; MAX_SHORT_FORM])
    }

    /// What a version finds that does not know long payloads. It only reads the slots.
    fn reopen_as_older_version(file: &Arc<InMemoryFile>) -> Option<Vec<u8>> {
        let slots = file.snapshot()[..SLOT_LEN * 2].to_vec();
        let slots = [&slots[..SLOT_LEN], &slots[SLOT_LEN..]].map(decode_slot);
        slots
            .into_iter()
            .flatten()
            .max()
            .map(|(_, payload)| payload)
    }

    /// The file does not get longer for ever, although a new payload is not written over the last one.
    #[test]
    fn a_payload_can_have_any_length() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        let mut number = 0;
        for round in 0..20 {
            for len in [5000, 53, 300, 299, 301, 7, 52, 5000, 4999, 5000, 5000] {
                number = number % 250 + 1;
                let (payload, mut short) = long(number, len);
                assert_eq!(cp.write_long(&payload, &short, true).unwrap(), Written::All);
                short.truncate(len);
                assert_eq!(reopen(&file), Some(payload), "{round}, {len}");
                assert_eq!(reopen_as_older_version(&file), Some(short));
                if number % 3 == 0 && round % 2 == 0 {
                    cp.write(&[number]).unwrap();
                    assert_eq!(reopen(&file), Some(vec![number]), "{round}, {len}");
                }
                if number % 4 == 0 {
                    cp = Checkpoint::open(Arc::clone(&file)).unwrap().0;
                }
            }
        }
        assert!(file.len().unwrap() <= CHECKPOINT_LEN + 3 * 5000);
        cp.clear().unwrap();
        assert_eq!(reopen(&file), None);
        let refused = cp.write_long(&[1; 100], &[1; MAX_SHORT_FORM + 1], true);
        assert!(matches!(
            refused,
            Err(StorageError::Segment(SegmentError::Truncated))
        ));
    }

    /// Somebody has removed the file, and a new one takes its place. A start finds what is in that one, whichever slot was next.
    #[test]
    fn a_new_file_begins_anew() {
        for (saves, len) in [(1, 7), (2, 7), (1, 100), (2, 100)] {
            let mut cp = Checkpoint::open(fresh()).unwrap().0;
            for _ in 0..saves {
                cp.write(b"before").unwrap();
            }
            let file = fresh();
            let mut cp = Checkpoint::open_again(Arc::clone(&file), Some(cp.known())).unwrap();
            let (payload, short) = long(1, len);
            assert_eq!(cp.write_long(&payload, &short, true).unwrap(), Written::All);
            assert_eq!(reopen(&file), Some(payload), "{saves}, {len}");
        }
    }

    /// Whether the byte at a place has got to the disk, if the slots end at the second number.
    type IsThere = fn(usize, usize) -> bool;

    /// Two processes are killed while they save something, one after the other, and then the power fails. What the second one has found was
    /// maybe not on the disk yet. It has to be there before the next save goes over the one before it, also if that does not work at once.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn what_was_found_is_safe_before_the_next_save() {
        for course in 0..256 {
            let (len, has_failed) = ([7, 100][course % 2], course / 2 % 2 == 1);
            let (first, second) = (course / 4 % 8, course / 32);
            for written in 0..20 {
                let disk = InMemoryFs::new();
                disk.create_new("a").unwrap();
                disk.sync_dir().unwrap();
                let mut saved = 0;
                for (number, changes) in [(1, 100), (2, 100), (3, first), (4, second)] {
                    let (fs, control) = FaultFs::new(disk.clone());
                    let (mut cp, _) = Checkpoint::open_in(&fs, "a").unwrap();
                    let (payload, short) = long(number, len);
                    let mut save = || match number % 2 {
                        0 if len == 7 => cp.write(&payload).is_ok(),
                        _ => cp.write_long(&payload, &short, true).is_ok(),
                    };
                    if number == 4 && has_failed {
                        control.fail_sync_on(1);
                        assert!(!save());
                    }
                    control.stop_after(control.change_count() + changes as u64);
                    if save() {
                        saved = number;
                    }
                }
                disk.simulate_power_loss_with(written);
                let (_, found) = Checkpoint::open_in(&disk, "a").unwrap();
                let found = found.into_option().map(|payload| payload[0]);
                let is_right = found >= Some(saved);
                assert!(is_right, "{course}, {written}: {found:?}, {saved}");
            }
        }
    }

    /// Whatever part of a save has got to the disk: the payload before it is still there, or this one is, and that as a whole. Only if there
    /// was nothing before, the short form can be all there is.
    #[test]
    fn a_crash_in_the_middle_of_a_save_costs_no_long_payload() {
        let lens = [0, 7, 100, 200, 300];
        for (first, second) in lens.iter().flat_map(|a| lens.iter().map(move |b| (*a, *b))) {
            for before_that in [false, true] {
                let file = fresh();
                let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
                let mut save = |number: u8, len: usize| {
                    let (payload, short) = long(number, len);
                    match len {
                        0 => None,
                        7 => cp.write(&payload).ok().map(|()| payload),
                        _ => {
                            let written = cp.write_long(&payload, &short, true);
                            written.ok().map(|_| payload)
                        }
                    }
                };
                if before_that {
                    save(1, 150).unwrap();
                }
                let old = save(2, first).or_else(|| before_that.then(|| long(1, 150).0));
                let mut before = file.snapshot();
                let new = save(3, second);
                let after = file.snapshot();
                before.resize(after.len().max(before.len()), 0);

                let slots = SLOT_LEN * 2;
                let parts: [(&str, IsThere); 6] = [
                    ("the tail", |at, slots| at >= slots),
                    ("a part of the tail", |at, slots| at >= slots && at % 2 == 0),
                    ("the slot", |at, slots| at < slots),
                    ("a part of the slot", |at, slots| at < slots && at % 2 == 0),
                    ("the tail and a part of the slot", |at, slots| {
                        at >= slots || at % 2 == 0
                    }),
                    ("a part of the tail and the slot", |at, slots| {
                        at < slots || at % 2 == 0
                    }),
                ];
                for (what, is_there) in parts {
                    let mixed = before.iter().zip(&after).enumerate();
                    let mixed =
                        mixed.map(|(at, (old, new))| if is_there(at, slots) { *new } else { *old });
                    let found = fresh();
                    found.write_all_at(&mixed.collect::<Vec<_>>(), 0).unwrap();
                    let state = reopen_state(&found);
                    assert!(!state.is_damaged());
                    let short = old.is_none().then(|| long(3, second).1);
                    let state = state.into_option();
                    let is_right = state == old || state == new || state == short;
                    assert!(
                        is_right,
                        "{first}, {second}, {before_that}, {what}: {state:?}"
                    );
                    // It can be saved again, and is whole then. If that is interrupted, too, nothing changes.
                    let (mut cp, _) = Checkpoint::open(Arc::clone(&found)).unwrap();
                    let (payload, short) = long(4, 180);
                    assert_eq!(cp.write_long(&payload, &short, true).unwrap(), Written::All);
                    assert_eq!(reopen(&found), Some(payload), "{first}, {second}, {what}");
                    let slot = found
                        .snapshot()
                        .windows(3)
                        .position(|bytes| bytes == [4; 3]);
                    found.write_all_at(&[0], slot.unwrap() as u64).unwrap();
                    assert_eq!(reopen(&found), state, "{first}, {second}, {what}");
                }
            }
        }
    }

    /// A process that saves the position of a group again and again, with what the group has confirmed after it. It can be killed, and the
    /// power can fail, while the disk has written only some of the blocks. A sync can fail. Whatever has been saved is there then, all of
    /// it, or something later.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn what_is_saved_stays() {
        let mut seen = BTreeMap::new();
        for seed in seeds(0..400) {
            let mut random = SplitMix64::new(seed);
            let mut below = |end: usize| usize::try_from(random.next_u64() % end as u64).unwrap();
            let disk = InMemoryFs::new();
            disk.create_new("a").unwrap();
            disk.sync_dir().unwrap();
            let (mut position, mut saved) = (0, 0);
            let mut all_saved = Vec::new();
            for _ in 0..8 {
                let (fs, control) = FaultFs::new(disk.clone());
                let (_, found) = Checkpoint::open_in(&fs, "a").unwrap();
                assert!(!found.is_damaged(), "{seed}");
                let payload = found.into_option().unwrap_or_default();
                let found = AckCursor::from_checkpoint(&payload);
                let found = found.map_or(0, |cursor| cursor.committed().get());
                let is_right = (saved..=position).contains(&found);
                assert!(is_right, "{seed}: {found}, {saved}..={position}");
                assert!(found > saved || payload == all_saved, "{seed}: {found}");
                let what = match found {
                    found if found == saved => "the last save",
                    _ => "an interrupted one",
                };
                *seen.entry(what).or_insert(0) += 1;
                // That one may not be on the disk yet.
                position = position.max(found);
                if below(2) == 0 {
                    control.stop_after(below(20) as u64);
                }
                let mut known = None;
                for _ in 0..below(8) {
                    if below(6) == 0 {
                        control.fail_sync_on(1);
                    }
                    position += 1;
                    let ahead =
                        (1..=below(8) as u64).map(|at| (position + 2 * at, position + 2 * at + 1));
                    let cursor =
                        AckCursor::resume_with_ahead(Offset::new(position), ahead.collect());
                    let (mut all, mut short) = (Vec::new(), Vec::new());
                    let cursor = cursor.unwrap();
                    cursor.encode_snapshot(&mut all);
                    cursor.encode_short_snapshot(2, &mut short);
                    let file = fs.open("a").unwrap();
                    let mut checkpoint = Checkpoint::open_again(file, known).unwrap();
                    let written = checkpoint.write_long(&all, &short, below(2) == 0);
                    known = Some(checkpoint.known());
                    match written {
                        Ok(Written::All) => (saved, all_saved) = (position, all),
                        Ok(Written::Short) => (saved, all_saved) = (position, short),
                        Ok(Written::Nothing) => *seen.entry("nothing new").or_insert(0) += 1,
                        Err(_) => {}
                    }
                }
                if below(2) == 0 {
                    disk.simulate_power_loss_with(below(usize::MAX) as u64);
                }
            }
        }
        println!("{seen:?}");
    }

    /// Then the one before counts, like for a damaged slot, and files that must be whole are refused. But a new payload may take the place of
    /// the one before the last, so if that is not there, it can be because of an interrupted save.
    #[test]
    fn a_damaged_long_payload_does_not_count() {
        const WHERE: std::ops::Range<usize> = SLOT_LEN - CRC_LEN - TAIL_LEN..SLOT_LEN - CRC_LEN;
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
        let saved = [long(1, 100), long(2, 120), long(3, 110)];
        for (payload, short) in &saved {
            assert_eq!(cp.write_long(payload, short, true).unwrap(), Written::All);
        }
        let file = fs.inner().open("a").unwrap();
        let intact = file.snapshot();
        let place = |payload: &[u8]| {
            let mut places = intact.windows(payload.len());
            let start = places.position(|bytes| bytes == payload).unwrap();
            start..start + payload.len()
        };
        let last = place(&saved[2].0);
        for at in 0..intact.len() {
            for wrong in [intact[at] ^ 1, intact[at] ^ 0x80, !intact[at]] {
                file.write_all_at(&[wrong], at as u64).unwrap();
                control.set_must_be_whole(true);
                let is_refused = Checkpoint::open_in(&fs, "a").is_err();
                control.set_must_be_whole(false);
                let (_, state) = Checkpoint::open_in(&fs, "a").unwrap();
                let payload = state.into_option().unwrap();
                let is_last = !is_refused && payload == saved[2].0;
                let is_before = is_refused && payload == saved[1].0;
                let is_right = match at / SLOT_LEN {
                    // The slot of the one before the last. What it speaks of need not be there any more.
                    0 => payload == saved[2].0 && (is_refused || WHERE.contains(&at)),
                    1 => is_before,
                    _ if last.contains(&at) => is_before,
                    _ => is_last,
                };
                assert!(is_right, "{at}: {is_refused}, {payload:?}");
            }
            file.write_all_at(&intact[at..=at], at as u64).unwrap();
        }
        // If the disk cannot read it any more, that is no different. Only Unix has a number for this error.
        if !cfg!(unix) {
            return;
        }
        for (damaged, found) in [(1, 2), (2, 1)] {
            let place = place(&saved[damaged].0);
            control.set_unreadable_bytes("a", place.start as u64..place.end as u64);
            let (_, state) = Checkpoint::open_in(&fs, "a").unwrap();
            assert_eq!(state.into_option().as_ref(), Some(&saved[found].0));
            control.set_must_be_whole(true);
            assert_eq!(Checkpoint::open_in(&fs, "a").is_err(), damaged == 2);
            control.set_must_be_whole(false);
        }
    }

    /// The short form has its space, like every payload in a slot. The next one can be whole again.
    #[test]
    fn a_full_disk_leaves_the_short_form() {
        let (fs, disk) = LimitedFs::new(InMemoryFs::new(), CHECKPOINT_LEN + 99);
        let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
        let reopen = || {
            Checkpoint::open(fs.open("a").unwrap())
                .unwrap()
                .1
                .into_option()
        };
        for number in 1..4 {
            let (payload, short) = long(number, 100);
            // The first time, there is nothing else.
            let written = cp.write_long(&payload, &short, number > 1);
            assert_eq!(written.unwrap(), Written::Short);
            assert_eq!(reopen(), Some(short));
        }
        disk.set_free(1);
        let (payload, short) = long(4, 100);
        assert_eq!(cp.write_long(&payload, &short, true).unwrap(), Written::All);
        assert_eq!(reopen(), Some(payload));
        // The next one must not go over this one, so it needs new space. The one after that can take the place of this one.
        for (number, expected) in [(5, Written::Short), (6, Written::All), (7, Written::Short)] {
            let (payload, short) = long(number, 100);
            assert_eq!(cp.write_long(&payload, &short, true).unwrap(), expected);
            let found = if expected == Written::All {
                payload
            } else {
                short
            };
            assert_eq!(reopen(), Some(found));
        }
        // An empty one has nothing better, either.
        cp.clear().unwrap();
        disk.set_free(0);
        let (payload, short) = long(8, 100);
        let written = cp.write_long(&payload, &short, false);
        assert_eq!(written.unwrap(), Written::Short);
        assert_eq!(reopen(), Some(short));
    }

    /// Nothing takes the place of a payload that is better than the short form of the next one, whatever part of the save fails. If only
    /// the sync has failed, the next one can be there all the same.
    #[test]
    fn what_is_better_than_the_short_form_stays() {
        for change in 1..=3 {
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
            fs.sync_dir().unwrap();
            let reopen = || {
                let (_, found) = Checkpoint::open_in(&disk, "a").unwrap();
                found.into_option()
            };
            let (first, short) = long(1, 100);
            assert_eq!(cp.write_long(&first, &short, true).unwrap(), Written::All);

            let (next, short) = long(2, 200);
            for _ in 0..3 {
                control.fail_change_on(change);
                let written = cp.write_long(&next, &short, false);
                assert_eq!(written.unwrap(), Written::Nothing, "{change}");
                assert!(!control.is_failure_pending());
                let found = if change == 3 { &next } else { &first };
                assert_eq!(reopen().as_ref(), Some(found), "{change}");
            }
            disk.simulate_power_loss();
            assert_eq!(reopen(), Some(first), "{change}");
            assert_eq!(cp.write_long(&next, &short, false).unwrap(), Written::All);
            assert_eq!(reopen(), Some(next), "{change}");
        }
    }

    /// Writing the tail can fail, or writing the slot, or the sync of both. The slot has its space already, so it gets another try.
    #[test]
    fn if_a_save_fails_the_short_form_still_gets_its_chance() {
        for change in 1..=3 {
            let (fs, control) = FaultFs::new(InMemoryFs::new());
            let (mut cp, _) = Checkpoint::open(fs.create_new("a").unwrap()).unwrap();
            let reopen = || {
                let file = fs.inner().open("a").unwrap();
                Checkpoint::open(file).unwrap().1.into_option()
            };
            let (first, short) = long(1, 100);
            assert_eq!(cp.write_long(&first, &short, true).unwrap(), Written::All);

            control.fail_change_on(change);
            let (payload, short) = long(2, 200);
            let written = cp.write_long(&payload, &short, true);
            assert_eq!(written.unwrap(), Written::Short, "{change}");
            assert!(!control.is_failure_pending());
            assert_eq!(reopen(), Some(short), "{change}");

            let (last, short) = long(3, 150);
            assert_eq!(cp.write_long(&last, &short, true).unwrap(), Written::All);
            assert_eq!(reopen(), Some(last), "{change}");
            control.set_fail_sync(true);
            assert!(cp.write_long(&payload, &short, true).is_err());
        }
    }

    #[test]
    fn the_latest_of_several_writes_wins() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        for v in [&b"one"[..], b"two", b"three", b"four"] {
            cp.write(v).unwrap();
        }
        assert_eq!(reopen(&file), Some(b"four".to_vec()));
    }

    #[test]
    fn an_empty_payload_round_trips() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"").unwrap();
        assert_eq!(reopen(&file), Some(Vec::new()));
    }

    #[test]
    fn a_payload_over_the_cap_is_rejected() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        let big = vec![0u8; MAX_PAYLOAD + 1];
        assert!(matches!(
            cp.write(&big),
            Err(StorageError::Segment(SegmentError::Truncated))
        ));
    }

    #[test]
    fn a_torn_newest_slot_falls_back_to_the_previous_value() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"first").unwrap(); // seq 1 -> slot 1
        cp.write(b"second").unwrap(); // seq 2 -> slot 0
                                      // Corrupt slot 0 (the newest, seq 2): flip a payload byte.
        let mut bytes = file.snapshot();
        bytes[SEQ_LEN + LEN_LEN] ^= 0xff;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        // Recovery regresses to the previous durable value, never a torn one.
        assert_eq!(reopen(&file), Some(b"first".to_vec()));
    }

    #[test]
    fn both_slots_corrupt_is_detected_as_external_damage() {
        // Both slots carry a nonzero sequence (seq 1 and seq 2) yet both fail CRC. A crash tears at
        // most one slot, so this is IMPOSSIBLE from any crash — it is provable external damage (#1142).
        // It is DETECTED as `Damaged` (distinct from a fresh file's `Empty`) yet still recovers as
        // empty via `into_option`, preserving the pre-#1142 control flow.
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"a").unwrap(); // seq 1 -> slot 1
        cp.write(b"b").unwrap(); // seq 2 -> slot 0
        let mut bytes = file.snapshot();
        // Corrupt a CRC-covered payload byte in BOTH slots.
        bytes[SEQ_LEN + LEN_LEN] ^= 0xff;
        bytes[SLOT_LEN + SEQ_LEN + LEN_LEN] ^= 0xff;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(reopen_state(&file), RecoveredCheckpoint::Damaged);
        assert_eq!(reopen(&file), None, "damage still recovers as empty");
    }

    #[test]
    fn a_torn_first_write_is_empty_not_damaged() {
        // The crash-model corner the loose "any corrupt slot" rule would false-alarm on: the FIRST
        // write (seq 1 -> slot 1) is torn by a crash, leaving slot 1 corrupt and slot 0 still
        // zero-sequence (never written). This is a LEGITIMATE crash outcome, so it MUST classify as
        // `Empty`, NOT `Damaged` — else a real power loss during the first checkpoint would raise a
        // false external-damage alarm (#1142).
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"only").unwrap(); // seq 1 -> slot 1; slot 0 stays all-zero
        let mut bytes = file.snapshot();
        // Corrupt slot 1 (the only written slot); slot 0 remains zero-sequence.
        bytes[SLOT_LEN + SEQ_LEN + LEN_LEN] ^= 0xff;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(
            reopen_state(&file),
            RecoveredCheckpoint::Empty,
            "a torn first write with a zero-seq sibling is Empty, never Damaged"
        );
    }

    #[test]
    fn a_torn_single_slot_with_a_valid_sibling_is_valid_not_damaged() {
        // Two durable writes, then ONE slot torn (the crash model's at-most-one-torn invariant). The
        // valid sibling must recover as `Valid` — never `Damaged` — so a real crash never trips the
        // external-damage signal.
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"first").unwrap(); // seq 1 -> slot 1
        cp.write(b"second").unwrap(); // seq 2 -> slot 0
        let mut bytes = file.snapshot();
        bytes[SEQ_LEN + LEN_LEN] ^= 0xff; // corrupt only slot 0 (the newest)
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(
            reopen_state(&file),
            RecoveredCheckpoint::Valid(b"first".to_vec()),
            "a torn single slot recovers its valid sibling, never Damaged"
        );
    }

    #[test]
    fn an_absent_or_fresh_file_is_empty_not_damaged() {
        // A brand-new (absent/zero-length) file, and a freshly-created zero-seq file, both classify
        // as `Empty` with no warning — the never-false-alarm floor.
        assert_eq!(reopen_state(&fresh()), RecoveredCheckpoint::Empty);
        let file = fresh();
        // Materialize a full-size all-zero file (both slots zero-sequence), as create+truncate would.
        file.write_all_at(&[0u8; SLOT_LEN * 2], 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(reopen_state(&file), RecoveredCheckpoint::Empty);
    }

    #[test]
    fn the_damage_counter_is_bumped_per_artifact() {
        // The `ironbus_checkpoint_damaged_total{artifact}` counter increments once per recorded
        // damage, per artifact. A read-delta assertion, robust against the process-global being
        // touched by other tests running in parallel.
        let before = checkpoint_damaged_total(CheckpointArtifact::Bindings);
        record_checkpoint_damage(CheckpointArtifact::Bindings);
        record_checkpoint_damage(CheckpointArtifact::Bindings);
        assert_eq!(
            checkpoint_damaged_total(CheckpointArtifact::Bindings),
            before + 2
        );
        // Distinct artifacts count independently.
        let cursor_before = checkpoint_damaged_total(CheckpointArtifact::Cursor);
        record_checkpoint_damage(CheckpointArtifact::Cursor);
        assert_eq!(
            checkpoint_damaged_total(CheckpointArtifact::Cursor),
            cursor_before + 1
        );
    }

    #[test]
    fn every_artifact_label_is_distinct_and_indexed() {
        // The frozen taxonomy invariant: `ALL` order matches `index()`, and every label is unique.
        for (i, artifact) in CheckpointArtifact::ALL.iter().enumerate() {
            assert_eq!(artifact.index(), i);
        }
        let mut labels: Vec<&str> = CheckpointArtifact::ALL
            .iter()
            .map(|a| a.metric_label())
            .collect();
        labels.sort_unstable();
        labels.dedup();
        assert_eq!(labels.len(), CheckpointArtifact::ALL.len());
    }

    #[test]
    fn power_loss_on_an_unsynced_write_falls_back_to_the_prior_durable_slot() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"v1").unwrap(); // seq 1 -> slot 1, synced
        cp.write(b"v2").unwrap(); // seq 2 -> slot 0, synced
                                  // An in-flight seq-3 write to its alternating slot (slot 1), NOT synced.
        let in_flight = encode_slot(3, b"v3-lost");
        file.write_all_at(&in_flight, SLOT_LEN as u64).unwrap(); // seq 3 -> slot 1
        file.simulate_power_loss();
        // The lost write reverts slot 1 to its durable seq-1 value; recovery picks the
        // higher durable sequence (slot 0, seq 2), exercising the real fallback.
        assert_eq!(reopen(&file), Some(b"v2".to_vec()));
    }

    #[test]
    fn consecutive_writes_alternate_slots() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"s1").unwrap(); // seq 1 -> slot 1
        cp.write(b"s2").unwrap(); // seq 2 -> slot 0
        let bytes = file.snapshot();
        // The two writes landed in DIFFERENT slots (so one torn write never destroys both).
        assert_eq!(decode_slot(&bytes[0..SLOT_LEN]), Some((2, b"s2".to_vec())));
        assert_eq!(
            decode_slot(&bytes[SLOT_LEN..SLOT_LEN * 2]),
            Some((1, b"s1".to_vec()))
        );
    }

    #[test]
    fn a_max_size_payload_round_trips() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        let payload = vec![0x5a; MAX_PAYLOAD];
        cp.write(&payload).unwrap();
        assert_eq!(reopen(&file), Some(payload));
    }

    #[test]
    fn a_corrupted_length_field_is_rejected() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"value").unwrap(); // seq 1 -> slot 1
        let mut bytes = file.snapshot();
        bytes[SLOT_LEN + SEQ_LEN] ^= 0xff; // flip the length field in slot 1
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(
            reopen(&file),
            None,
            "a tampered length fails the CRC or the bound"
        );
    }

    #[test]
    fn a_corrupted_sequence_is_rejected() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"value").unwrap(); // seq 1 -> slot 1
        let mut bytes = file.snapshot();
        bytes[SLOT_LEN + 1] ^= 0xff; // flip a high sequence byte in slot 1 (CRC covers seq)
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(reopen(&file), None);
    }

    proptest! {
        /// Arbitrary single-byte corruption anywhere in the checkpoint file can only LOSE
        /// the cursor or return a genuinely-written value, never fabricate one. For any short
        /// run of writes followed by one flipped byte at an arbitrary offset (which lands in
        /// the payload region for some inputs and the seq/len/crc region for others, so the
        /// corruption-tolerance logic is reached across the input space), `Checkpoint::open`
        /// must not panic and must return either `None` or a payload byte-equal to one that
        /// was actually written. A torn, partial, or invented payload is a failure.
        #[test]
        fn single_byte_corruption_never_fabricates_a_payload(
            payloads in prop::collection::vec(
                prop::collection::vec(any::<u8>(), 0..=MAX_PAYLOAD),
                1..6,
            ),
            idx in any::<prop::sample::Index>(),
            xor in 1u8..=255,
        ) {
            let file = fresh();
            let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
            for p in &payloads {
                cp.write(p).unwrap();
            }

            // Flip one byte at an arbitrary offset anywhere in the fixed-size file.
            let mut bytes = file.snapshot();
            prop_assert_eq!(bytes.len() as u64, CHECKPOINT_LEN);
            let pos = idx.index(bytes.len());
            bytes[pos] ^= xor;
            file.set_len(0).unwrap();
            file.write_all_at(&bytes, 0).unwrap();
            file.sync_data().unwrap();

            // open must not panic; whatever it returns must be a value we actually wrote, and a
            // SINGLE-byte flip must NEVER classify as external Damage — a lone flip corrupts at most
            // one slot, so the crash-model invariant (both-slots-corrupt is impossible from a crash)
            // holds and no false damage alarm can fire (#1142).
            let recovered = Checkpoint::open(Arc::clone(&file)).unwrap().1;
            prop_assert!(
                !recovered.is_damaged(),
                "a single-byte flip must not be classified as external damage",
            );
            if let Some(payload) = recovered.into_option() {
                prop_assert!(
                    payloads.iter().any(|p| p == &payload),
                    "fabricated a payload never written: {payload:?}",
                );
            }
        }
    }

    // The larger-cap counters checkpoint (#98) reuses the identical dual-slot crash-safe
    // machinery, so a handful of tests confirm the bigger slot round-trips and stays torn-safe.

    #[test]
    fn a_counters_checkpoint_round_trips_a_full_size_payload() {
        let file = fresh();
        let (mut cp, recovered) = CountersCheckpoint::open(Arc::clone(&file)).unwrap();
        assert_eq!(recovered, RecoveredCheckpoint::Empty);
        let payload = vec![0x42; COUNTERS_PAYLOAD];
        cp.write(&payload).unwrap();
        let reopened = CountersCheckpoint::open(Arc::clone(&file)).unwrap().1;
        assert_eq!(reopened.into_option(), Some(payload));
    }

    #[test]
    fn a_counters_checkpoint_over_its_cap_is_rejected() {
        let file = fresh();
        let (mut cp, _) = CountersCheckpoint::open(Arc::clone(&file)).unwrap();
        let big = vec![0u8; COUNTERS_PAYLOAD + 1];
        assert!(matches!(
            cp.write(&big),
            Err(StorageError::Segment(SegmentError::Truncated))
        ));
    }

    #[test]
    fn a_torn_counters_slot_falls_back_to_the_previous_value() {
        let file = fresh();
        let (mut cp, _) = CountersCheckpoint::open(Arc::clone(&file)).unwrap();
        cp.write(&[1u8; COUNTERS_PAYLOAD]).unwrap(); // seq 1 -> slot 1
        cp.write(&[2u8; COUNTERS_PAYLOAD]).unwrap(); // seq 2 -> slot 0
        let counters_slot_len = SLOT_OVERHEAD + COUNTERS_PAYLOAD;
        // Corrupt slot 0 (the newest, seq 2): flip a CRC-covered payload byte.
        let mut bytes = file.snapshot();
        bytes[SEQ_LEN + LEN_LEN] ^= 0xff;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(bytes.len(), counters_slot_len * 2);
        // Recovery regresses to the previous durable value, never a torn one.
        assert_eq!(
            CountersCheckpoint::open(Arc::clone(&file))
                .unwrap()
                .1
                .into_option(),
            Some(vec![1u8; COUNTERS_PAYLOAD])
        );
    }

    /// So the unused bytes in the slots of others mean nothing, whatever they are.
    #[test]
    fn only_a_cursor_can_be_longer_than_its_slot() {
        let file = fresh();
        let (mut cp, _) = CountersCheckpoint::open(Arc::clone(&file)).unwrap();
        cp.write(b"one").unwrap();
        cp.write(b"two").unwrap();
        let end = SLOT_OVERHEAD + COUNTERS_PAYLOAD - CRC_LEN;
        let at = u32::try_from(2 * (SLOT_OVERHEAD + COUNTERS_PAYLOAD)).unwrap();
        file.write_all_at(b"one", u64::from(at)).unwrap();
        for (check, found) in [
            (check(2, b"two"), b"two"),
            // This is not the one of the payload in the slot, so the slot does not count.
            (check(2, b"one"), b"one"),
        ] {
            let tail = Tail { at, len: 3, check }.encode();
            file.write_all_at(&tail, (end - TAIL_LEN) as u64).unwrap();
            let (_, state) = CountersCheckpoint::open(Arc::clone(&file)).unwrap();
            assert_eq!(state.into_option(), Some(found.to_vec()));
        }
    }

    /// The payload of a group ends with a CRC-32C of its own. So the one of the slot says nothing about it, except that it is some payload of
    /// this length that is as it should be.
    #[test]
    fn a_slot_says_which_payload_it_belongs_to() {
        let payload = |position: u64, runs: u64| {
            let ahead = (0..runs).map(|run| (position + 2 * run + 1, position + 2 * run + 2));
            let cursor = AckCursor::resume_with_ahead(Offset::new(position), ahead.collect());
            let mut payload = Vec::new();
            cursor.unwrap().encode_snapshot(&mut payload);
            payload
        };
        let crc_at = SLOT_LEN - CRC_LEN;
        let place = SEQ_LEN + LEN_LEN..crc_at - TAIL_LEN;
        for runs in 0..=2 {
            let (old, new) = (payload(12, runs), payload(21, runs));
            let (before, after) = (encode_slot(3, &old), encode_slot(5, &new));
            assert_eq!(decode_slot(&before), Some((3, old.clone())));
            assert_eq!(decode_slot(&after), Some((5, new.clone())));
            assert_eq!(after[crc_at..], encode_slot(5, &old)[crc_at..]);
            // Only the payload of the last save has not got to the disk.
            let mut mixed = after.clone();
            mixed[place.clone()].copy_from_slice(&before[place.clone()]);
            assert_eq!(decode_slot(&mixed), None);
            // The same with the check of the one before.
            mixed[crc_at - CRC_LEN..crc_at].copy_from_slice(&before[crc_at - CRC_LEN..crc_at]);
            assert_eq!(decode_slot(&mixed), None);
            // Older versions have written nothing there.
            let mut older = after.clone();
            older[crc_at - TAIL_LEN..crc_at].fill(0);
            assert_eq!(decode_slot(&older), Some((5, new)));
        }
        // It does not fit next to a longer one.
        let long = payload(21, 3);
        assert!(long.len() > MAX_SHORT_FORM);
        assert_eq!(decode_slot(&encode_slot(5, &long)), Some((5, long)));
    }

    /// The same for a payload that is not in its slot, and which part of the file it is in.
    #[test]
    fn a_tail_says_which_slot_it_belongs_to() {
        let payload = |position: u64| {
            let ahead = (0..10).map(|run| (position + 2 * run + 1, position + 2 * run + 2));
            let cursor = AckCursor::resume_with_ahead(Offset::new(position), ahead.collect());
            let (mut all, mut short) = (Vec::new(), Vec::new());
            let cursor = cursor.unwrap();
            cursor.encode_snapshot(&mut all);
            cursor.encode_short_snapshot(2, &mut short);
            (all, short)
        };
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        let mut before = Vec::new();
        for position in 1..=6 {
            let (all, short) = payload(position);
            assert_eq!(cp.write_long(&all, &short, true).unwrap(), Written::All);
            let after = file.snapshot();
            if position > 2 {
                // The slot has got to the disk, and its tail has not: the one from two saves ago is still there.
                file.write_all_at(&before[SLOT_LEN * 2..], CHECKPOINT_LEN)
                    .unwrap();
                assert_eq!(reopen(&file), Some(payload(position - 1).0), "{position}");
            }
            file.write_all_at(&after, 0).unwrap();
            assert_eq!(reopen(&file), Some(all));
            before = after;
        }
    }

    /// The first version that had tails wrote their plain CRC-32C.
    #[test]
    fn older_tails_can_be_read() {
        let file = fresh();
        let (mut cp, _) = Checkpoint::open(Arc::clone(&file)).unwrap();
        let (payload, short) = long(1, 100);
        assert_eq!(cp.write_long(&payload, &short, true).unwrap(), Written::All);
        let check = crc32c::crc32c(&payload).to_le_bytes();
        let at = SLOT_LEN * 2 - CRC_LEN - CRC_LEN;
        file.write_all_at(&check, at as u64).unwrap();
        assert_eq!(reopen(&file), Some(payload));
    }

    #[test]
    fn a_fresh_counters_checkpoint_recovers_nothing() {
        let file = fresh();
        assert_eq!(
            CountersCheckpoint::open(Arc::clone(&file))
                .unwrap()
                .1
                .into_option(),
            None
        );
    }

    // The attempt-count checkpoint (#358) reuses the identical dual-slot crash-safe machinery with
    // a still-larger slot, so a handful of tests confirm the big slot round-trips and stays
    // torn-safe, exactly as the counters checkpoint above.

    #[test]
    fn an_attempts_checkpoint_round_trips_a_full_size_payload() {
        let file = fresh();
        let (mut cp, recovered) = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap();
        assert_eq!(recovered, RecoveredCheckpoint::Empty);
        let payload = vec![0x42; ATTEMPTS_PAYLOAD];
        cp.write(&payload).unwrap();
        let reopened = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap().1;
        assert_eq!(reopened.into_option(), Some(payload));
    }

    /// What is between the payload and the end of its slot does not count. So it is only written the first time, when it takes its space,
    /// and can be anything later.
    #[test]
    fn only_the_ends_of_a_large_slot_are_written_again() {
        const SLOT: usize = SLOT_OVERHEAD + ATTEMPTS_PAYLOAD;
        let file = fresh();
        let (mut cp, _) = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap();
        let lens = [9, 100, 5_000, 9, 30_000, 20_000, 28_663, 28_664, 9, 9, 0];
        for (len, number) in lens.into_iter().zip(1_u8..) {
            let mut before = file.snapshot();
            cp.write(&vec![number; len]).unwrap();
            let (_, found) = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap();
            assert_eq!(found.into_option(), Some(vec![number; len]));
            let slot = usize::from(number % 2) * SLOT;
            let unused = slot + SEQ_LEN + LEN_LEN + len..slot + SLOT - TAIL_LEN - CRC_LEN;
            let after = file.snapshot();
            before.resize(after.len(), 0);
            let is_left = before[unused.clone()] == after[unused.clone()];
            // It is not worth two writes if it is less than a block.
            assert_eq!(is_left, number <= 2 || unused.len() >= 4096, "{number}");
            let garbage = vec![0xee; unused.len()];
            file.write_all_at(&garbage, unused.start as u64).unwrap();
            file.sync_data().unwrap();
            // A process that has just started does the same.
            if number % 3 == 0 {
                cp = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap().0;
            }
        }
    }

    /// If the file system cannot reserve space, the first write to a slot takes all of it, so that there is always room for a longer payload.
    /// A process that has just started does not know whether a slot that was never written has its space.
    #[test]
    fn the_first_write_takes_the_space_of_a_large_slot() {
        for reservation in [Reservation::Kept, Reservation::Unsure, Reservation::Nothing] {
            for is_opened_again in [false, true] {
                let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1 << 20);
                disk.set_reservation(reservation);
                let (mut cp, _) = AttemptsCheckpoint::open(fs.create_new("a").unwrap()).unwrap();
                for round in 0..2 {
                    let mut whole = Vec::new();
                    for number in 1..=6 {
                        let before = fs.bytes_written();
                        cp.write(&[number; 9]).unwrap();
                        if (fs.bytes_written() - before) / BLOCK_BYTES > 4 {
                            whole.push(number);
                        }
                        if is_opened_again {
                            cp = AttemptsCheckpoint::open(fs.open("a").unwrap()).unwrap().0;
                        }
                    }
                    let expected: &[u8] = match (reservation, is_opened_again) {
                        (Reservation::Nothing, _) => &[1, 2],
                        (_, true) => &[2],
                        (_, false) => &[],
                    };
                    let context = format!("{reservation:?}, {is_opened_again}, {round}");
                    assert_eq!(whole, expected, "{context}");
                    // This gives the space back.
                    cp.clear().unwrap();
                }
            }
        }
    }

    /// As [`what_is_saved_stays`], for slots that are not written as a whole. Like the delivery counts, each payload ends with its own
    /// checksum.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn what_is_saved_in_large_slots_stays() {
        let payload = |number: u32, len: usize| {
            let mut payload = number.to_le_bytes().repeat(len);
            payload.extend(crc32c::crc32c(&payload).to_le_bytes());
            payload
        };
        let (mut found_last, mut found_later) = (0, 0);
        for seed in seeds(0..100) {
            let mut random = SplitMix64::new(seed);
            let mut below = |end: usize| usize::try_from(random.next_u64() % end as u64).unwrap();
            let disk = InMemoryFs::new();
            disk.create_new("a").unwrap();
            disk.sync_dir().unwrap();
            // All payloads from the last save on.
            let mut can_be = vec![Vec::new()];
            let mut number = 0;
            for _ in 0..8 {
                let (fs, control) = FaultFs::new(disk.clone());
                let (mut cp, found) = AttemptsCheckpoint::open_in(&fs, "a").unwrap();
                let found = found.into_option().unwrap_or_default();
                assert!(can_be.contains(&found), "{seed}");
                let is_last = found == can_be[0];
                *(if is_last {
                    &mut found_last
                } else {
                    &mut found_later
                }) += 1;
                if below(2) == 0 {
                    control.stop_after(below(20) as u64);
                }
                for _ in 0..below(8) {
                    if below(6) == 0 {
                        control.fail_sync_on(1);
                    }
                    number += 1;
                    let next = payload(number, [1, 1, 30, 2_000, 6_000, 8_190][below(6)]);
                    if cp.write(&next).is_ok() {
                        can_be.clear();
                    }
                    can_be.push(next);
                }
                if below(2) == 0 {
                    disk.simulate_power_loss_with(below(usize::MAX) as u64);
                }
            }
        }
        assert!(
            found_last > 100 && found_later > 20,
            "{found_last}, {found_later}"
        );
    }

    #[test]
    fn an_attempts_checkpoint_over_its_cap_is_rejected() {
        let file = fresh();
        let (mut cp, _) = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap();
        let big = vec![0u8; ATTEMPTS_PAYLOAD + 1];
        assert!(matches!(
            cp.write(&big),
            Err(StorageError::Segment(SegmentError::Truncated))
        ));
    }

    #[test]
    fn a_torn_attempts_slot_falls_back_to_the_previous_value() {
        let file = fresh();
        let (mut cp, _) = AttemptsCheckpoint::open(Arc::clone(&file)).unwrap();
        cp.write(&[1u8; 64]).unwrap(); // seq 1 -> slot 1
        cp.write(&[2u8; 64]).unwrap(); // seq 2 -> slot 0
                                       // Corrupt slot 0 (the newest, seq 2): flip a CRC-covered payload byte.
        let mut bytes = file.snapshot();
        bytes[SEQ_LEN + LEN_LEN] ^= 0xff;
        file.set_len(0).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
        file.sync_data().unwrap();
        // Recovery regresses to the previous durable value, never a torn one.
        assert_eq!(
            AttemptsCheckpoint::open(Arc::clone(&file))
                .unwrap()
                .1
                .into_option(),
            Some(vec![1u8; 64])
        );
    }

    // The C1 offset-commit path over the direct-write backend: the checkpoint's per-write
    // `write_all_at` + `sync_all` land on a `DirectFile` in direct mode. The dual-slot design is a
    // BACK-PATCH pattern (alternating slot writes RMW a shared block), the exact O_DIRECT read-
    // modify-write hazard — so this runs the checkpoint end to end on a real `DirectFile` (unix, so
    // macOS CI too) and asserts the dual-slot crash-safety still recovers the latest durable value.
    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn checkpoint_over_directfile_round_trips_and_stays_torn_safe() {
        use crate::io::DirectFile;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cursor.ckpt");
        {
            let f = DirectFile::create_new(&path).unwrap();
            let (mut cp, recovered) = Checkpoint::open(f).unwrap();
            assert_eq!(
                recovered,
                RecoveredCheckpoint::Empty,
                "a fresh direct-mode checkpoint recovers nothing"
            );
            // Several alternating-slot writes: each slot write RMWs the shared boundary block.
            for v in [&b"one"[..], b"two", b"three", b"four", b"five"] {
                cp.write(v).unwrap();
            }
        }
        // Reopen (a real fd close + reopen): the LATEST durable value survives, both slots intact.
        let g = DirectFile::open(&path).unwrap();
        let (_cp, recovered) = Checkpoint::open(g).unwrap();
        assert_eq!(
            recovered,
            RecoveredCheckpoint::Valid(b"five".to_vec()),
            "direct-mode checkpoint recovers the latest value"
        );
    }
}
