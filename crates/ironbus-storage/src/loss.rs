// SPDX-License-Identifier: MIT OR Apache-2.0
//! The versioned, structured loss report: the single source of truth for what recovery
//! dropped.
//!
//! When recovery truncates a torn tail or stops at a corrupt frame, the bytes past the last
//! intact record are lost. A [`LossReport`] records that loss as a stable, versioned artifact
//! rather than an ad-hoc log line, so the metrics endpoint and the offline inspector can read
//! the SAME shape and corpus fixtures can assert exact values (#120). This module defines the
//! schema and its invariants; recovery emitting it, the I1 to I4 invariant checkers, and the
//! bounded-loss cap enforcement are layered on top in follow-ups.
//!
//! The report derives `serde::{Serialize, Deserialize}` so a consumer can render it to any
//! format. The crate keeps only the `serde` derive in its build: the concrete JSON format
//! (`serde_json`) is a test dependency, so the static edge binary does not pay for it until an
//! emitter that needs a wire format is added.

use serde::{Deserialize, Serialize};

/// Why recovery dropped a contiguous span of bytes. Each variant has a stable numeric
/// [`code`](ReasonCode::code) for the metrics endpoint; `serde` serializes the variant name
/// for a human-readable report. New variants are appended (never reordered or renumbered) so
/// the codes stay frozen across versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReasonCode {
    /// A torn or unsynced active-segment tail: the bytes after the last durable record were
    /// truncated to reach a consistent prefix (the common, expected power-loss case).
    TornTail,
    /// A record header failed its checksum (or magic/version), so the frame and everything
    /// after it in the segment was abandoned.
    CorruptRecordHeader,
    /// A record header was intact but its body failed its checksum, so the frame and
    /// everything after it was abandoned.
    CorruptRecordBody,
    /// A segment header was unreadable, so the whole segment was abandoned.
    CorruptSegmentHeader,
    /// A checksum-valid record carried an out-of-order sequence (a recycled or mixed-up
    /// frame), so the segment was abandoned at that record.
    SequenceGap,
    /// The at-rest scrubber (#92) flagged a span as suspect during a background integrity pass
    /// (a checksum that no longer verifies on a previously-durable record, i.e. silent bit rot),
    /// distinct from the recovery-time reasons above. Reserved for the scrubber: recovery itself
    /// never emits it today, but it is appended here so the report vocabulary the scrubber will
    /// emit into is frozen up front. A new reason is append-only (a new number, name, and label)
    /// and does NOT bump `schema_version`.
    ScrubberSuspect,
    /// A checksum-VALID record referenced a compression `dict_id` the reader could resolve from
    /// neither the on-disk `dicts/` sidecar nor the embedded active set, so the record could not
    /// be decompressed and was skipped as bounded, reported loss (#357, #78,
    /// `docs/DICTIONARY_LIFECYCLE.md` §5). DISTINCT from a corrupt body (codes 2/3): the framing,
    /// the header CRC, the body CRC, and the xxh3 (if present) all PASS; the bytes are not
    /// corrupt, the dictionary is simply ABSENT. Reporting it as bit-rot would send an operator
    /// after the wrong root cause. It IS data loss. Appended per the append-only rule (a new
    /// number, name, and label); it does NOT bump `schema_version`, exactly as code 6 did.
    UnresolvedDictId,
    /// An at-rest-ENCRYPTED segment (#780) whose header `key_id` matches NO loaded key, so the
    /// broker cannot decrypt its records at all. DISTINCT from a corrupt body (code 3): the bytes are
    /// fine — the CRC over the ciphertext passes — the only problem is a MISSING key, so an operator
    /// reading the loss report sees an actionable key-management gap ("load key X for segment S"), not
    /// "your disk is corrupt". Routed through the #8 bounded-and-reported loss path (quarantined,
    /// capped), never a silent skip and never a crash. Appended per the append-only rule (a new
    /// number, name, and label); it does NOT bump `schema_version`.
    UnknownKeyId,
    /// An at-rest-ENCRYPTED record (#780) whose `key_id` matched a loaded key and whose CRC over the
    /// ciphertext PASSED, but whose AEAD authentication tag FAILED to verify under that key. The bytes
    /// are intact (the CRC vouched for them) yet do not authenticate: a wrong/rotated key bound to
    /// that id, a key/id mismatch, or a forgery. DELIBERATELY DISTINCT from `CorruptRecordBody` (code
    /// 3, bit-rot) — a wrong or rotated key must NEVER masquerade as ordinary corruption. Because the
    /// CRC is verified BEFORE the AEAD, a tag failure here is genuine authenticity failure, not
    /// bit-rot. Routed through the #8 bounded-and-reported loss path (quarantined, capped), never a
    /// silent read of garbage plaintext and never a crash. Appended per the append-only rule; it does
    /// NOT bump `schema_version`.
    AeadTagMismatch,
}

impl ReasonCode {
    /// The stable numeric code for this reason, for the metrics endpoint (#16) and for
    /// fixtures that pin exact values. These numbers are part of the frozen schema: a new
    /// reason gets a new number, an existing one never changes.
    #[must_use]
    pub fn code(self) -> u16 {
        match self {
            ReasonCode::TornTail => 1,
            ReasonCode::CorruptRecordHeader => 2,
            ReasonCode::CorruptRecordBody => 3,
            ReasonCode::CorruptSegmentHeader => 4,
            ReasonCode::SequenceGap => 5,
            ReasonCode::ScrubberSuspect => 6,
            ReasonCode::UnresolvedDictId => 7,
            ReasonCode::UnknownKeyId => 8,
            ReasonCode::AeadTagMismatch => 9,
        }
    }

    /// Every reason, in code order, so a consumer can enumerate them (for example to emit a
    /// metric series per reason). Appended to, never reordered.
    pub const ALL: [ReasonCode; 9] = [
        ReasonCode::TornTail,
        ReasonCode::CorruptRecordHeader,
        ReasonCode::CorruptRecordBody,
        ReasonCode::CorruptSegmentHeader,
        ReasonCode::SequenceGap,
        ReasonCode::ScrubberSuspect,
        ReasonCode::UnresolvedDictId,
        ReasonCode::UnknownKeyId,
        ReasonCode::AeadTagMismatch,
    ];

    /// This reason's index into [`ReasonCode::ALL`] (and so into the per-reason arrays
    /// [`LossAggregate`] produces). It is `code() - 1` today, but deriving it from the position in
    /// `ALL` keeps the two in lockstep so a future reason that is appended (or, hypothetically,
    /// given a non-contiguous code) cannot silently desync the array index from the metric order.
    #[must_use]
    fn all_index(self) -> usize {
        // `ALL` is the frozen, append-only enumeration, so every variant is present exactly once.
        ReasonCode::ALL
            .iter()
            .position(|&rc| rc == self)
            .expect("every ReasonCode is in ReasonCode::ALL")
    }

    /// A stable, lower-snake-case label for this reason, for a metric series or a log field.
    /// Frozen alongside [`ReasonCode::code`].
    #[must_use]
    pub fn metric_label(self) -> &'static str {
        match self {
            ReasonCode::TornTail => "torn_tail",
            ReasonCode::CorruptRecordHeader => "corrupt_record_header",
            ReasonCode::CorruptRecordBody => "corrupt_record_body",
            ReasonCode::CorruptSegmentHeader => "corrupt_segment_header",
            ReasonCode::SequenceGap => "sequence_gap",
            ReasonCode::ScrubberSuspect => "scrubber_suspect",
            ReasonCode::UnresolvedDictId => "unresolved_dict_id",
            ReasonCode::UnknownKeyId => "unknown_key_id",
            ReasonCode::AeadTagMismatch => "aead_tag_mismatch",
        }
    }

    /// `true` if a span with this reason counts as real DATA loss for the loss-bytes total.
    ///
    /// A [`ReasonCode::TornTail`] is the expected power-loss / brownout case: the bytes after the
    /// last durable record were simply never fully written, so they were never acked data. Counting
    /// it as data loss would inflate fleet loss metrics on every clean restart, so it is EXCLUDED
    /// from the data-loss total (it is still a reported skip/truncation, just not lost data). Every
    /// other reason is a genuine corruption of previously-durable bytes and DOES count. This is the
    /// same boundary [`is_corruption_skip`](crate::quarantine::is_corruption_skip) uses to decide
    /// what is worth quarantining, kept in lockstep so the loss total and the forensic store agree
    /// on what "data loss" means.
    #[must_use]
    pub fn is_data_loss(self) -> bool {
        !matches!(self, ReasonCode::TornTail)
    }

    /// The [`ReasonCode`] a decompression failure on the read/recovery path maps to, the seam
    /// that routes the codec's typed decode errors (`ironbus_core::compress`) onto the frozen
    /// loss vocabulary (#357, #76, `docs/DICTIONARY_LIFECYCLE.md` §5, `docs/compat/versions.md`).
    ///
    /// The split mirrors the registry's POISON-vs-corruption boundary:
    ///
    /// - An UNRESOLVED `dict_id` (the frame is intact and its CRC passed, but the dictionary is
    ///   absent) is the distinct [`ReasonCode::UnresolvedDictId`]: NOT bit-rot, just an absent
    ///   decode input.
    /// - An UNKNOWN codec id, an over-cap decompression-bomb claim, a corrupt codec stream, or a
    ///   malformed descriptor all map to [`ReasonCode::CorruptRecordBody`]: the body did not yield
    ///   the data it framed, the same class as a body whose checksum could have failed.
    ///
    /// Either way the record is routed to the #8 quarantine as a bounded, reported loss and the
    /// reader advances; nothing here ever crashes the process.
    #[must_use]
    pub fn for_decompress_error(err: ironbus_core::compress::DecompressError) -> ReasonCode {
        use ironbus_core::compress::DecompressError;
        // ONLY an unresolved `dict_id` gets the distinct `UnresolvedDictId` reason (intact frame,
        // valid CRC, absent decode input). Every OTHER decode failure (an unknown codec id, an
        // over-cap decompression-bomb claim, a corrupt stream, a malformed descriptor, and any
        // future `#[non_exhaustive]` variant) maps to `CorruptRecordBody`: the framed body did not
        // yield the data it promised. The catch-all keeps a future variant conservatively safe.
        match err {
            DecompressError::PoisonUnresolvedDict(_) => ReasonCode::UnresolvedDictId,
            _ => ReasonCode::CorruptRecordBody,
        }
    }
}

/// One contiguous span of bytes that recovery dropped from one segment, with its cause and
/// an estimate of how many records it cost.
///
/// `bytes_skipped` is the length of the lost span; for a simple truncation it equals
/// `byte_offset_end - byte_offset_start`. `records_lost_estimate` is a best effort: a torn or
/// corrupt span is, by definition, not fully parseable, so the exact record count is unknown
/// and the estimate is a lower bound (for example `1` for a torn partial record).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LossEvent {
    /// The segment the loss occurred in.
    pub segment_id: u64,
    /// The byte offset (within the segment file) where the lost span begins.
    pub byte_offset_start: u64,
    /// The byte offset (within the segment file) where the lost span ends (exclusive).
    pub byte_offset_end: u64,
    /// The number of bytes lost (the span length).
    pub bytes_skipped: u64,
    /// A best-effort lower bound on how many records were lost in this span.
    pub records_lost_estimate: u64,
    /// Why the span was dropped.
    pub reason_code: ReasonCode,
}

impl LossEvent {
    /// Builds an event for the byte span `[start, end)` of `segment_id`, computing
    /// `bytes_skipped` from the span so it cannot disagree with the offsets. `start > end` is
    /// treated as an empty span (`bytes_skipped == 0`) via a saturating subtraction.
    #[must_use]
    pub fn span(
        segment_id: u64,
        byte_offset_start: u64,
        byte_offset_end: u64,
        records_lost_estimate: u64,
        reason_code: ReasonCode,
    ) -> LossEvent {
        LossEvent {
            segment_id,
            byte_offset_start,
            byte_offset_end,
            bytes_skipped: byte_offset_end.saturating_sub(byte_offset_start),
            records_lost_estimate,
            reason_code,
        }
    }

    /// Whether durable records are lost. A torn tail never was durable, and an event without bytes or records
    /// only says that something was put right. An event can have records but no bytes: those of a file that was
    /// cut off.
    #[must_use]
    pub fn is_data_loss(&self) -> bool {
        self.reason_code.is_data_loss()
            && (self.bytes_skipped > 0 || self.records_lost_estimate > 0)
    }
}

/// A versioned, structured report of everything recovery dropped: the single source of truth
/// for the per-step loss that the metrics endpoint and the offline inspector both read.
///
/// `schema_version` is stamped to [`LossReport::SCHEMA_VERSION`] by the constructors so a
/// reader can detect a format it does not understand. A report with no events is a clean
/// recovery (no loss).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LossReport {
    /// The schema version this report was written under.
    pub schema_version: u16,
    /// The loss spans, in the order recovery encountered them.
    pub events: Vec<LossEvent>,
}

/// Every per-reason and grand total a metrics scrape reads from a [`LossReport`], folded in a
/// SINGLE pass by [`LossReport::aggregate`] instead of one whole-event-list rescan per accessor
/// per reason (#504).
///
/// The per-reason arrays are indexed in [`ReasonCode::ALL`] order: `bytes_skipped[i]` and
/// `records_lost[i]` are the totals for `ReasonCode::ALL[i]`, matching the order the metrics
/// endpoint emits its series in. This is a derived, in-memory view of an existing report (not a
/// persisted schema), so it carries no `serde` derive and adding to it never touches the frozen
/// `ironbus.loss-report.v1` wire format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LossAggregate {
    /// Bytes dropped per reason, indexed in [`ReasonCode::ALL`] order. Equals
    /// [`LossReport::bytes_skipped_for`] for each reason.
    pub bytes_skipped: [u64; ReasonCode::ALL.len()],
    /// Estimated records dropped per reason, indexed in [`ReasonCode::ALL`] order. Equals
    /// [`LossReport::records_lost_for`] for each reason.
    pub records_lost: [u64; ReasonCode::ALL.len()],
    /// The grand total of dropped bytes across all reasons. Equals
    /// [`LossReport::total_bytes_skipped`].
    pub total_bytes_skipped: u64,
    /// The grand total of estimated records dropped across all reasons. Equals
    /// [`LossReport::total_records_lost_estimate`].
    pub total_records_lost_estimate: u64,
    /// The bytes of real DATA loss (with [`ReasonCode::TornTail`] excluded). Equals
    /// [`LossReport::data_loss_bytes`].
    pub data_loss_bytes: u64,
}

impl LossAggregate {
    /// Adds the totals of `report`, for the sum over several logs.
    pub fn add(&mut self, report: &LossReport) {
        for e in &report.events {
            let i = e.reason_code.all_index();
            self.bytes_skipped[i] = self.bytes_skipped[i].saturating_add(e.bytes_skipped);
            self.records_lost[i] = self.records_lost[i].saturating_add(e.records_lost_estimate);
            self.total_bytes_skipped = self.total_bytes_skipped.saturating_add(e.bytes_skipped);
            self.total_records_lost_estimate = self
                .total_records_lost_estimate
                .saturating_add(e.records_lost_estimate);
            if e.reason_code.is_data_loss() {
                self.data_loss_bytes = self.data_loss_bytes.saturating_add(e.bytes_skipped);
            }
        }
    }
}

impl LossReport {
    /// The current loss-report schema version. Bumped only on an incompatible change to the
    /// fields or their meaning; new [`ReasonCode`] variants do not bump it (readers ignore an
    /// unknown reason's meaning but still read the numeric span).
    pub const SCHEMA_VERSION: u16 = 1;

    /// The maximum bytes a SINGLE loss event may report before recovery must fail closed (#120, I3).
    ///
    /// This does not depend on the configured size of a segment. An event is never longer than its segment, but
    /// that can be longer than configured: because of one large message, or because the setting has changed.
    pub const PER_EVENT_BYTE_CAP: u64 = 64 * 1024 * 1024;

    /// The global loss cap as a fraction of durable bytes, expressed as a numerator over
    /// [`LossReport::GLOBAL_LOSS_CAP_DENOMINATOR`]: the default is 1% (`1 / 100`). Beyond this,
    /// bounded reported loss has become unbounded silent loss and recovery must fail closed.
    pub const GLOBAL_LOSS_CAP_NUMERATOR: u64 = 1;
    /// The denominator for [`LossReport::GLOBAL_LOSS_CAP_NUMERATOR`] (the default global cap is
    /// 1% = `1 / 100`).
    pub const GLOBAL_LOSS_CAP_DENOMINATOR: u64 = 100;

    /// Creates an empty report stamped with the current [`LossReport::SCHEMA_VERSION`].
    #[must_use]
    pub fn new() -> LossReport {
        LossReport {
            schema_version: LossReport::SCHEMA_VERSION,
            events: Vec::new(),
        }
    }

    /// Appends a loss event.
    pub fn push(&mut self, event: LossEvent) {
        self.events.push(event);
    }

    /// `true` if recovery dropped nothing (a clean recovery).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// The total bytes dropped across all events (saturating, so a crafted report can never
    /// overflow this sum). This is the full SKIP/TRUNCATION span: it INCLUDES torn tails, which
    /// are reported skips but not real data loss. For the data-loss-only total (the metric that
    /// must not inflate on a brownout), see [`LossReport::data_loss_bytes`].
    #[must_use]
    pub fn total_bytes_skipped(&self) -> u64 {
        self.events
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.bytes_skipped))
    }

    /// The total bytes of real DATA loss across all events (saturating): the same sum as
    /// [`LossReport::total_bytes_skipped`] but with [`ReasonCode::TornTail`] EXCLUDED, because a
    /// torn or unsynced tail is bytes that were never fully written, not previously-durable data
    /// that was lost (#59, criterion 2). Counting torn tails here would inflate fleet data-loss
    /// metrics on every clean power-loss restart. The exclusion follows
    /// [`ReasonCode::is_data_loss`], the same boundary the quarantine store uses, so the data-loss
    /// total and the forensic store agree on what counts.
    #[must_use]
    pub fn data_loss_bytes(&self) -> u64 {
        self.events
            .iter()
            .filter(|e| e.reason_code.is_data_loss())
            .fold(0u64, |acc, e| acc.saturating_add(e.bytes_skipped))
    }

    /// The total estimated records lost across all events (saturating).
    #[must_use]
    pub fn total_records_lost_estimate(&self) -> u64 {
        self.events
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.records_lost_estimate))
    }

    /// The total bytes dropped by events with `reason` (saturating). Useful for a per-reason
    /// metric series.
    #[must_use]
    pub fn bytes_skipped_for(&self, reason: ReasonCode) -> u64 {
        self.events
            .iter()
            .filter(|e| e.reason_code == reason)
            .fold(0u64, |acc, e| acc.saturating_add(e.bytes_skipped))
    }

    /// The records dropped by events with `reason` (saturating estimate): the per-reason
    /// complement of [`LossReport::bytes_skipped_for`], for the `ironbus_recovery_loss_records`
    /// metric series so an operator sees not just how many bytes recovery dropped but how
    /// many records, by reason.
    #[must_use]
    pub fn records_lost_for(&self, reason: ReasonCode) -> u64 {
        self.events
            .iter()
            .filter(|e| e.reason_code == reason)
            .fold(0u64, |acc, e| acc.saturating_add(e.records_lost_estimate))
    }

    /// Every per-reason and grand total a metrics scrape needs, computed in a SINGLE pass over the
    /// events.
    ///
    /// The individual accessors ([`total_bytes_skipped`](LossReport::total_bytes_skipped),
    /// [`data_loss_bytes`](LossReport::data_loss_bytes),
    /// [`bytes_skipped_for`](LossReport::bytes_skipped_for),
    /// [`records_lost_for`](LossReport::records_lost_for), …) each walk the whole event list, so a
    /// scrape that asks for every per-reason series calls them once per reason: O(reasons · events).
    /// This folds the same arithmetic ONCE into [`LossAggregate`]'s small fixed-size per-reason
    /// arrays, so the scrape is O(events) regardless of how many reasons or series it renders (#504).
    ///
    /// The per-reason arrays are indexed in [`ReasonCode::ALL`] order (so `bytes_skipped[i]` is the
    /// byte total for `ReasonCode::ALL[i]`), and every field matches its standalone accessor
    /// exactly, saturating add for saturating add and `is_data_loss` filter for `is_data_loss`
    /// filter, so this is purely the same answer computed once rather than rescanned per reason.
    #[must_use]
    pub fn aggregate(&self) -> LossAggregate {
        let mut agg = LossAggregate::default();
        agg.add(self);
        agg
    }

    /// The global loss cap in bytes for a log holding `durable_bytes` of durable data, using
    /// the default fraction ([`LossReport::GLOBAL_LOSS_CAP_NUMERATOR`] over
    /// [`LossReport::GLOBAL_LOSS_CAP_DENOMINATOR`], 1%). Integer math, rounding down.
    #[must_use]
    pub fn global_loss_cap_bytes(durable_bytes: u64) -> u64 {
        durable_bytes / LossReport::GLOBAL_LOSS_CAP_DENOMINATOR
            * LossReport::GLOBAL_LOSS_CAP_NUMERATOR
    }

    /// Checks what a recovery of a log with `durable_bytes` has lost against the I3 bounded-loss caps (#120):
    /// [`LossReport::PER_EVENT_BYTE_CAP`] for one event, and [`LossReport::global_loss_cap_bytes`] for all of
    /// them together, but at least as much as for one. Otherwise, a small log could not lose a single message.
    ///
    /// # Errors
    /// As for [`LossReport::check_caps`].
    pub fn check_recovery(&self, durable_bytes: u64) -> Result<(), CapViolation> {
        let per_event_cap = LossReport::PER_EVENT_BYTE_CAP;
        let global_cap = LossReport::global_loss_cap_bytes(durable_bytes).max(per_event_cap);
        self.check_caps(per_event_cap, global_cap)
    }

    /// Checks this report against caps: no single event may drop more than `per_event_cap`, and the total
    /// dropped may not exceed `global_cap`. Returns the first violation, or `Ok(())` if the loss is within
    /// bounds.
    ///
    /// A torn tail does not count ([`ReasonCode::is_data_loss`]). It was never synced, and it is as long as what
    /// was being written when the crash came.
    ///
    /// This is a pure function so the recovery path, the sim, and corpus or property fixtures
    /// can all assert the same bound.
    ///
    /// # Errors
    /// Returns the first [`CapViolation`] found.
    pub fn check_caps(&self, per_event_cap: u64, global_cap: u64) -> Result<(), CapViolation> {
        let mut lost = self.events.iter().filter(|e| e.reason_code.is_data_loss());
        if let Some(e) = lost.find(|e| e.bytes_skipped > per_event_cap) {
            return Err(CapViolation::PerEvent {
                bytes_skipped: e.bytes_skipped,
                cap: per_event_cap,
            });
        }
        let total = self.data_loss_bytes();
        if total > global_cap {
            return Err(CapViolation::Global {
                total_bytes_skipped: total,
                cap: global_cap,
            });
        }
        Ok(())
    }
}

/// A bounded-loss cap that [`LossReport::check_caps`] found exceeded: recovery must fail
/// closed rather than accept this as silent loss (#120, I3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapViolation {
    /// A single event dropped more than the per-event cap allows.
    PerEvent {
        /// The offending event's dropped bytes.
        bytes_skipped: u64,
        /// The per-event cap.
        cap: u64,
    },
    /// The total dropped across all events exceeded the global cap.
    Global {
        /// The total dropped across the report, without torn tails.
        total_bytes_skipped: u64,
        /// The global cap (derived from the durable byte count).
        cap: u64,
    },
}

impl std::fmt::Display for CapViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CapViolation::PerEvent { bytes_skipped, cap } => write!(
                f,
                "a recovery loss event dropped {bytes_skipped} bytes, over the per-event cap {cap}"
            ),
            CapViolation::Global {
                total_bytes_skipped,
                cap,
            } => write!(
                f,
                "recovery would drop {total_bytes_skipped} bytes total, over the global cap {cap}"
            ),
        }
    }
}

impl std::error::Error for CapViolation {}

impl Default for LossReport {
    fn default() -> LossReport {
        LossReport::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_report_is_empty_and_carries_the_current_schema_version() {
        let r = LossReport::new();
        assert!(r.is_empty());
        assert_eq!(r.schema_version, LossReport::SCHEMA_VERSION);
        assert_eq!(r.schema_version, 1);
        assert_eq!(LossReport::default(), r);
    }

    #[test]
    fn span_computes_bytes_skipped_and_saturates_a_reversed_range() {
        let e = LossEvent::span(3, 100, 180, 2, ReasonCode::TornTail);
        assert_eq!(e.bytes_skipped, 80);
        assert_eq!(e.byte_offset_start, 100);
        assert_eq!(e.byte_offset_end, 180);
        // A reversed range is an empty span, never an underflow.
        let empty = LossEvent::span(3, 180, 100, 0, ReasonCode::TornTail);
        assert_eq!(empty.bytes_skipped, 0);
    }

    #[test]
    fn totals_sum_across_events_and_saturate() {
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 10, 1, ReasonCode::TornTail));
        r.push(LossEvent::span(1, 0, 30, 2, ReasonCode::CorruptRecordBody));
        assert!(!r.is_empty());
        assert_eq!(r.total_bytes_skipped(), 40);
        assert_eq!(r.total_records_lost_estimate(), 3);

        // Two near-u64::MAX spans saturate rather than wrap.
        let mut big = LossReport::new();
        big.push(LossEvent::span(
            0,
            0,
            u64::MAX,
            u64::MAX,
            ReasonCode::TornTail,
        ));
        big.push(LossEvent::span(
            1,
            0,
            u64::MAX,
            u64::MAX,
            ReasonCode::TornTail,
        ));
        assert_eq!(big.total_bytes_skipped(), u64::MAX);
        assert_eq!(big.total_records_lost_estimate(), u64::MAX);
    }

    #[test]
    fn reason_codes_are_stable_and_distinct() {
        let all = [
            ReasonCode::TornTail,
            ReasonCode::CorruptRecordHeader,
            ReasonCode::CorruptRecordBody,
            ReasonCode::CorruptSegmentHeader,
            ReasonCode::SequenceGap,
            ReasonCode::ScrubberSuspect,
            ReasonCode::UnresolvedDictId,
            ReasonCode::UnknownKeyId,
            ReasonCode::AeadTagMismatch,
        ];
        // Frozen numeric codes (a renumber would break a deployed metrics consumer).
        assert_eq!(ReasonCode::TornTail.code(), 1);
        assert_eq!(ReasonCode::CorruptRecordHeader.code(), 2);
        assert_eq!(ReasonCode::CorruptRecordBody.code(), 3);
        assert_eq!(ReasonCode::CorruptSegmentHeader.code(), 4);
        assert_eq!(ReasonCode::SequenceGap.code(), 5);
        // Appended for the at-rest scrubber (#92, #59); append-only, no schema bump.
        assert_eq!(ReasonCode::ScrubberSuspect.code(), 6);
        // Appended for the absent-dictionary decompress loss (#357, #78); append-only, no
        // schema bump (the same move code 6 made).
        assert_eq!(ReasonCode::UnresolvedDictId.code(), 7);
        // Appended for at-rest encryption (#780); append-only, no schema bump.
        assert_eq!(ReasonCode::UnknownKeyId.code(), 8);
        assert_eq!(ReasonCode::AeadTagMismatch.code(), 9);
        // No two reasons share a code.
        let mut seen = std::collections::BTreeSet::new();
        for r in all {
            assert!(seen.insert(r.code()), "duplicate reason code for {r:?}");
        }
    }

    #[test]
    fn global_loss_cap_is_one_percent_rounding_down() {
        assert_eq!(LossReport::global_loss_cap_bytes(0), 0);
        assert_eq!(LossReport::global_loss_cap_bytes(100), 1);
        assert_eq!(LossReport::global_loss_cap_bytes(12_345), 123);
        assert_eq!(LossReport::PER_EVENT_BYTE_CAP, 64 * 1024 * 1024);
    }

    #[test]
    fn json_round_trips_and_is_stable() {
        let mut r = LossReport::new();
        r.push(LossEvent::span(
            7,
            4096,
            8192,
            3,
            ReasonCode::CorruptRecordBody,
        ));
        let json = serde_json::to_string(&r).unwrap();
        // The shape a consumer reads: the version, the named reason, and the span fields.
        assert!(json.contains("\"schema_version\":1"), "{json}");
        assert!(
            json.contains("\"reason_code\":\"CorruptRecordBody\""),
            "{json}"
        );
        assert!(json.contains("\"bytes_skipped\":4096"), "{json}");
        // Round-trips back to an equal value.
        let back: LossReport = serde_json::from_str(&json).unwrap();
        assert_eq!(back, r);
        assert_eq!(back.schema_version, LossReport::SCHEMA_VERSION);
    }

    /// The frozen golden for the `ironbus.loss-report.v1` schema: the EXACT serialized JSON of a
    /// representative report, byte for byte (pretty-printed for a human-readable, reviewable
    /// diff). This is the external contract the doc `docs/schemas/loss-report.v1.md` names. The
    /// weaker `json_round_trips_and_is_stable` above asserts only that three substrings appear,
    /// so it would not catch a field RENAME, a field REMOVAL, a field REORDER, or a `serde`
    /// rename attribute creeping in. This golden pins the whole shape: any such change is a CI
    /// failure here, forcing a deliberate `schema_version` bump rather than a silent break.
    ///
    /// The fixture exercises two events with distinct reasons so the per-event field set, the
    /// event ordering, and two of the five `ReasonCode` variant names are all pinned at once.
    #[test]
    fn golden_loss_report_v1_serialization_is_frozen() {
        // The frozen golden. Editing this string is a deliberate, reviewed schema change; a
        // change to the struct that is NOT mirrored here fails the assert.
        const GOLDEN: &str = r#"{
  "schema_version": 1,
  "events": [
    {
      "segment_id": 0,
      "byte_offset_start": 4096,
      "byte_offset_end": 8192,
      "bytes_skipped": 4096,
      "records_lost_estimate": 1,
      "reason_code": "TornTail"
    },
    {
      "segment_id": 2,
      "byte_offset_start": 65536,
      "byte_offset_end": 131072,
      "bytes_skipped": 65536,
      "records_lost_estimate": 7,
      "reason_code": "CorruptRecordBody"
    }
  ]
}"#;

        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 4096, 8192, 1, ReasonCode::TornTail));
        r.push(LossEvent::span(
            2,
            65_536,
            131_072,
            7,
            ReasonCode::CorruptRecordBody,
        ));

        let json = serde_json::to_string_pretty(&r).unwrap();
        assert_eq!(
            json, GOLDEN,
            "the ironbus.loss-report.v1 JSON shape changed without a reviewed schema bump; if this \
             is intentional, bump LossReport::SCHEMA_VERSION, update docs/schemas/loss-report.v1.md, \
             and freeze a new golden"
        );

        // The golden also round-trips back to the exact value (the schema is symmetric).
        let back: LossReport = serde_json::from_str(GOLDEN).unwrap();
        assert_eq!(back, r);
        assert_eq!(back.schema_version, LossReport::SCHEMA_VERSION);
    }

    /// Freeze the on-the-wire `serde` representation of every `ReasonCode` variant alongside its
    /// stable numeric `code()` and `metric_label()`. The numeric codes are already pinned by
    /// `reason_codes_are_stable_and_distinct`; this adds the third leg, the JSON variant NAME a
    /// `LossReport` consumer parses, so a `#[serde(rename = ...)]` or a variant rename can never
    /// silently change the externally-frozen `ironbus.loss-report.v1` reason vocabulary. Each
    /// triple (code, label, json-name) is the frozen contract `docs/schemas/loss-report.v1.md`
    /// enumerates.
    #[test]
    fn golden_reason_code_vocabulary_is_frozen() {
        // (numeric code, metric label, serde JSON name), in code order. Append-only: a new reason
        // adds a row; an existing row never changes.
        let frozen: [(u16, &str, &str); 9] = [
            (1, "torn_tail", "\"TornTail\""),
            (2, "corrupt_record_header", "\"CorruptRecordHeader\""),
            (3, "corrupt_record_body", "\"CorruptRecordBody\""),
            (4, "corrupt_segment_header", "\"CorruptSegmentHeader\""),
            (5, "sequence_gap", "\"SequenceGap\""),
            (6, "scrubber_suspect", "\"ScrubberSuspect\""),
            (7, "unresolved_dict_id", "\"UnresolvedDictId\""),
            (8, "unknown_key_id", "\"UnknownKeyId\""),
            (9, "aead_tag_mismatch", "\"AeadTagMismatch\""),
        ];
        assert_eq!(
            ReasonCode::ALL.len(),
            frozen.len(),
            "a ReasonCode variant was added or removed without updating the frozen vocabulary"
        );
        for (rc, &(code, label, json_name)) in ReasonCode::ALL.iter().zip(frozen.iter()) {
            assert_eq!(rc.code(), code, "frozen numeric code for {rc:?}");
            assert_eq!(rc.metric_label(), label, "frozen metric label for {rc:?}");
            assert_eq!(
                serde_json::to_string(rc).unwrap(),
                json_name,
                "frozen serde JSON name for {rc:?}"
            );
            // The JSON name round-trips back to the same variant.
            let back: ReasonCode = serde_json::from_str(json_name).unwrap();
            assert_eq!(back, *rc, "reason code JSON name round-trips for {rc:?}");
        }
    }

    #[test]
    fn check_caps_accepts_loss_within_bounds() {
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 100, 1, ReasonCode::TornTail));
        r.push(LossEvent::span(1, 0, 100, 1, ReasonCode::CorruptRecordBody));
        // Each event (100) is under the per-event cap, and the total (200) is under the global.
        assert_eq!(r.check_caps(150, 500), Ok(()));
        // An empty report is always within bounds.
        assert_eq!(LossReport::new().check_caps(0, 0), Ok(()));
    }

    #[test]
    fn check_caps_rejects_a_single_oversized_event() {
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 50, 1, ReasonCode::CorruptRecordBody));
        r.push(LossEvent::span(1, 0, 300, 1, ReasonCode::CorruptRecordBody));
        // The second event (300) exceeds the per-event cap (200), even though the global cap
        // is generous. The per-event check fires first and names the offending event.
        assert_eq!(
            r.check_caps(200, 10_000),
            Err(CapViolation::PerEvent {
                bytes_skipped: 300,
                cap: 200,
            })
        );
    }

    #[test]
    fn bytes_skipped_for_sums_per_reason_and_labels_are_frozen() {
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 10, 1, ReasonCode::TornTail));
        r.push(LossEvent::span(1, 0, 30, 1, ReasonCode::CorruptRecordBody));
        r.push(LossEvent::span(2, 0, 5, 1, ReasonCode::TornTail));
        assert_eq!(r.bytes_skipped_for(ReasonCode::TornTail), 15);
        assert_eq!(r.bytes_skipped_for(ReasonCode::CorruptRecordBody), 30);
        assert_eq!(r.bytes_skipped_for(ReasonCode::SequenceGap), 0);
        // The per-reason totals sum to the grand total.
        let by_reason: u64 = ReasonCode::ALL
            .iter()
            .map(|&rc| r.bytes_skipped_for(rc))
            .sum();
        assert_eq!(by_reason, r.total_bytes_skipped());
        // Labels are frozen and distinct, in code order.
        assert_eq!(ReasonCode::ALL.len(), 9);
        assert_eq!(ReasonCode::TornTail.metric_label(), "torn_tail");
        assert_eq!(
            ReasonCode::CorruptRecordHeader.metric_label(),
            "corrupt_record_header"
        );
        assert_eq!(
            ReasonCode::ScrubberSuspect.metric_label(),
            "scrubber_suspect"
        );
        assert_eq!(
            ReasonCode::UnresolvedDictId.metric_label(),
            "unresolved_dict_id"
        );
        let labels: std::collections::BTreeSet<_> =
            ReasonCode::ALL.iter().map(|rc| rc.metric_label()).collect();
        assert_eq!(labels.len(), 9, "labels are distinct");
    }

    #[test]
    fn records_lost_for_sums_per_reason() {
        // Per-reason record counts mirror the per-reason byte counts: distinct estimates
        // sum by reason and across all reasons to the grand total.
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 10, 2, ReasonCode::TornTail));
        r.push(LossEvent::span(1, 0, 30, 7, ReasonCode::CorruptRecordBody));
        r.push(LossEvent::span(2, 0, 5, 3, ReasonCode::TornTail));
        assert_eq!(r.records_lost_for(ReasonCode::TornTail), 5);
        assert_eq!(r.records_lost_for(ReasonCode::CorruptRecordBody), 7);
        assert_eq!(r.records_lost_for(ReasonCode::SequenceGap), 0);
        let by_reason: u64 = ReasonCode::ALL
            .iter()
            .map(|&rc| r.records_lost_for(rc))
            .sum();
        assert_eq!(by_reason, r.total_records_lost_estimate());
    }

    #[test]
    fn data_loss_bytes_excludes_torn_tail() {
        // A torn tail is a reported skip but NOT data loss (the bytes were never fully written),
        // so it counts toward total_bytes_skipped but is excluded from data_loss_bytes (#59).
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 100, 1, ReasonCode::TornTail));
        r.push(LossEvent::span(1, 0, 30, 1, ReasonCode::CorruptRecordBody));
        r.push(LossEvent::span(
            2,
            0,
            20,
            1,
            ReasonCode::CorruptRecordHeader,
        ));
        // The skip total includes the torn tail; the data-loss total does not.
        assert_eq!(r.total_bytes_skipped(), 150);
        assert_eq!(r.data_loss_bytes(), 50, "torn tail excluded from data loss");
        // is_data_loss is the per-reason predicate the total filters on: only TornTail is excluded.
        assert!(!ReasonCode::TornTail.is_data_loss());
        for rc in ReasonCode::ALL {
            assert_eq!(
                rc.is_data_loss(),
                rc != ReasonCode::TornTail,
                "only TornTail is excluded from data loss for {rc:?}"
            );
        }
        // A report whose only event is a torn tail reports zero data loss but non-zero skip.
        let mut torn_only = LossReport::new();
        torn_only.push(LossEvent::span(0, 0, 64, 1, ReasonCode::TornTail));
        assert_eq!(torn_only.total_bytes_skipped(), 64);
        assert_eq!(torn_only.data_loss_bytes(), 0);
        // ScrubberSuspect (the appended at-rest-scrubber reason) DOES count as data loss.
        let mut scrub = LossReport::new();
        scrub.push(LossEvent::span(0, 0, 40, 1, ReasonCode::ScrubberSuspect));
        assert_eq!(scrub.data_loss_bytes(), 40);
        // UnresolvedDictId (the appended absent-dictionary reason, #357) ALSO counts as data loss:
        // intact but undecodable data is still lost decodable data.
        let mut dict = LossReport::new();
        dict.push(LossEvent::span(0, 0, 55, 1, ReasonCode::UnresolvedDictId));
        assert_eq!(dict.data_loss_bytes(), 55);
        assert!(ReasonCode::UnresolvedDictId.is_data_loss());
    }

    #[test]
    fn decompress_error_maps_to_the_right_reason_code() {
        use ironbus_core::compress::DecompressError;
        // The #357 seam: a decode-time decompression failure routes onto the frozen vocabulary.
        // An unresolved dict_id is the distinct UnresolvedDictId reason (absent decode input, not
        // bit-rot).
        assert_eq!(
            ReasonCode::for_decompress_error(DecompressError::PoisonUnresolvedDict(7)),
            ReasonCode::UnresolvedDictId
        );
        // An unknown codec, an over-cap bomb claim, a corrupt stream, and a malformed descriptor
        // all map to CorruptRecordBody: the framed body did not yield the data it promised.
        for err in [
            DecompressError::PoisonUnknownCodec(2),
            DecompressError::DecompressedTooLarge {
                claimed: u32::MAX,
                cap: 8 * 1024 * 1024,
            },
            DecompressError::CorruptStream,
            DecompressError::TruncatedDescriptor,
            DecompressError::BadRawLength,
        ] {
            assert_eq!(
                ReasonCode::for_decompress_error(err),
                ReasonCode::CorruptRecordBody,
                "{err:?} maps to CorruptRecordBody"
            );
        }
        // Both mapped reasons are corruption skips (quarantined) and count as data loss.
        assert!(crate::quarantine::is_corruption_skip(
            ReasonCode::UnresolvedDictId
        ));
        assert!(ReasonCode::UnresolvedDictId.is_data_loss());
    }

    #[test]
    fn aggregate_matches_the_per_reason_accessors_in_one_pass() {
        // A report with several reasons (including repeats and a saturating-prone span) so the
        // single-pass aggregate is exercised against every standalone accessor it replaces (#504).
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 10, 2, ReasonCode::TornTail));
        r.push(LossEvent::span(1, 0, 30, 7, ReasonCode::CorruptRecordBody));
        r.push(LossEvent::span(2, 0, 5, 3, ReasonCode::TornTail));
        r.push(LossEvent::span(3, 0, 40, 1, ReasonCode::ScrubberSuspect));
        r.push(LossEvent::span(4, 0, 55, 4, ReasonCode::UnresolvedDictId));

        let agg = r.aggregate();
        // The grand totals match their accessors exactly.
        assert_eq!(agg.total_bytes_skipped, r.total_bytes_skipped());
        assert_eq!(
            agg.total_records_lost_estimate,
            r.total_records_lost_estimate()
        );
        assert_eq!(agg.data_loss_bytes, r.data_loss_bytes());
        // The per-reason arrays match the per-reason accessors, in ReasonCode::ALL order.
        for (i, &rc) in ReasonCode::ALL.iter().enumerate() {
            assert_eq!(
                agg.bytes_skipped[i],
                r.bytes_skipped_for(rc),
                "bytes for {rc:?}"
            );
            assert_eq!(
                agg.records_lost[i],
                r.records_lost_for(rc),
                "records for {rc:?}"
            );
        }
        // The per-reason arrays sum back to the grand totals (no event was dropped or double-counted).
        assert_eq!(
            agg.bytes_skipped.iter().sum::<u64>(),
            agg.total_bytes_skipped
        );
        assert_eq!(
            agg.records_lost.iter().sum::<u64>(),
            agg.total_records_lost_estimate
        );

        // An empty report aggregates to all zeros.
        assert_eq!(LossReport::new().aggregate(), LossAggregate::default());

        // Saturation in the single pass matches the saturating accessors: two near-MAX torn tails
        // saturate the total, and a non-torn near-MAX span saturates the data-loss total too.
        let mut big = LossReport::new();
        big.push(LossEvent::span(
            0,
            0,
            u64::MAX,
            u64::MAX,
            ReasonCode::TornTail,
        ));
        big.push(LossEvent::span(
            1,
            0,
            u64::MAX,
            u64::MAX,
            ReasonCode::TornTail,
        ));
        big.push(LossEvent::span(
            2,
            0,
            u64::MAX,
            u64::MAX,
            ReasonCode::CorruptRecordBody,
        ));
        let bagg = big.aggregate();
        assert_eq!(bagg.total_bytes_skipped, big.total_bytes_skipped());
        assert_eq!(bagg.total_bytes_skipped, u64::MAX);
        assert_eq!(
            bagg.total_records_lost_estimate,
            big.total_records_lost_estimate()
        );
        assert_eq!(bagg.data_loss_bytes, big.data_loss_bytes());
        for (i, &rc) in ReasonCode::ALL.iter().enumerate() {
            assert_eq!(bagg.bytes_skipped[i], big.bytes_skipped_for(rc));
            assert_eq!(bagg.records_lost[i], big.records_lost_for(rc));
        }
    }

    #[test]
    fn a_torn_tail_does_not_count_towards_the_caps() {
        let mut r = LossReport::new();
        r.push(LossEvent::span(0, 0, 1_000, 1, ReasonCode::TornTail));
        assert_eq!(r.check_caps(0, 0), Ok(()));
        r.push(LossEvent::span(1, 0, 100, 1, ReasonCode::CorruptRecordBody));
        assert_eq!(r.check_caps(100, 100), Ok(()));
        assert_eq!(
            r.check_caps(100, 99),
            Err(CapViolation::Global {
                total_bytes_skipped: 100,
                cap: 99,
            })
        );
    }

    #[test]
    fn a_recovery_may_lose_one_event_or_one_percent() {
        const MIB: u64 = 1 << 20;
        let lost = |events: &[u64]| {
            let mut r = LossReport::new();
            for &bytes in events {
                r.push(LossEvent::span(
                    0,
                    0,
                    bytes,
                    1,
                    ReasonCode::CorruptRecordBody,
                ));
            }
            r
        };
        for durable_bytes in [0, MIB, 6_400 * MIB] {
            assert_eq!(lost(&[64 * MIB]).check_recovery(durable_bytes), Ok(()));
            assert_eq!(
                lost(&[64 * MIB + 1]).check_recovery(durable_bytes),
                Err(CapViolation::PerEvent {
                    bytes_skipped: 64 * MIB + 1,
                    cap: 64 * MIB,
                })
            );
            assert_eq!(
                lost(&[64 * MIB, 1]).check_recovery(durable_bytes),
                Err(CapViolation::Global {
                    total_bytes_skipped: 64 * MIB + 1,
                    cap: 64 * MIB,
                })
            );
        }
        let large = 10_000 * MIB;
        assert_eq!(lost(&[50 * MIB, 50 * MIB]).check_recovery(large), Ok(()));
        assert!(lost(&[50 * MIB, 51 * MIB]).check_recovery(large).is_err());
    }

    #[test]
    fn check_caps_rejects_a_cascade_over_the_global_cap() {
        // Many events, each under the per-event cap, summing past the global cap: a cascade of
        // skipped spans that turns bounded loss into unbounded loss.
        let mut r = LossReport::new();
        for i in 0..5u64 {
            r.push(LossEvent::span(i, 0, 100, 1, ReasonCode::CorruptRecordBody));
        }
        assert_eq!(r.total_bytes_skipped(), 500);
        // Per-event cap (200) holds for every event, but the total (500) exceeds the global (400).
        assert_eq!(
            r.check_caps(200, 400),
            Err(CapViolation::Global {
                total_bytes_skipped: 500,
                cap: 400,
            })
        );
    }
}
