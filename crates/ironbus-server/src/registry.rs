// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the broker counts and measures for its metrics while it works (#97), with little work and in little memory.
//!
//! Counting does not allocate, except for the first message of each stream. The memory is limited, however many streams and messages
//! there are: the histograms have fixed buckets, and only so many streams are counted on their own.
//! A scrape reads the counts and never looks at the logs. [`crate::health`] writes the text of the metrics.
//!
//! How far the consumer groups are is not counted here. A scrape asks the groups themselves
//! ([`crate::engine::Engine::group_consumer_stats`]).

use ironbus_proto::message::AckLevel;
use std::collections::HashMap;

/// The frozen registry-histogram bucket upper bounds, in NANOSECONDS, ascending, matching the
/// fixed second-valued set the issue pins: `{0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05,
/// 0.1, 0.2, 0.5, 1, 2, 5}`. An implicit `+Inf` bucket follows. These are a compile-time
/// constant, NOT runtime-configurable: a runtime-tunable bucket set would unbound the
/// per-series memory, so the bucket count (and thus the per-histogram cost) is fixed here.
pub const REGISTRY_BUCKET_BOUNDS_NANOS: [u64; 13] = [
    500_000,       // 0.0005 s (500 us)
    1_000_000,     // 0.001 s (1 ms)
    2_000_000,     // 0.002 s
    5_000_000,     // 0.005 s
    10_000_000,    // 0.01 s
    20_000_000,    // 0.02 s
    50_000_000,    // 0.05 s
    100_000_000,   // 0.1 s
    200_000_000,   // 0.2 s
    500_000_000,   // 0.5 s
    1_000_000_000, // 1 s
    2_000_000_000, // 2 s
    5_000_000_000, // 5 s
];

/// The Prometheus `le` labels (seconds) matching [`REGISTRY_BUCKET_BOUNDS_NANOS`], one per bound.
/// The implicit final `+Inf` bucket is rendered separately.
pub const REGISTRY_BUCKET_LE_SECONDS: [&str; 13] = [
    "0.0005", "0.001", "0.002", "0.005", "0.01", "0.02", "0.05", "0.1", "0.2", "0.5", "1", "2", "5",
];

/// The number of stored bucket slots: one per bound plus the trailing `+Inf` bucket.
pub const REGISTRY_BUCKET_SLOTS: usize = REGISTRY_BUCKET_BOUNDS_NANOS.len() + 1;

/// A histogram over the FIXED [`REGISTRY_BUCKET_BOUNDS_NANOS`] bucket set, observed in
/// nanoseconds. `observe` is allocation-free (it only indexes a fixed array and adds), and the
/// stored size is a compile-time constant, so a registry of these has a fixed memory ceiling.
///
/// The bucket counts are stored NON-cumulatively and made cumulative only at exposition time, so
/// an observation touches exactly one slot.
#[derive(Clone, Copy, Debug)]
pub struct FixedHistogram {
    /// Per-bucket observation counts (length = bounds + 1 for the `+Inf` bucket).
    counts: [u64; REGISTRY_BUCKET_SLOTS],
    /// The running sum of all observed nanoseconds (saturating).
    sum_nanos: u64,
    /// The total number of observations.
    count: u64,
}

impl Default for FixedHistogram {
    fn default() -> FixedHistogram {
        FixedHistogram {
            counts: [0; REGISTRY_BUCKET_SLOTS],
            sum_nanos: 0,
            count: 0,
        }
    }
}

impl FixedHistogram {
    /// Records one observation of `nanos` nanoseconds (the `le` bound is inclusive). Allocation-free:
    /// it finds the bucket by a linear scan of the fixed bounds and bumps one `u64` slot, the running
    /// sum, and the count.
    pub fn observe(&mut self, nanos: u64) {
        self.observe_all(nanos, 1);
    }

    /// Records `count` observations of `nanos` nanoseconds each.
    pub fn observe_all(&mut self, nanos: u64, count: u64) {
        let idx = REGISTRY_BUCKET_BOUNDS_NANOS
            .iter()
            .position(|&bound| nanos <= bound)
            .unwrap_or(REGISTRY_BUCKET_BOUNDS_NANOS.len());
        // `idx` is in `0..=REGISTRY_BUCKET_BOUNDS_NANOS.len()`, always a valid `counts` index
        // (length is `+1`), so this never panics; use `get_mut` so a future bounds change cannot
        // introduce an index-panic in a lib path.
        if let Some(slot) = self.counts.get_mut(idx) {
            *slot += count;
        }
        let sum = nanos.saturating_mul(count);
        self.sum_nanos = self.sum_nanos.saturating_add(sum);
        self.count += count;
    }

    /// The total number of observations (the histogram `_count`).
    #[must_use]
    pub fn count(&self) -> u64 {
        self.count
    }

    /// The running sum of observed nanoseconds (the `_sum`, before the seconds conversion).
    #[must_use]
    pub fn sum_nanos(&self) -> u64 {
        self.sum_nanos
    }

    /// The CUMULATIVE bucket counts, one per [`REGISTRY_BUCKET_BOUNDS_NANOS`] bound (each includes
    /// every lower bucket), as a Prometheus histogram requires. The `+Inf` bucket equals
    /// [`FixedHistogram::count`]. Returned by value (a fixed-size array, on the stack), so the
    /// scrape rendering allocates nothing for it.
    #[must_use]
    pub fn cumulative_buckets(&self) -> [u64; REGISTRY_BUCKET_BOUNDS_NANOS.len()] {
        let mut cumulative = [0u64; REGISTRY_BUCKET_BOUNDS_NANOS.len()];
        let mut running = 0u64;
        for (i, slot) in cumulative.iter_mut().enumerate() {
            running = running.saturating_add(self.counts.get(i).copied().unwrap_or(0));
            *slot = running;
        }
        cumulative
    }
}

/// The HARD CAP on the number of streams that a registry counts on their own (#97). Otherwise, a node with very many streams would run
/// out of memory because of its metrics.
pub const MAX_STREAM_SERIES: usize = 1024;

/// So many more streams are known by name in each registry, although they share one series. That is why a stream counts only once in
/// `*_labels_dropped_total`, however many messages it has. Those after them are only counted there.
pub const MAX_OVERFLOW_LEDGER: usize = MAX_STREAM_SERIES;

/// Only so many bytes of a stream's name are kept, so that a series always has the same size. Streams whose names begin with the same
/// 64 bytes share a series.
pub const MAX_STREAM_LABEL_BYTES: usize = 64;

/// The stored (possibly truncated) key bytes for `name`: at most [`MAX_STREAM_LABEL_BYTES`]
/// bytes, so an over-long label can never grow the inline buffer.
fn stored_key(name: &[u8]) -> &[u8] {
    name.get(..MAX_STREAM_LABEL_BYTES.min(name.len()))
        .unwrap_or(name)
}

/// How many messages were published to one stream (#571), with the name of the stream. Fixed size, so an array of these has a fixed
/// memory cost.
#[derive(Clone, Copy)]
struct ThroughputSeries {
    /// The name of the stream, stored inline as a fixed byte buffer (no heap allocation).
    label: [u8; MAX_STREAM_LABEL_BYTES],
    /// The used length of `label` (a fixed-width `u16` for a portable per-series size).
    label_len: u16,
    /// Whether this slot is occupied.
    used: bool,
    /// Records produced to this stream (monotonic).
    produced: u64,
}

impl ThroughputSeries {
    const EMPTY: ThroughputSeries = ThroughputSeries {
        label: [0u8; MAX_STREAM_LABEL_BYTES],
        label_len: 0,
        used: false,
        produced: 0,
    };

    /// Copies `name`'s (possibly truncated) stored key into the inline label buffer and marks used.
    /// Allocation-free (a fixed-size `copy_from_slice` into the preallocated buffer).
    fn store_label(&mut self, name: &[u8]) {
        let key = stored_key(name);
        let n = key.len().min(MAX_STREAM_LABEL_BYTES);
        if let (Some(dst), Some(src)) = (self.label.get_mut(..n), key.get(..n)) {
            dst.copy_from_slice(src);
        }
        self.label_len = u16::try_from(n).unwrap_or(u16::MAX);
        self.used = true;
    }

    /// What is stored of the label.
    fn key(&self) -> &[u8] {
        self.label.get(..usize::from(self.label_len)).unwrap_or(&[])
    }

    /// The rendered label as a `&str` (the stored bytes are a prefix of a validated graphic-ASCII
    /// name, so valid UTF-8; a defensive failure renders empty rather than panicking in a lib path).
    fn label_str(&self) -> &str {
        core::str::from_utf8(self.key()).unwrap_or("")
    }
}

/// The synthetic label every over-cap throughput series folds into, so the TOTAL produced
/// stays visible even once distinct stream labels are refused at the cap (#571).
pub const OVERFLOW_THROUGHPUT_LABEL: &str = "__overflow__";

/// The per-stream THROUGHPUT registry (#571): records produced per stream, as monotonic counters keyed by the stream LABEL, with a hard
/// cardinality bound: up to [`MAX_STREAM_SERIES`] distinct labels, then a new label is REFUSED
/// its own series and its count folds into `{stream="__overflow__"}`, so an unbounded stream cardinality can never OOM the node the
/// metrics protect while the TOTAL throughput stays visible. What the groups have consumed is counted in the groups themselves.
///
/// `labels_dropped` counts each DISTINCT refused label once (on its first fold), an operator's cardinality-pressure signal.
///
/// Allocation-free on the steady-state record path (an existing label resolves O(1) via the
/// label->slot side-index, #486); the once-per-new-label claim records
/// the mapping off the hot path. Never walks the log or the disk.
pub struct ThroughputRegistry {
    /// The fixed-capacity series array (a boxed slice of exactly [`MAX_STREAM_SERIES`] slots),
    /// allocated ONCE at construction. A new label takes the first free slot; past the cap it folds.
    series: Box<[ThroughputSeries]>,
    /// The number of occupied slots in `series`.
    len: usize,
    /// A label->slot side-index so a record for an existing label resolves O(1), preallocated at the
    /// cap so a claim never resizes it on the hot path. One entry per occupied primary series, plus
    /// one per distinct over-cap label tracked in the bounded overflow ledger (mapped to its ledger
    /// slot via [`OVERFLOW_INDEX_BASE`](ThroughputRegistry::OVERFLOW_INDEX_BASE)), so a re-record of a
    /// folded label resolves O(1) too.
    slot_index: HashMap<Box<[u8]>, usize>,
    /// The BOUNDED overflow fold-ledger: up to
    /// [`MAX_OVERFLOW_LEDGER`] inline entries, one per DISTINCT over-cap label, so a re-record of a
    /// folded label adds into ITS slot and `labels_dropped` counts each distinct label ONCE on its
    /// first fold. Allocated once; part of the fixed memory ceiling, NOT an unbounded per-label map.
    overflow_ledger: Box<[ThroughputSeries]>,
    /// The number of occupied slots in `overflow_ledger` (the count of DISTINCT folded labels).
    overflow_ledger_len: usize,
    /// `*_labels_dropped_total`: the number of DISTINCT labels refused a primary series at the cap.
    /// Bumps only on the FIRST fold of a distinct label, NEVER per record, so a folded label recording
    /// again does not inflate it. A monotonic cardinality-pressure signal.
    labels_dropped: u64,
}

impl Default for ThroughputRegistry {
    fn default() -> ThroughputRegistry {
        ThroughputRegistry {
            series: vec![ThroughputSeries::EMPTY; MAX_STREAM_SERIES].into_boxed_slice(),
            len: 0,
            // Sized for the primary cap PLUS the overflow ledger cap, so neither a primary claim nor an
            // overflow-ledger insert resizes the index on the record path.
            slot_index: HashMap::with_capacity(MAX_STREAM_SERIES + MAX_OVERFLOW_LEDGER),
            overflow_ledger: vec![ThroughputSeries::EMPTY; MAX_OVERFLOW_LEDGER].into_boxed_slice(),
            overflow_ledger_len: 0,
            labels_dropped: 0,
        }
    }
}

impl ThroughputRegistry {
    /// The `slot_index` value offset that distinguishes an OVERFLOW-LEDGER slot from a primary-series
    /// slot: a stored value `>= OVERFLOW_INDEX_BASE` is `OVERFLOW_INDEX_BASE + ledger_slot`. Sized at
    /// the primary cap, so the two index spaces never collide.
    const OVERFLOW_INDEX_BASE: usize = MAX_STREAM_SERIES;

    /// Records one record PRODUCED to the stream `name` (#571): resolves (or claims, or folds) its series and counts there.
    /// O(1) and allocation-free for an EXISTING label: a primary series OR an already-folded over-cap
    /// label (the side-index resolves either, then a borrowed mutation). A brand-new label claims a
    /// free primary slot, then a bounded overflow-ledger slot at the cap (the only allocations, once
    /// per distinct label, off the steady-state path); `labels_dropped` counts each DISTINCT refused
    /// label ONCE.
    pub fn record_produced(&mut self, name: &[u8]) {
        let count = |slot: &mut ThroughputSeries| slot.produced = slot.produced.saturating_add(1);
        let key = stored_key(name);
        // An EXISTING label — a primary series OR an already-folded over-cap label — resolves O(1).
        if let Some(&idx) = self.slot_index.get(key) {
            if idx >= Self::OVERFLOW_INDEX_BASE {
                if let Some(slot) = self
                    .overflow_ledger
                    .get_mut(idx - Self::OVERFLOW_INDEX_BASE)
                {
                    count(slot);
                    return;
                }
            } else if let Some(slot) = self.series.get_mut(idx) {
                count(slot);
                return;
            }
        }
        // A brand-new label with a free primary slot: claim it and record its key->slot mapping.
        if self.len < MAX_STREAM_SERIES {
            if let Some(slot) = self.series.get_mut(self.len) {
                slot.store_label(name);
                count(slot);
                self.slot_index.insert(Box::from(key), self.len);
                self.len += 1;
                return;
            }
        }
        // The primary cap is reached: a brand-new DISTINCT over-cap label folds into the bounded
        // overflow ledger (counted ONCE), so a re-record of it resolves O(1) above next time.
        if self.overflow_ledger_len < MAX_OVERFLOW_LEDGER {
            if let Some(slot) = self.overflow_ledger.get_mut(self.overflow_ledger_len) {
                slot.store_label(name);
                count(slot);
                self.slot_index.insert(
                    Box::from(key),
                    Self::OVERFLOW_INDEX_BASE + self.overflow_ledger_len,
                );
                self.overflow_ledger_len += 1;
                self.labels_dropped = self.labels_dropped.saturating_add(1);
                return;
            }
        }
        // Even the bounded ledger is saturated (more distinct over-cap labels than its capacity over
        // the broker's life): count the distinct drop, but do NOT fold its counts (it cannot be tracked
        // without a slot, and an untracked fold could not be resolved O(1) on a re-record). The
        // reported overflow totals are then a documented LOWER BOUND; `labels_dropped` still flags the
        // pressure.
        self.labels_dropped = self.labels_dropped.saturating_add(1);
    }

    /// Invokes `f(label, produced)` for each occupied DISTINCT primary series. O(number of
    /// series), allocation-free; the overflow fold is emitted by the caller via the accessors below.
    pub fn for_each_series<F: FnMut(&str, u64)>(&self, mut f: F) {
        for slot in self.series.iter().take(self.len) {
            if slot.used {
                f(slot.label_str(), slot.produced);
            }
        }
    }

    /// Whether the overflow fold is in use (at least one label refused a primary series at the cap).
    #[must_use]
    pub fn has_overflow(&self) -> bool {
        self.overflow_ledger_len > 0 || self.labels_dropped > 0
    }

    /// The folded produced count of every over-cap stream label (`{stream="__overflow__"}`): the sum
    /// over the bounded ledger. A documented LOWER BOUND if the ledger ever saturated.
    #[must_use]
    pub fn overflow_produced(&self) -> u64 {
        self.overflow_ledger
            .iter()
            .take(self.overflow_ledger_len)
            .fold(0u64, |acc, s| acc.saturating_add(s.produced))
    }

    /// The count of DISTINCT stream labels refused a primary series at the cap (a
    /// cardinality-pressure signal, the `*_labels_dropped_total` counter). Counts each distinct label
    /// once (on its first fold), never per record.
    #[must_use]
    pub fn labels_dropped(&self) -> u64 {
        self.labels_dropped
    }

    /// The number of occupied distinct primary series (for the memory-ceiling test and operators).
    #[must_use]
    pub fn series_len(&self) -> usize {
        self.len
    }
}

/// The HARD allocation cap on the number of distinct per-stream CONSUMER metric series
/// [`StreamConsumerRegistry`] preallocates (#600, the #681 named-stream metrics follow-up). It is
/// the fixed backstop that keeps the registry's memory a compile-time constant regardless of the
/// operator's `max_metric_streams` setting: the configured cardinality cap is CLAMPED to this, so a
/// misconfigured huge value can never grow the preallocated arrays past this ceiling (the exact OOM
/// the whole bounded registry exists to prevent). The configured cap can only LOWER the fold
/// threshold below this, never raise the allocation. Sized to match [`MAX_STREAM_SERIES`] so the
/// per-stream metric surface has the same generous-but-finite ceiling as the throughput one.
pub const MAX_METRIC_STREAM_SERIES: usize = MAX_STREAM_SERIES;

/// The synthetic `stream` label every over-cap per-stream consumer series folds into (#600), so the
/// TOTAL delivered/acked/dead-lettered/filtered across the un-labelled streams stays visible even
/// once distinct stream labels are refused at the configured cap. A DISTINCT spelling from the
/// throughput `__overflow__` fold on purpose: this fold is driven by the CONFIGURABLE
/// `max_metric_streams` cap (an operator's cardinality budget), not the fixed 1024-series backstop,
/// so `__other__` reads as "streams past your metric budget" rather than "past the hard ceiling".
pub const OTHER_STREAM_LABEL: &str = "__other__";

/// One per-stream CONSUMER metric series (#600): the inline (heap-free) stream label plus the four
/// monotonic counts mirroring what the DEFAULT stream emits globally — records DELIVERED, ACKED,
/// DEAD-LETTERED (poison), and FILTERED (per-subject skip) for one NAMED stream. Fixed size, so an
/// array of these has a fixed memory cost, exactly like [`ThroughputSeries`].
#[derive(Clone, Copy)]
struct StreamConsumerSeries {
    /// The stream label, stored inline as a fixed byte buffer (no heap allocation).
    label: [u8; MAX_STREAM_LABEL_BYTES],
    /// The used length of `label` (a fixed-width `u16` for a portable per-series size).
    label_len: u16,
    /// Whether this slot is occupied.
    used: bool,
    /// Message deliveries handed out to this stream's consumers (a redelivery counts again),
    /// monotonic — the per-stream twin of the global `ironbus_delivered_total`.
    delivered: u64,
    /// Commits via ack in this stream's work-groups (monotonic) — the per-stream
    /// `ironbus_acks_total`.
    acked: u64,
    /// Poison messages dead-lettered to this stream's own DLQ (monotonic) — the per-stream
    /// `ironbus_dead_lettered_total`.
    dead_lettered: u64,
    /// Records skipped by a per-subject filtered consumer on this stream (monotonic) — the
    /// per-stream `ironbus_filtered_total`.
    filtered: u64,
}

impl StreamConsumerSeries {
    const EMPTY: StreamConsumerSeries = StreamConsumerSeries {
        label: [0u8; MAX_STREAM_LABEL_BYTES],
        label_len: 0,
        used: false,
        delivered: 0,
        acked: 0,
        dead_lettered: 0,
        filtered: 0,
    };

    /// Copies `name`'s (possibly truncated) stored key into the inline label buffer and marks used.
    /// Allocation-free (a fixed-size `copy_from_slice` into the preallocated buffer).
    fn store_label(&mut self, name: &[u8]) {
        let key = stored_key(name);
        let n = key.len().min(MAX_STREAM_LABEL_BYTES);
        if let (Some(dst), Some(src)) = (self.label.get_mut(..n), key.get(..n)) {
            dst.copy_from_slice(src);
        }
        self.label_len = u16::try_from(n).unwrap_or(u16::MAX);
        self.used = true;
    }

    /// The rendered label as a `&str` (the stored bytes are a prefix of a validated graphic-ASCII
    /// stream name, so valid UTF-8; a defensive failure renders empty rather than panicking).
    fn label_str(&self) -> &str {
        let stored = self.label.get(..usize::from(self.label_len)).unwrap_or(&[]);
        core::str::from_utf8(stored).unwrap_or("")
    }
}

/// The per-NAMED-stream CONSUMER metric registry (#600, closing the #681 named-stream metrics
/// follow-up): records DELIVERED / ACKED / DEAD-LETTERED / FILTERED per NAMED stream, as monotonic
/// counters keyed by the stream LABEL, so an operator sees each named stream's consumer activity —
/// the per-stream parity of the counters the default stream already emits globally.
///
/// # BOUNDED CARDINALITY (the #600 crux)
///
/// Adding a per-stream label MUST NOT let an unbounded number of stream names explode the metric
/// series count and OOM the very node the metrics protect. Two nested bounds enforce this:
///
/// - A CONFIGURABLE cap (`cap`, from [`crate::engine::EngineConfig::max_metric_streams`]): the first
///   `cap` distinct streams each get their OWN labelled series; every stream past it folds into ONE
///   `{stream="__other__"}` bucket (its four counts add into the shared overflow ledger), so the
///   total labelled series is `cap + 1` REGARDLESS of how many distinct streams exist. A brand-new
///   over-cap stream bumps `labels_dropped` once (the cardinality-pressure signal), never per record.
/// - A HARD backstop ([`MAX_METRIC_STREAM_SERIES`]): `cap` is CLAMPED to it at construction and the
///   two series arrays are PREALLOCATED at it, so the registry's memory is a fixed compile-time
///   ceiling even if an operator misconfigures a huge `max_metric_streams`. The config can only LOWER
///   the fold threshold, never grow the allocation.
///
/// Like the throughput registry these are pure MONOTONIC COUNTERS (each event adds one), so the
/// over-cap fold is the trivially-idempotent case — an over-cap stream's increments just add into the
/// bounded overflow ledger, whose per-label slots also make `labels_dropped` count each DISTINCT
/// refused stream exactly once (up to the ledger capacity, then a documented coarse fallback). The
/// `{stream="__other__"}` line renders the SUM over that ledger.
///
/// Allocation-free on the steady-state record path (an existing stream resolves O(1) via the
/// label->slot side-index, the #486 pattern); the once-per-new-stream claim records the mapping off
/// the hot path. Never walks the log or the disk. The DEFAULT stream ("") is NEVER recorded here — it
/// keeps its byte-for-byte-unchanged global counters — so a deployment that never names a stream
/// costs nothing and emits no per-stream series.
pub struct StreamConsumerRegistry {
    /// The fixed-capacity primary series array (a boxed slice of exactly [`MAX_METRIC_STREAM_SERIES`]
    /// slots), allocated ONCE at construction. A new stream takes the first free slot until `cap`;
    /// past `cap` it folds into the overflow ledger.
    series: Box<[StreamConsumerSeries]>,
    /// The number of occupied primary slots in `series` (at most `cap`).
    len: usize,
    /// The CONFIGURED cardinality cap: the number of distinct streams that get their own labelled
    /// series before the `__other__` fold begins. Clamped to `[1, MAX_METRIC_STREAM_SERIES]` at
    /// construction (a `0`/over-cap setting resolves to the safe default backstop), so it is always a
    /// valid primary index bound and never exceeds the preallocated array.
    cap: usize,
    /// A label->slot side-index so a record for an existing stream resolves O(1), preallocated at the
    /// hard cap so a claim never resizes it on the hot path. One entry per occupied primary series,
    /// plus one per distinct over-cap stream tracked in the bounded overflow ledger (mapped via
    /// [`OVERFLOW_INDEX_BASE`](StreamConsumerRegistry::OVERFLOW_INDEX_BASE)).
    slot_index: HashMap<Box<[u8]>, usize>,
    /// The BOUNDED overflow fold-ledger (mirrors [`ThroughputRegistry`]'s): up to
    /// [`MAX_METRIC_STREAM_SERIES`] inline entries, one per DISTINCT over-cap stream, so a re-record of
    /// a folded stream adds into ITS slot and `labels_dropped` counts each distinct stream ONCE on its
    /// first fold. Allocated once; part of the fixed memory ceiling, NOT an unbounded per-stream map.
    overflow_ledger: Box<[StreamConsumerSeries]>,
    /// The number of occupied slots in `overflow_ledger` (the count of DISTINCT folded streams).
    overflow_ledger_len: usize,
    /// `ironbus_stream_consumer_labels_dropped_total`: the number of DISTINCT streams refused a
    /// primary series at `cap`. Bumps only on the FIRST fold of a distinct stream, NEVER per record.
    labels_dropped: u64,
}

impl StreamConsumerRegistry {
    /// The `slot_index` value offset that distinguishes an OVERFLOW-LEDGER slot from a primary-series
    /// slot: a stored value `>= OVERFLOW_INDEX_BASE` is `OVERFLOW_INDEX_BASE + ledger_slot`. Sized at
    /// the HARD backstop (not the configured `cap`), so the two index spaces never collide even when
    /// `cap` is lowered by config.
    const OVERFLOW_INDEX_BASE: usize = MAX_METRIC_STREAM_SERIES;

    /// Builds the registry with a configured cardinality cap of `max_metric_streams`. The cap is
    /// CLAMPED into `[1, MAX_METRIC_STREAM_SERIES]`: `0` (or any value at/above the backstop) resolves
    /// to the hard cap, so per-stream labels are always BOUNDED — unlike the `0 = unlimited`
    /// convention of the resource caps, an unbounded metric cardinality is the footgun this exists to
    /// prevent. The two series arrays are preallocated at the hard backstop, so the memory is a fixed
    /// ceiling regardless of the configured cap.
    #[must_use]
    pub fn new(max_metric_streams: usize) -> StreamConsumerRegistry {
        let cap = if max_metric_streams == 0 {
            MAX_METRIC_STREAM_SERIES
        } else {
            max_metric_streams.min(MAX_METRIC_STREAM_SERIES)
        };
        StreamConsumerRegistry {
            series: vec![StreamConsumerSeries::EMPTY; MAX_METRIC_STREAM_SERIES].into_boxed_slice(),
            len: 0,
            cap,
            slot_index: HashMap::with_capacity(MAX_METRIC_STREAM_SERIES + MAX_OVERFLOW_LEDGER),
            overflow_ledger: vec![StreamConsumerSeries::EMPTY; MAX_OVERFLOW_LEDGER]
                .into_boxed_slice(),
            overflow_ledger_len: 0,
            labels_dropped: 0,
        }
    }

    /// Resolves (or claims, or folds) the series for stream `name` and applies `apply` to its counts.
    /// O(1) and allocation-free for an EXISTING stream — a primary series OR an already-folded over-cap
    /// stream. A brand-new stream claims a free primary slot below `cap`, then a bounded
    /// overflow-ledger slot past it (the only allocations, once per distinct stream, off the
    /// steady-state path); `labels_dropped` counts each DISTINCT refused stream ONCE. The closure
    /// receives `&mut StreamConsumerSeries` so it can bump any of the four counters.
    fn record(&mut self, name: &[u8], apply: impl Fn(&mut StreamConsumerSeries)) {
        let key = stored_key(name);
        // An EXISTING stream — a primary series OR an already-folded over-cap stream — resolves O(1).
        if let Some(&idx) = self.slot_index.get(key) {
            if idx >= Self::OVERFLOW_INDEX_BASE {
                if let Some(slot) = self
                    .overflow_ledger
                    .get_mut(idx - Self::OVERFLOW_INDEX_BASE)
                {
                    apply(slot);
                    return;
                }
            } else if let Some(slot) = self.series.get_mut(idx) {
                apply(slot);
                return;
            }
        }
        // A brand-new stream with a free primary slot (below the CONFIGURED cap): claim it and record
        // its key->slot mapping so the next record resolves it in O(1).
        if self.len < self.cap {
            if let Some(slot) = self.series.get_mut(self.len) {
                slot.store_label(name);
                apply(slot);
                self.slot_index.insert(Box::from(key), self.len);
                self.len += 1;
                return;
            }
        }
        // At the configured cap: a brand-new DISTINCT over-cap stream folds into the bounded overflow
        // ledger (counted ONCE), so a re-record of it resolves O(1) above next time.
        if self.overflow_ledger_len < MAX_OVERFLOW_LEDGER {
            if let Some(slot) = self.overflow_ledger.get_mut(self.overflow_ledger_len) {
                slot.store_label(name);
                apply(slot);
                self.slot_index.insert(
                    Box::from(key),
                    Self::OVERFLOW_INDEX_BASE + self.overflow_ledger_len,
                );
                self.overflow_ledger_len += 1;
                self.labels_dropped = self.labels_dropped.saturating_add(1);
                return;
            }
        }
        // Even the bounded ledger is saturated (more distinct over-cap streams than its capacity over
        // the broker's life): count the distinct drop, but do NOT fold its counts (it cannot be tracked
        // without a slot). The `__other__` totals are then a documented LOWER BOUND; `labels_dropped`
        // still flags the pressure. The throughput registry does the same.
        self.labels_dropped = self.labels_dropped.saturating_add(1);
    }

    /// Records one message DELIVERED to stream `name`'s consumers (#600). Allocation-free for an
    /// existing stream.
    pub fn record_delivered(&mut self, name: &[u8]) {
        self.record(name, |s| s.delivered = s.delivered.saturating_add(1));
    }

    /// The consumers of the stream `name` have confirmed `count` messages (#600). Allocation-free for an existing stream.
    pub fn record_acked(&mut self, name: &[u8], count: u64) {
        self.record(name, |s| s.acked = s.acked.saturating_add(count));
    }

    /// Records one poison message DEAD-LETTERED for stream `name` (#600). Allocation-free for an
    /// existing stream.
    pub fn record_dead_lettered(&mut self, name: &[u8]) {
        self.record(name, |s| {
            s.dead_lettered = s.dead_lettered.saturating_add(1);
        });
    }

    /// Records one record FILTERED (per-subject skip) on stream `name` (#600). Allocation-free for an
    /// existing stream.
    pub fn record_filtered(&mut self, name: &[u8]) {
        self.record(name, |s| s.filtered = s.filtered.saturating_add(1));
    }

    /// Invokes `f(label, delivered, acked, dead_lettered, filtered)` for each occupied DISTINCT
    /// primary series. O(number of series), allocation-free; the `__other__` fold is emitted by the
    /// caller via the accessors below.
    pub fn for_each_series<F: FnMut(&str, u64, u64, u64, u64)>(&self, mut f: F) {
        for slot in self.series.iter().take(self.len) {
            if slot.used {
                f(
                    slot.label_str(),
                    slot.delivered,
                    slot.acked,
                    slot.dead_lettered,
                    slot.filtered,
                );
            }
        }
    }

    /// Whether the `__other__` fold is in use (at least one stream refused a primary series at `cap`).
    #[must_use]
    pub fn has_overflow(&self) -> bool {
        self.overflow_ledger_len > 0 || self.labels_dropped > 0
    }

    /// The folded (`{stream="__other__"}`) delivered/acked/dead-lettered/filtered counts: the sum over
    /// the bounded overflow ledger. A documented LOWER BOUND if the ledger ever saturated.
    #[must_use]
    pub fn overflow_counts(&self) -> (u64, u64, u64, u64) {
        self.overflow_ledger
            .iter()
            .take(self.overflow_ledger_len)
            .fold((0u64, 0u64, 0u64, 0u64), |(d, a, dl, f), s| {
                (
                    d.saturating_add(s.delivered),
                    a.saturating_add(s.acked),
                    dl.saturating_add(s.dead_lettered),
                    f.saturating_add(s.filtered),
                )
            })
    }

    /// The count of DISTINCT streams refused a primary series at `cap` (the
    /// `ironbus_stream_consumer_labels_dropped_total` cardinality-pressure signal). Counts each
    /// distinct stream once (on its first fold), never per record.
    #[must_use]
    pub fn labels_dropped(&self) -> u64 {
        self.labels_dropped
    }

    /// The number of occupied distinct primary series (for the cap/overflow tests and operators).
    #[must_use]
    pub fn series_len(&self) -> usize {
        self.len
    }

    /// The CONFIGURED cardinality cap (clamped), for the tests and operators.
    #[must_use]
    pub fn cap(&self) -> usize {
        self.cap
    }
}

/// The per-ack-level (Level 0/1/2) produce counters (#571): a FIXED three-slot array indexed by
/// [`AckLevel::as_u8`], so the cardinality is bounded BY CONSTRUCTION (a closed three-value enum, no
/// overflow fold needed). Each slot is the count of records accepted at that ack level
/// (`c0` no-ack / `c1` server-ack / `c2` server+client-ack). Allocation-free; a plain array bump under
/// the engine lock.
#[derive(Clone, Copy, Default)]
pub struct AckLevelCounters {
    /// Indexed by [`AckLevel::as_u8`] (`0`=`NoAck`, `1`=`ServerAck`, `2`=`ServerAndClientAck`).
    counts: [u64; 3],
}

impl AckLevelCounters {
    /// Records one record accepted at ack level `level`. Allocation-free (a fixed-index array bump).
    pub fn record(&mut self, level: AckLevel) {
        let idx = usize::from(level.as_u8());
        if let Some(slot) = self.counts.get_mut(idx) {
            *slot = slot.saturating_add(1);
        }
    }

    /// The count of records accepted at ack level `level`.
    #[must_use]
    pub fn count(&self, level: AckLevel) -> u64 {
        self.counts
            .get(usize::from(level.as_u8()))
            .copied()
            .unwrap_or(0)
    }
}

/// The owner of the bounded metric registry (#97): the histograms, the counts for each
/// stream, and the self-monitoring series. Constructed once at engine open with the build
/// version and the open-time wall/monotonic instants read from the injected clock seam, so the
/// uptime and start-time series never call a raw `SystemTime::now`/`Instant::now`.
pub struct MetricRegistry {
    /// `ironbus_fsync_duration_seconds`: how long the syncs of new messages took, over the fixed buckets. Each file counts once.
    fsync_duration: FixedHistogram,
    /// `ironbus_produce_ack_duration_seconds` (#570): how long it took from the beginning of a commit until its producers could get
    /// their answers, over the same buckets. Each commit counts once, however many messages and files it had.
    produce_ack_latency: FixedHistogram,
    /// `ironbus_deliver_duration_seconds` (#570): the deliver request-path latency — the engine time
    /// to service one poll that handed out a delivery (the poll scan + lease grant), over the SAME
    /// fixed buckets. A poll that delivered nothing records nothing.
    deliver_latency: FixedHistogram,
    /// `ironbus_consume_duration_seconds` (#570): the consume (ack) request-path latency — the engine
    /// time to service one ack that committed (the lease ack + cursor commit), over
    /// the SAME fixed buckets. A fenced/no-op ack records nothing.
    consume_latency: FixedHistogram,
    /// The per-stream THROUGHPUT registry (#571): records produced per stream, bounded at [`MAX_STREAM_SERIES`] distinct labels with
    /// an `__overflow__` fold.
    throughput: ThroughputRegistry,
    /// The per-NAMED-stream CONSUMER metric registry (#600): delivered/acked/dead-lettered/filtered per
    /// named stream, bounded at the configured `max_metric_streams` cap (clamped to
    /// [`MAX_METRIC_STREAM_SERIES`]) with an `{stream="__other__"}` fold. The DEFAULT stream is never
    /// recorded here (its global counters stay unchanged).
    stream_consumers: StreamConsumerRegistry,
    /// The per-ack-level (0/1/2) produce counters (#571): a fixed three-slot array, bounded by the
    /// closed [`AckLevel`] enum (no overflow fold needed).
    ack_levels: AckLevelCounters,
    /// The build version string (`CARGO_PKG_VERSION`), the `version` label of `ironbus_build_info`.
    /// A `&'static str`, so the self-info series carries no heap allocation.
    build_version: &'static str,
    /// The broker's start time as Unix SECONDS, read ONCE from the clock seam at open. Exposed as
    /// the constant gauge `ironbus_start_time_seconds`.
    start_time_unix_seconds: u64,
    /// The clock-seam monotonic instant (nanoseconds) at open, the origin `ironbus_uptime_seconds`
    /// is measured from. Monotonic-derived (never wall-clock), so uptime never goes backwards on an
    /// NTP step.
    start_monotonic_nanos: u64,
}

impl MetricRegistry {
    /// Builds the registry, capturing the build version and the open-time wall/monotonic instants
    /// from the clock seam. `start_time_unix_seconds` and `start_monotonic_nanos` come from the
    /// caller's [`ironbus_core::clock::Clock`] read, never a raw `now()`.
    ///
    /// `max_metric_streams` is the CONFIGURABLE per-stream consumer-metric cardinality cap (#600),
    /// clamped to [`MAX_METRIC_STREAM_SERIES`] and defaulted from `0`; see [`StreamConsumerRegistry`].
    #[must_use]
    pub fn new(
        build_version: &'static str,
        start_time_unix_seconds: u64,
        start_monotonic_nanos: u64,
        max_metric_streams: usize,
    ) -> MetricRegistry {
        MetricRegistry {
            fsync_duration: FixedHistogram::default(),
            produce_ack_latency: FixedHistogram::default(),
            deliver_latency: FixedHistogram::default(),
            consume_latency: FixedHistogram::default(),
            throughput: ThroughputRegistry::default(),
            stream_consumers: StreamConsumerRegistry::new(max_metric_streams),
            ack_levels: AckLevelCounters::default(),
            build_version,
            start_time_unix_seconds,
            start_monotonic_nanos,
        }
    }

    /// Records that a file was synced for new messages, and that this took `nanos` nanoseconds.
    pub fn observe_fsync_nanos(&mut self, nanos: u64) {
        self.fsync_duration.observe(nanos);
    }

    /// Records that `count` files were synced, and that this took `nanos` nanoseconds for each of them.
    pub fn observe_fsyncs(&mut self, nanos: u64, count: u64) {
        self.fsync_duration.observe_all(nanos, count);
    }

    /// Records one produce->ack request-path latency observation (#570), in nanoseconds.
    /// Allocation-free hot-path call.
    pub fn observe_produce_ack_nanos(&mut self, nanos: u64) {
        self.produce_ack_latency.observe(nanos);
    }

    /// Records one deliver request-path latency observation (#570), in nanoseconds. Allocation-free
    /// hot-path call; called only when a poll actually delivered.
    pub fn observe_deliver_nanos(&mut self, nanos: u64) {
        self.deliver_latency.observe(nanos);
    }

    /// Records one consume (ack) request-path latency observation (#570), in nanoseconds.
    /// Allocation-free hot-path call; called only when an ack actually committed.
    pub fn observe_consume_nanos(&mut self, nanos: u64) {
        self.consume_latency.observe(nanos);
    }

    /// Records one record PRODUCED to stream `name` (#571). Allocation-free for an existing label; a
    /// brand-new stream claims a bounded series slot (or folds into `__overflow__` at the cap).
    pub fn record_stream_produced(&mut self, name: &[u8]) {
        self.throughput.record_produced(name);
    }

    /// Records one message DELIVERED to NAMED stream `name`'s consumers (#600). Allocation-free for an
    /// existing stream; a brand-new stream claims a bounded series slot (or folds into `__other__` at
    /// the configured `max_metric_streams` cap). The DEFAULT stream is never recorded here.
    pub fn record_stream_delivered(&mut self, name: &[u8]) {
        self.stream_consumers.record_delivered(name);
    }

    /// The consumers of the NAMED stream `name` have confirmed `count` messages (#600). Allocation-free for an existing stream.
    pub fn record_stream_acked(&mut self, name: &[u8], count: u64) {
        self.stream_consumers.record_acked(name, count);
    }

    /// Records one poison DEAD-LETTERED for NAMED stream `name` (#600). Allocation-free for an existing
    /// stream.
    pub fn record_stream_dead_lettered(&mut self, name: &[u8]) {
        self.stream_consumers.record_dead_lettered(name);
    }

    /// Records one record FILTERED (per-subject skip) on NAMED stream `name` (#600). Allocation-free
    /// for an existing stream.
    pub fn record_stream_filtered(&mut self, name: &[u8]) {
        self.stream_consumers.record_filtered(name);
    }

    /// Records one record accepted at ack level `level` (#571). Allocation-free (a fixed-index bump).
    pub fn record_ack_level(&mut self, level: AckLevel) {
        self.ack_levels.record(level);
    }

    /// The fsync-duration histogram (`ironbus_fsync_duration_seconds`).
    #[must_use]
    pub fn fsync_duration(&self) -> &FixedHistogram {
        &self.fsync_duration
    }

    /// The produce->ack request-path latency histogram (`ironbus_produce_ack_duration_seconds`, #570).
    #[must_use]
    pub fn produce_ack_latency(&self) -> &FixedHistogram {
        &self.produce_ack_latency
    }

    /// The deliver request-path latency histogram (`ironbus_deliver_duration_seconds`, #570).
    #[must_use]
    pub fn deliver_latency(&self) -> &FixedHistogram {
        &self.deliver_latency
    }

    /// The consume (ack) request-path latency histogram (`ironbus_consume_duration_seconds`, #570).
    #[must_use]
    pub fn consume_latency(&self) -> &FixedHistogram {
        &self.consume_latency
    }

    /// The per-stream throughput registry (#571), for the scrape rendering and the
    /// cap/overflow tests.
    #[must_use]
    pub fn throughput(&self) -> &ThroughputRegistry {
        &self.throughput
    }

    /// The per-NAMED-stream consumer metric registry (#600), for the scrape rendering and the
    /// cap/`__other__` tests.
    #[must_use]
    pub fn stream_consumers(&self) -> &StreamConsumerRegistry {
        &self.stream_consumers
    }

    /// The per-ack-level (0/1/2) produce counters (#571), for the scrape rendering.
    #[must_use]
    pub fn ack_levels(&self) -> &AckLevelCounters {
        &self.ack_levels
    }

    /// The build version string (the `version` label of `ironbus_build_info`).
    #[must_use]
    pub fn build_version(&self) -> &'static str {
        self.build_version
    }

    /// The broker start time as Unix seconds (`ironbus_start_time_seconds`), captured once at open.
    #[must_use]
    pub fn start_time_unix_seconds(&self) -> u64 {
        self.start_time_unix_seconds
    }

    /// The uptime in WHOLE SECONDS derived from the monotonic clock seam: `now_monotonic_nanos`
    /// minus the open-time monotonic origin, in seconds. Monotonic-derived so it never regresses on
    /// a wall-clock step. Pass the engine's current `now_monotonic_nanos` reading (from the clock
    /// seam); this function does no `now()` of its own.
    #[must_use]
    pub fn uptime_seconds(&self, now_monotonic_nanos: u64) -> u64 {
        now_monotonic_nanos.saturating_sub(self.start_monotonic_nanos) / 1_000_000_000
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout, System};

    // -- The allocation-counting global allocator (scoped so it never makes unrelated tests flaky).
    //
    // A `#[global_allocator]` is process-wide, so a naive process-wide counter would be perturbed by
    // every OTHER test thread allocating in parallel. The arming and the count are therefore
    // THREAD-LOCAL: the allocator only counts an allocation made on a thread that armed itself, and
    // each counting test arms only its OWN thread, tightly around the hot-path call. A parallel test
    // on another thread is never counted, so the measurement is deterministic under parallel
    // `cargo test` with no global lock. The allocator is a transparent pass-through to the system
    // allocator otherwise.

    thread_local! {
        static COUNTING_ARMED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static ALLOC_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static KEPT_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static MOST_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Records one allocation against THIS thread's counter, but only while this thread is armed.
    /// `try_with` is used so an allocation during thread-local teardown (when the TLS is already
    /// destroyed) is silently ignored rather than panicking inside the allocator.
    fn note_alloc() {
        if is_armed() {
            let _ = ALLOC_COUNT.try_with(|c| c.set(c.get().saturating_add(1)));
        }
    }

    fn is_armed() -> bool {
        COUNTING_ARMED
            .try_with(std::cell::Cell::get)
            .unwrap_or(false)
    }

    /// Records that `new` bytes take the place of `old` ones, but only while this thread is armed.
    fn note_bytes(old: usize, new: usize) {
        if is_armed() {
            let _ = KEPT_BYTES.try_with(|c| {
                c.set(c.get().wrapping_sub(old).wrapping_add(new));
                // It is less than zero if older memory was freed.
                if isize::try_from(c.get()).is_ok() {
                    let _ = MOST_BYTES.try_with(|most| most.set(most.get().max(c.get())));
                }
            });
        }
    }

    struct CountingAllocator;

    // SAFETY: forwards every call unchanged to the system allocator; it only ADDS a thread-local
    // counter bump when this thread is armed, which does not affect the allocation itself. The
    // returned pointers and layouts are exactly the system allocator's, so the `GlobalAlloc`
    // contract is upheld. This is a test-only allocator (the whole module is `#[cfg(test)]`), so
    // `unsafe_code` is opted in here per the workspace lint policy.
    #[allow(unsafe_code)]
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            note_alloc();
            note_bytes(0, layout.size());
            System.alloc(layout)
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            note_bytes(layout.size(), 0);
            System.dealloc(ptr, layout);
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            note_alloc();
            note_bytes(layout.size(), new_size);
            System.realloc(ptr, layout, new_size)
        }
    }

    #[global_allocator]
    static ALLOCATOR: CountingAllocator = CountingAllocator;

    /// Runs `f` with THIS thread's counter armed and returns the number of allocations it made. The
    /// window is as tight as possible (arm, call, disarm); only this thread's allocations are
    /// counted, so it is robust under parallel `cargo test` without any global lock.
    fn count_allocs<F: FnOnce()>(f: F) -> usize {
        ALLOC_COUNT.with(|c| c.set(0));
        COUNTING_ARMED.with(|c| c.set(true));
        f();
        COUNTING_ARMED.with(|c| c.set(false));
        ALLOC_COUNT.with(std::cell::Cell::get)
    }

    /// What `make` returns, and how many bytes it has allocated for that and not freed again.
    pub(crate) fn bytes_kept<T>(make: impl FnOnce() -> T) -> (T, usize) {
        KEPT_BYTES.with(|c| c.set(0));
        COUNTING_ARMED.with(|c| c.set(true));
        let result = make();
        COUNTING_ARMED.with(|c| c.set(false));
        (result, KEPT_BYTES.with(std::cell::Cell::get))
    }

    /// The most bytes that `run` has allocated and not freed at any moment.
    pub(crate) fn most_bytes(run: impl FnOnce()) -> usize {
        MOST_BYTES.with(|c| c.set(0));
        bytes_kept(run);
        MOST_BYTES.with(std::cell::Cell::get)
    }

    #[test]
    #[allow(clippy::cast_precision_loss)] // exact small integers; the f64 round-trip is lossless here
    fn the_le_labels_match_the_nanosecond_bounds() {
        assert_eq!(
            REGISTRY_BUCKET_LE_SECONDS.len(),
            REGISTRY_BUCKET_BOUNDS_NANOS.len()
        );
        for (le, &nanos) in REGISTRY_BUCKET_LE_SECONDS
            .iter()
            .zip(&REGISTRY_BUCKET_BOUNDS_NANOS)
        {
            let parsed: f64 = le.parse().unwrap();
            let expected = nanos as f64 / 1e9;
            assert!((parsed - expected).abs() < 1e-12, "le {le} != {nanos} ns");
        }
    }

    #[test]
    #[allow(clippy::cast_precision_loss)] // exact small integers; the f64 round-trip is lossless here
    fn the_bucket_set_is_exactly_the_fixed_issue_97_set() {
        // The issue pins the second-valued set exactly; a reorder or an off-by-one bound is caught.
        let expected_seconds = [
            0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0,
        ];
        assert_eq!(REGISTRY_BUCKET_BOUNDS_NANOS.len(), expected_seconds.len());
        for (&nanos, &secs) in REGISTRY_BUCKET_BOUNDS_NANOS.iter().zip(&expected_seconds) {
            let as_secs = nanos as f64 / 1e9;
            assert!((as_secs - secs).abs() < 1e-12, "{nanos} ns != {secs} s");
        }
    }

    #[test]
    fn histogram_places_each_observation_in_its_bucket() {
        let mut h = FixedHistogram::default();
        h.observe(400_000); // <= 0.0005 s -> bucket 0
        h.observe(500_000); // == 0.0005 s -> bucket 0 (le inclusive)
        h.observe(1_500_000); // <= 0.002 s -> bucket 2
        h.observe(9_000_000_000); // > 5 s -> +Inf only
        assert_eq!(h.count(), 4);
        assert_eq!(h.sum_nanos(), 400_000 + 500_000 + 1_500_000 + 9_000_000_000);
        let c = h.cumulative_buckets();
        assert_eq!(c[0], 2, "two at or below 0.0005 s");
        assert_eq!(c[1], 2, "nothing new at 0.001 s");
        assert_eq!(
            c[2], 3,
            "the 0.0015 s observation lands at the 0.002 s bound"
        );
        assert_eq!(
            c[REGISTRY_BUCKET_BOUNDS_NANOS.len() - 1],
            3,
            "the 9 s observation is excluded from the 5 s bucket (only +Inf)"
        );
    }

    /// Several observations of the same time count as if they had come one by one.
    #[test]
    fn a_histogram_can_take_several_observations_at_once() {
        let [mut at_once, mut one_by_one] = [FixedHistogram::default(); 2];
        for (nanos, count) in [(400_000, 3), (3_000_000, 0), (30_000_000, 2), (u64::MAX, 2)] {
            at_once.observe_all(nanos, count);
            for _ in 0..count {
                one_by_one.observe(nanos);
            }
            assert_eq!(format!("{at_once:?}"), format!("{one_by_one:?}"));
        }
        assert_eq!(at_once.count(), 7);
    }

    #[test]
    fn an_over_long_label_is_truncated_not_grown() {
        let mut r = ThroughputRegistry::default();
        let long = "x".repeat(MAX_STREAM_LABEL_BYTES * 2);
        r.record_produced(long.as_bytes());
        let mut label_len = None;
        r.for_each_series(|label, _| label_len = Some(label.len()));
        assert_eq!(label_len, Some(MAX_STREAM_LABEL_BYTES));
    }

    #[test]
    fn uptime_is_monotonic_derived() {
        let reg = MetricRegistry::new("9.9.9", 1_700_000_000, 5_000_000_000, 0);
        // 8 s after the open-time monotonic origin (5 s).
        assert_eq!(reg.uptime_seconds(13_000_000_000), 8);
        // A monotonic reading before the origin (cannot happen for a real clock) saturates to 0.
        assert_eq!(reg.uptime_seconds(1_000_000_000), 0);
        assert_eq!(reg.start_time_unix_seconds(), 1_700_000_000);
        assert_eq!(reg.build_version(), "9.9.9");
    }

    /// `docs/METRICS.md` and `docs/RAM_BUDGET.md` have the numbers.
    #[test]
    fn the_registry_takes_the_same_memory_however_many_streams_there_are() {
        let with_streams = |count: usize| {
            let (registry, bytes) = bytes_kept(|| {
                let mut registry = MetricRegistry::new("0.0.0", 0, 0, 0);
                for number in 0..count {
                    // No longer name is kept.
                    let name = format!("{number:0>MAX_STREAM_LABEL_BYTES$}");
                    registry.record_stream_produced(name.as_bytes());
                    registry.record_stream_delivered(name.as_bytes());
                }
                registry
            });
            assert_eq!(registry.throughput().series_len(), count.min(1024));
            bytes + core::mem::size_of::<MetricRegistry>()
        };
        let (at_first, most) = (with_streams(0), with_streams(2048));
        assert!(at_first < 600 * 1024, "{at_first}");
        assert!(most < 850 * 1024, "{most}");
        assert_eq!(with_streams(10_000), most);
    }

    #[test]
    fn the_append_hot_path_does_not_allocate() {
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        let allocs = count_allocs(|| {
            for _ in 0..1000u64 {
                reg.observe_fsync_nanos(123_456);
                reg.observe_produce_ack_nanos(7_890);
            }
        });
        assert_eq!(allocs, 0, "the append hot path allocated {allocs} times");
    }

    #[test]
    fn the_throughput_and_ack_level_record_paths_are_allocation_free() {
        // #571: the per-stream produce counters and the per-ack-level counters
        // must be allocation-free on the STEADY-STATE hot path (an existing label), so leaving them on
        // is affordable on the edge box. Pre-touch the labels OUTSIDE
        // the counted window (claiming a series slot copies the label into the preallocated array).
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        reg.record_stream_produced(b""); // the default stream
        let allocs = count_allocs(|| {
            for _ in 0..1000u64 {
                reg.record_stream_produced(b"");
                reg.record_ack_level(AckLevel::NoAck);
                reg.record_ack_level(AckLevel::ServerAck);
                reg.record_ack_level(AckLevel::ServerAndClientAck);
            }
        });
        assert_eq!(
            allocs, 0,
            "the throughput/ack-level record path allocated {allocs} times"
        );
        // The counts landed where expected (1 pre-touch + 1000 in-window).
        let tp = reg.throughput();
        tp.for_each_series(|label, produced| assert_eq!((label, produced), ("", 1001)));
        assert_eq!(tp.series_len(), 1);
        assert_eq!(reg.ack_levels().count(AckLevel::NoAck), 1000);
        assert_eq!(reg.ack_levels().count(AckLevel::ServerAck), 1000);
        assert_eq!(reg.ack_levels().count(AckLevel::ServerAndClientAck), 1000);
    }

    #[test]
    fn the_throughput_registry_caps_cardinality_and_folds_overflow() {
        // #571: past MAX_STREAM_SERIES distinct labels, a new label is REFUSED its own series and its
        // counts FOLD into `__overflow__`, bounding the series memory (the cardinality firewall the
        // registry enforces). `labels_dropped` counts each DISTINCT refused label once.
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        // Fill exactly to the cap with distinct stream labels, each produced once.
        for i in 0..MAX_STREAM_SERIES {
            reg.record_stream_produced(format!("stream-{i}").as_bytes());
        }
        let tp = reg.throughput();
        assert_eq!(tp.series_len(), MAX_STREAM_SERIES);
        assert!(!tp.has_overflow(), "at the cap exactly, no overflow yet");
        assert_eq!(tp.labels_dropped(), 0);
        // Two MORE distinct over-cap labels, each produced twice: both fold, and the fold sums their
        // counts (a pure monotonic add is trivially idempotent — no floor to reconcile).
        reg.record_stream_produced(b"over-a");
        reg.record_stream_produced(b"over-a");
        reg.record_stream_produced(b"over-b");
        reg.record_stream_produced(b"over-b");
        let tp = reg.throughput();
        assert!(tp.has_overflow());
        assert_eq!(
            tp.overflow_produced(),
            4,
            "both over-cap labels' produces fold into __overflow__"
        );
        assert_eq!(
            tp.labels_dropped(),
            2,
            "each DISTINCT refused label is counted once, never per record"
        );
        assert_eq!(
            tp.series_len(),
            MAX_STREAM_SERIES,
            "the series array never grows past the cap"
        );
    }

    #[test]
    fn the_throughput_overflow_label_is_invisible_until_a_label_is_dropped() {
        // #571: a healthy broker (under the cap) emits NO `__overflow__` throughput series, so the
        // overflow line only appears once cardinality pressure forced a fold.
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        reg.record_stream_produced(b"orders");
        assert!(!reg.throughput().has_overflow());
    }

    #[test]
    fn the_stream_consumer_registry_records_the_four_counts_per_named_stream() {
        // #600: each NAMED stream gets its own delivered/acked/dead-lettered/filtered counts, keyed by
        // stream label, mirroring what the default stream emits globally. Two streams are independent.
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        reg.record_stream_delivered(b"orders");
        reg.record_stream_delivered(b"orders");
        reg.record_stream_acked(b"orders", 1);
        reg.record_stream_filtered(b"orders");
        reg.record_stream_dead_lettered(b"orders");
        reg.record_stream_delivered(b"billing");
        reg.record_stream_acked(b"billing", 2);
        let mut seen: std::collections::BTreeMap<String, (u64, u64, u64, u64)> =
            std::collections::BTreeMap::new();
        reg.stream_consumers().for_each_series(
            |label, delivered, acked, dead_lettered, filtered| {
                seen.insert(
                    label.to_string(),
                    (delivered, acked, dead_lettered, filtered),
                );
            },
        );
        assert_eq!(seen.get("orders"), Some(&(2, 1, 1, 1)));
        assert_eq!(seen.get("billing"), Some(&(1, 2, 0, 0)));
        assert_eq!(reg.stream_consumers().series_len(), 2);
        assert!(!reg.stream_consumers().has_overflow());
        assert_eq!(reg.stream_consumers().labels_dropped(), 0);
    }

    #[test]
    fn the_stream_consumer_cardinality_is_bounded_by_the_configured_cap_and_folds_into_other() {
        // #600 CRUX: with a CONFIGURED cap of 3, the first 3 distinct streams get their own labelled
        // series and every stream past the cap folds into ONE `__other__` bucket, so the total labelled
        // series stays `cap + 1` REGARDLESS of how many distinct streams exist. `labels_dropped` counts
        // each DISTINCT refused stream once (never per record). This is the bound that stops a per-
        // stream label from exploding the series count and OOMing the node.
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 3);
        assert_eq!(
            reg.stream_consumers().cap(),
            3,
            "the configured cap is honored"
        );
        // The 3 in-cap streams each get their own series.
        for s in ["a", "b", "c"] {
            reg.record_stream_delivered(s.as_bytes());
        }
        assert_eq!(reg.stream_consumers().series_len(), 3);
        assert!(
            !reg.stream_consumers().has_overflow(),
            "at the cap exactly, no fold yet"
        );
        // 200 MORE distinct over-cap streams, each delivered+acked twice: all fold into __other__.
        for i in 0..200 {
            let name = format!("over-{i}");
            reg.record_stream_delivered(name.as_bytes());
            reg.record_stream_delivered(name.as_bytes());
            reg.record_stream_acked(name.as_bytes(), 2);
        }
        let sc = reg.stream_consumers();
        assert_eq!(
            sc.series_len(),
            3,
            "the labelled series array NEVER grows past the configured cap, whatever the stream count"
        );
        assert!(sc.has_overflow());
        assert_eq!(
            sc.labels_dropped(),
            200,
            "each DISTINCT over-cap stream is counted once, never per record"
        );
        let (delivered, acked, dead_lettered, filtered) = sc.overflow_counts();
        assert_eq!(
            delivered, 400,
            "200 streams x 2 deliveries fold into __other__"
        );
        assert_eq!(acked, 400, "200 streams x 2 acks fold into __other__");
        assert_eq!(dead_lettered, 0);
        assert_eq!(filtered, 0);
    }

    #[test]
    fn the_stream_consumer_other_bucket_is_invisible_until_a_stream_is_dropped() {
        // #600: under the cap, NO `__other__` bucket is emitted, so a healthy broker's exposition only
        // grows the fold line once cardinality pressure forced it.
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 2);
        reg.record_stream_delivered(b"a");
        reg.record_stream_delivered(b"b");
        assert!(!reg.stream_consumers().has_overflow());
        reg.record_stream_delivered(b"c"); // third distinct stream, cap is 2
        assert!(reg.stream_consumers().has_overflow());
    }

    #[test]
    fn the_configured_stream_metric_cap_is_clamped_to_the_hard_backstop() {
        // #600: `0` resolves to the hard backstop (never 0-series or unlimited), and an over-backstop
        // value is clamped down, so the preallocated arrays — and thus the memory — are ALWAYS bounded
        // by MAX_METRIC_STREAM_SERIES regardless of what an operator configures.
        assert_eq!(
            StreamConsumerRegistry::new(0).cap(),
            MAX_METRIC_STREAM_SERIES
        );
        assert_eq!(
            StreamConsumerRegistry::new(usize::MAX).cap(),
            MAX_METRIC_STREAM_SERIES,
            "a misconfigured huge cap is clamped to the hard backstop"
        );
        assert_eq!(StreamConsumerRegistry::new(10).cap(), 10);
    }

    #[test]
    fn the_stream_consumer_record_path_is_allocation_free_for_existing_streams() {
        // #600: after each distinct stream's first record (which claims a slot), the steady-state record
        // path is allocation-free (an O(1) side-index lookup + a borrowed count bump), so leaving the
        // per-stream consumer metrics on is affordable on the edge box, exactly like the throughput one.
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        for s in ["orders", "billing", "audit"] {
            reg.record_stream_delivered(s.as_bytes()); // first touch claims the slot (may allocate)
        }
        let allocs = count_allocs(|| {
            for _ in 0..1000u64 {
                reg.record_stream_delivered(b"orders");
                reg.record_stream_acked(b"billing", 1);
                reg.record_stream_filtered(b"audit");
                reg.record_stream_dead_lettered(b"orders");
            }
        });
        assert_eq!(
            allocs, 0,
            "the steady-state per-stream consumer record path allocated {allocs} times"
        );
    }

    #[test]
    fn the_request_path_latency_histograms_observe_and_are_allocation_free() {
        // #570: the produce->ack / deliver / consume request-path histograms record into the SAME
        // fixed bucket set, and their observe is allocation-free just like fsync/append (so leaving
        // the request-path latency metrics on is affordable on the edge box).
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        let allocs = count_allocs(|| {
            for _ in 0..1000u64 {
                reg.observe_produce_ack_nanos(250_000); // <= 0.0005 s bucket 0
                reg.observe_deliver_nanos(1_500_000); // <= 0.002 s bucket 2
                reg.observe_consume_nanos(9_000_000_000); // > 5 s -> +Inf only
            }
        });
        assert_eq!(
            allocs, 0,
            "the latency observe path allocated {allocs} times"
        );
        assert_eq!(reg.produce_ack_latency().count(), 1000);
        assert_eq!(reg.deliver_latency().count(), 1000);
        assert_eq!(reg.consume_latency().count(), 1000);
        // Each landed in its expected cumulative bucket.
        assert_eq!(reg.produce_ack_latency().cumulative_buckets()[0], 1000);
        assert_eq!(reg.deliver_latency().cumulative_buckets()[2], 1000);
        assert_eq!(
            reg.consume_latency().cumulative_buckets()[REGISTRY_BUCKET_BOUNDS_NANOS.len() - 1],
            0,
            "a > 5 s observation is only in +Inf, not the 5 s bucket"
        );
    }

    #[test]
    fn the_scrape_walk_does_not_allocate() {
        // A scrape walks the bounded series set and reads the histograms; the WALK itself (the
        // for_each_series visit plus the cumulative-bucket reads) must allocate nothing. (The
        // string formatting the real /metrics body does is a separate, already-bounded concern; this
        // pins that the registry's read side is allocation-free.)
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        for i in 0..500u64 {
            reg.record_stream_produced(format!("s{i}").as_bytes());
            reg.record_stream_delivered(format!("s{i}").as_bytes());
        }
        let allocs = count_allocs(|| {
            let mut total = 0u64;
            reg.throughput()
                .for_each_series(|_, produced| total = total.saturating_add(produced));
            reg.stream_consumers()
                .for_each_series(|_, delivered, _, _, _| total = total.saturating_add(delivered));
            let _ = reg.fsync_duration().cumulative_buckets();
            let _ = reg.produce_ack_latency().cumulative_buckets();
            let _ = reg.throughput().overflow_produced();
            let _ = reg.stream_consumers().overflow_counts();
            let _ = reg.uptime_seconds(1_000_000_000);
            // Defeat any dead-code elision of the walk.
            assert_eq!(total, 1000);
        });
        assert_eq!(allocs, 0, "the scrape walk allocated {allocs} times");
    }
}
