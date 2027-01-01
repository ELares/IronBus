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
use std::sync::Arc;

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

/// So many streams have counts of their own at most. Otherwise, the metrics of a broker with very many streams could take all of its
/// memory (#97).
pub const MAX_STREAM_SERIES: usize = 1024;

/// So many more streams are known by name, although they share their counts. That is why a stream only counts once in
/// `*_labels_dropped_total`, however many messages it has. Those after them do not count there.
pub const MAX_KNOWN_OTHERS: usize = 1024;

/// The name in `ironbus_stream_produced_total` for all streams that have no count of their own there (#571).
pub const OVERFLOW_THROUGHPUT_LABEL: &str = "__overflow__";

/// The name in `ironbus_stream_delivered_total` and the like for all streams that have no counts of their own there (#600). It is not
/// the same one, because these can have a lower limit ([`crate::engine::EngineConfig::max_metric_streams`]).
pub const OTHER_STREAM_LABEL: &str = "__other__";

/// Counts something for each stream. The first ones have counts of their own, and all others share theirs.
#[derive(Debug)]
pub struct PerStream<C> {
    /// The streams that have counts of their own, in the order in which they came.
    own: Vec<(Arc<[u8]>, C)>,
    /// So many streams can have counts of their own.
    most: usize,
    /// What all other streams have together.
    others: C,
    /// How many others there are, as far as they are known by name.
    other_streams: usize,
    /// Where the counts of each stream are in `own`. `None` for one of the others.
    places: HashMap<Arc<[u8]>, Option<usize>>,
}

impl<C: Default> PerStream<C> {
    /// At most `most` streams have counts of their own, and never more than [`MAX_STREAM_SERIES`]. With `0`, it is that many.
    fn new(most: usize) -> PerStream<C> {
        let most = if most == 0 { MAX_STREAM_SERIES } else { most };
        PerStream {
            own: Vec::new(),
            most: most.min(MAX_STREAM_SERIES),
            others: C::default(),
            other_streams: 0,
            places: HashMap::new(),
        }
    }

    /// The counts for the stream `name`. This only allocates if the stream is new.
    fn of(&mut self, name: &[u8]) -> &mut C {
        let place = match self.places.get(name) {
            Some(place) => *place,
            None => self.add(name),
        };
        match place.and_then(|place| self.own.get_mut(place)) {
            Some((_, counts)) => counts,
            None => &mut self.others,
        }
    }

    /// Finds a place for a stream that is not known yet.
    fn add(&mut self, name: &[u8]) -> Option<usize> {
        let place = Some(self.own.len()).filter(|place| *place < self.most);
        if place.is_none() {
            if self.other_streams == MAX_KNOWN_OTHERS {
                return None;
            }
            self.other_streams += 1;
        }
        let name: Arc<[u8]> = Arc::from(name);
        if place.is_some() {
            self.own.push((Arc::clone(&name), C::default()));
        }
        self.places.insert(name, place);
        place
    }

    /// The streams that have counts of their own, in the order in which they came.
    pub fn own(&self) -> impl Iterator<Item = (&str, &C)> {
        // A name consists of ASCII characters.
        let name = |name| core::str::from_utf8(name).unwrap_or_default();
        self.own.iter().map(move |(of, counts)| (name(of), counts))
    }

    /// What all other streams have together. `None` if there are none.
    #[must_use]
    pub fn others(&self) -> Option<&C> {
        (self.other_streams > 0).then_some(&self.others)
    }

    /// How many streams have no counts of their own. Only [`MAX_KNOWN_OTHERS`] are counted.
    #[must_use]
    pub fn other_streams(&self) -> usize {
        self.other_streams
    }
}

/// What has happened to the messages of a named stream on their way to its consumers (#600).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConsumerCounts {
    /// How many were handed out. One that is handed out again counts again.
    pub delivered: u64,
    /// How many were confirmed.
    pub acked: u64,
    /// How many have become dead letters.
    pub dead_lettered: u64,
    /// How many the filter of a consumer has left out.
    pub filtered: u64,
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
    /// How many messages were published to each stream (#571).
    throughput: PerStream<u64>,
    /// What the consumers of each named stream have got and done (#600). For the default stream, only the counters of the whole broker
    /// say that.
    stream_consumers: PerStream<ConsumerCounts>,
    /// The per-ack-level (0/1/2) produce counters (#571): a fixed three-slot array, bounded by the
    /// closed [`AckLevel`] enum (no overflow fold needed).
    ack_levels: AckLevelCounters,
    /// The version of the program ([`crate::version`]), the `version` label of `ironbus_build_info`.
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
    /// At most `max_metric_streams` named streams have counts of their own for their consumers (#600). `0` stands for
    /// [`MAX_STREAM_SERIES`], and it is never more than that.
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
            throughput: PerStream::new(MAX_STREAM_SERIES),
            stream_consumers: PerStream::new(max_metric_streams),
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

    /// A message was published to the stream `name` (#571).
    pub fn record_stream_produced(&mut self, name: &[u8]) {
        *self.throughput.of(name) += 1;
    }

    /// A message of the named stream `name` was handed out to a consumer (#600).
    pub fn record_stream_delivered(&mut self, name: &[u8]) {
        self.stream_consumers.of(name).delivered += 1;
    }

    /// The consumers of the named stream `name` have confirmed `count` messages (#600).
    pub fn record_stream_acked(&mut self, name: &[u8], count: u64) {
        self.stream_consumers.of(name).acked += count;
    }

    /// A message of the named stream `name` has become a dead letter (#600).
    pub fn record_stream_dead_lettered(&mut self, name: &[u8]) {
        self.stream_consumers.of(name).dead_lettered += 1;
    }

    /// The filter of a consumer has left out a message of the named stream `name` (#600).
    pub fn record_stream_filtered(&mut self, name: &[u8]) {
        self.stream_consumers.of(name).filtered += 1;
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

    /// How many messages were published to each stream (#571).
    #[must_use]
    pub fn throughput(&self) -> &PerStream<u64> {
        &self.throughput
    }

    /// What the consumers of each named stream have got and done (#600).
    #[must_use]
    pub fn stream_consumers(&self) -> &PerStream<ConsumerCounts> {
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

    /// The streams that have counts of their own.
    fn own<C: Copy + Default>(streams: &PerStream<C>) -> Vec<(&str, C)> {
        let own = streams.own();
        own.map(|(name, counts)| (name, *counts)).collect()
    }

    /// The first streams have counts of their own, and all others share theirs (#571, #600).
    #[test]
    fn only_so_many_streams_have_counts_of_their_own() {
        let mut streams = PerStream::<u64>::new(3);
        for name in ["", "a", "b", "a"] {
            *streams.of(name.as_bytes()) += 1;
        }
        assert_eq!(own(&streams), [("", 1), ("a", 2), ("b", 1)]);
        assert_eq!((streams.others(), streams.other_streams()), (None, 0));

        for name in ["c", "d", "c", "a"] {
            *streams.of(name.as_bytes()) += 1;
        }
        assert_eq!(own(&streams), [("", 1), ("a", 3), ("b", 1)]);
        assert_eq!((streams.others(), streams.other_streams()), (Some(&3), 2));
    }

    /// Of the others, only so many are known by name. But none of their messages is missing.
    #[test]
    fn very_many_streams_share_their_counts() {
        let mut streams = PerStream::<u64>::new(0);
        for number in 0..5000 {
            for _ in 0..2 {
                *streams.of(format!("{number}").as_bytes()) += 1;
            }
        }
        let own = own(&streams);
        assert_eq!(own.len(), MAX_STREAM_SERIES);
        assert!(own.iter().all(|(_, count)| *count == 2));
        assert_eq!(streams.others(), Some(&(2 * (5000 - 1024))));
        assert_eq!(streams.other_streams(), MAX_KNOWN_OTHERS);
    }

    #[test]
    fn a_setting_can_only_lower_the_number_of_streams() {
        for (setting, most) in [(0, 1024), (1, 1), (1023, 1023), (usize::MAX, 1024)] {
            assert_eq!(PerStream::<u64>::new(setting).most, most);
        }
    }

    /// The name of a stream can have 127 bytes.
    #[test]
    fn streams_with_long_names_are_counted_apart() {
        let names = ["1", "2"].map(|end| "n".repeat(126) + end);
        let mut streams = PerStream::<u64>::new(0);
        for name in [&names[0], &names[1], &names[1]] {
            *streams.of(name.as_bytes()) += 1;
        }
        assert_eq!(own(&streams), [(&*names[0], 1), (&*names[1], 2)]);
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
    fn the_registry_only_takes_so_much_memory_however_many_streams_there_are() {
        let with_streams = |count: usize, name_len: usize| {
            let (registry, bytes) = bytes_kept(|| {
                let mut registry = MetricRegistry::new("0.0.0", 0, 0, 0);
                for number in 0..count {
                    let name = format!("{number:0>name_len$}");
                    registry.record_stream_produced(name.as_bytes());
                    registry.record_stream_delivered(name.as_bytes());
                }
                registry
            });
            assert_eq!(registry.throughput().own().count(), count.min(1024));
            bytes + core::mem::size_of::<MetricRegistry>()
        };
        // No name is longer.
        let (few, usual, most) = (
            with_streams(20, 20),
            with_streams(1024, 20),
            with_streams(2048, 127),
        );
        assert!(few < 8 * 1024, "{few}");
        assert!(usual < 300 * 1024, "{usual}");
        assert!(most < 920 * 1024, "{most}");
        assert_eq!(with_streams(10_000, 127), most);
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
        // is affordable on the edge box. Only a new stream allocates, and that is before this counts.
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
        assert_eq!(own(reg.throughput()), [("", 1001)]);
        assert_eq!(reg.ack_levels().count(AckLevel::NoAck), 1000);
        assert_eq!(reg.ack_levels().count(AckLevel::ServerAck), 1000);
        assert_eq!(reg.ack_levels().count(AckLevel::ServerAndClientAck), 1000);
    }

    /// What the consumers of a named stream do counts for that stream alone (#600).
    #[test]
    fn each_named_stream_has_counts_for_its_consumers() {
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 1);
        reg.record_stream_delivered(b"orders");
        reg.record_stream_delivered(b"orders");
        reg.record_stream_acked(b"orders", 1);
        for _ in 0..3 {
            reg.record_stream_filtered(b"orders");
        }
        for _ in 0..4 {
            reg.record_stream_dead_lettered(b"orders");
        }
        reg.record_stream_acked(b"billing", 5);
        reg.record_stream_produced(b"");
        let orders = ConsumerCounts {
            delivered: 2,
            acked: 1,
            dead_lettered: 4,
            filtered: 3,
        };
        // The setting is only for these, not for the published messages.
        reg.record_stream_produced(b"billing");
        assert_eq!(own(reg.stream_consumers()), [("orders", orders)]);
        let others = reg.stream_consumers().others().unwrap();
        assert_eq!((others.delivered, others.acked), (0, 5));
        assert_eq!(own(reg.throughput()), [("", 1), ("billing", 1)]);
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
        // streams plus the cumulative-bucket reads) must allocate nothing. (The
        // string formatting the real /metrics body does is a separate, already-bounded concern; this
        // pins that the registry's read side is allocation-free.)
        let mut reg = MetricRegistry::new("0.0.0", 0, 0, 0);
        for i in 0..500u64 {
            reg.record_stream_produced(format!("s{i}").as_bytes());
            reg.record_stream_delivered(format!("s{i}").as_bytes());
        }
        let allocs = count_allocs(|| {
            let produced: u64 = reg.throughput().own().map(|(_, count)| *count).sum();
            let consumers = reg.stream_consumers().own();
            let delivered: u64 = consumers.map(|(_, counts)| counts.delivered).sum();
            let total = produced + delivered;
            let _ = reg.fsync_duration().cumulative_buckets();
            let _ = reg.produce_ack_latency().cumulative_buckets();
            let _ = reg.throughput().others();
            let _ = reg.stream_consumers().others();
            let _ = reg.uptime_seconds(1_000_000_000);
            // Defeat any dead-code elision of the walk.
            assert_eq!(total, 1000);
        });
        assert_eq!(allocs, 0, "the scrape walk allocated {allocs} times");
    }
}
