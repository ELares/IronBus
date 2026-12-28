// SPDX-License-Identifier: MIT OR Apache-2.0
//! Messages that go bad on the disk. Nobody can receive them any more. A consumer group is moved past them,
//! and its consumer is told which ones it misses. Every other message still arrives, whichever way it is
//! consumed, and also after a restart that gives the damaged ones up.

use std::collections::{BTreeMap, BTreeSet};

use ironbus_core::clock::ManualClock;
use ironbus_core::codec;
use ironbus_core::delivery::DeliveryConfig;
use ironbus_core::keyshared::{KeyOrdering, MemberId};
use ironbus_core::lease::{LeaseConfig, LeaseToken};
use ironbus_core::partition::{partition_for_key, PartitionCount};
use ironbus_core::segment::{KeyInfo, SegmentHeader};
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_server::engine::{
    AckResult, DamageGap, DiskFullPolicy, DurabilityLevel, Engine, EngineConfig, EngineError, Poll,
    StreamGap, Subscription, Window,
};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, DamagedSegments, LogConfig};
use ironbus_storage::segment::StorageError;
use ironbus_storage::shared_wal::StorageMode;
use ironbus_storage::sim::SplitMix64;

/// How long a consumer may hold a message.
const VISIBILITY_NANOS: u64 = 1_000;
/// The stream and the group that the tests use where they need a name.
const STREAM: &str = "orders";
const GROUP: &str = "workers";
/// The lanes of a priority stream have offsets of their own, with the lane in the highest byte. These
/// tests do the same with partitions.
const LANE_SHIFT: u32 = 56;

/// The ways to consume messages one by one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    Default,
    DefaultByKey,
    DefaultFiltered,
    Named,
    NamedByKey,
    NamedFiltered,
    Shared,
    SharedByKey,
    Partition,
    Priority,
}

const ROUTES: [Route; 10] = [
    Route::Default,
    Route::DefaultByKey,
    Route::DefaultFiltered,
    Route::Named,
    Route::NamedByKey,
    Route::NamedFiltered,
    Route::Shared,
    Route::SharedByKey,
    Route::Partition,
    Route::Priority,
];

fn config(storage_mode: StorageMode) -> EngineConfig {
    EngineConfig {
        min_splice_bytes: 0,
        consume_longpoll_ms: 0,
        storage_mode,
        log: LogConfig {
            max_segment_bytes: 600,
            max_total_bytes: 0,
            ..LogConfig::default()
        },
        lease: LeaseConfig {
            visibility_nanos: VISIBILITY_NANOS,
            hard_cap_nanos: u64::MAX,
        },
        delivery: DeliveryConfig::new(1_000, false, vec![]).unwrap(),
        max_in_flight: 16,
        consumer_credit: 64,
        consumer_credit_bytes: 0,
        checkpoint_interval: 1024,
        max_acked_ahead_runs: 1024,
        max_retained_bytes: 0,
        max_age_ms: 0,
        max_messages: 0,
        disk_full_policy: DiskFullPolicy::DropNew,
        max_groups: 1024,
        max_streams: 0,
        max_open_streams: 0,
        max_metric_streams: 1024,
        group_idle_evict_ms: 0,
        ram_ceiling_bytes: 0,
        dedup: ironbus_core::dedup::DedupConfig::default(),
        durability_level: DurabilityLevel::Sync,
        flush_interval_ms: 0,
        flush_max_bytes: 0,
        codel_target_ms: 0,
        codel_interval_ms: 0,
        retry_budget_ratio_per_million: 0,
        retry_budget_window_ms: 0,
        fire_and_forget_msg_rate: 0,
        fire_and_forget_byte_rate: 0,
        fire_and_forget_refill_ms: 0,
        egress_limit: 0,
        wal_fsync_headroom_bytes: 0,
        sync_max_dirty_bytes: 0,
        compression: ironbus_core::compress::Codec::None,
        default_message_ttl_ms: 0,
        max_delay_ms: 0,
        dead_letter_exchange: None,
        dead_letter_expired: false,
    }
}

fn payload(number: u64) -> Vec<u8> {
    let mut payload = format!("message {number};").into_bytes();
    payload.resize(
        payload.len() + usize::try_from(number * 7 % 60).unwrap(),
        b'.',
    );
    payload
}

fn key(number: u64) -> [u8; 1] {
    [b'a' + u8::try_from(number * number % 5).unwrap()]
}

/// Which of two partitions the message goes to.
fn partition_of(number: u64) -> u32 {
    partition_for_key(&key(number), PartitionCount::new(2).unwrap()).get()
}

fn message<'a>(number: u64, key: &'a [u8], payload: &'a [u8]) -> Append<'a> {
    Append {
        timestamp_ms: number,
        flags: RecordFlags::EMPTY,
        key,
        headers: b"",
        payload,
    }
}

/// Whether the filter of the filtered routes lets a message through.
fn wanted(number: u64) -> bool {
    number * number % 7 < 4
}

/// The files with messages, wherever they are on the disk, and whether the broker is done with writing them.
fn segments(disk: &InMemoryFs) -> Vec<(<InMemoryFs as Filesystem>::File, bool)> {
    let mut found = Vec::new();
    let mut names = disk.list().unwrap();
    names.retain(|name| name.starts_with("seg-"));
    for name in &names {
        found.push((disk.open(name).unwrap(), Some(name) != names.last()));
    }
    for name in disk.list_subdirs().unwrap() {
        found.extend(segments(&disk.subdir(&name).unwrap()));
    }
    found
}

/// The file that holds `text`, the place of `text` in it, and whether the broker is done with writing it.
fn find(disk: &InMemoryFs, text: &[u8]) -> (<InMemoryFs as Filesystem>::File, usize, bool) {
    for (file, finished) in segments(disk) {
        let bytes = file.snapshot();
        if let Some(start) = bytes.windows(text.len()).position(|part| part == text) {
            return (file, start, finished);
        }
    }
    panic!("{:?} is not on the disk", String::from_utf8_lossy(text));
}

/// Flips a bit of the byte that lies `at` bytes behind the start of `text` on the disk.
fn flip(disk: &InMemoryFs, text: &[u8], at: i64, bit: u64) {
    let (file, start, _) = find(disk, text);
    let at = u64::try_from(i64::try_from(start).unwrap() + at).unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, at).unwrap();
    file.write_all_at(&[byte[0] ^ (1 << bit)], at).unwrap();
}

/// What became of a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Waiting,
    Acked,
    /// The group's filter does not let it through.
    Filtered,
    /// The consumer was told that it is lost.
    Lost,
}

/// A broker, its disk, and the messages of the stream under test.
struct Broker<F: Filesystem> {
    engine: Engine<F, ManualClock>,
    disk: InMemoryFs,
    route: Route,
    now: u64,
    /// By offset: which message it is and what became of it.
    messages: BTreeMap<u64, (u64, Fate)>,
    damaged: BTreeSet<u64>,
    /// Which messages have no key.
    is_keyless: fn(u64) -> bool,
}

impl Broker<InMemoryFs> {
    fn new(route: Route) -> Broker<InMemoryFs> {
        let disk = InMemoryFs::new();
        Broker::on(disk.clone(), disk, route)
    }
}

impl<F: Filesystem + Clone> Broker<F> {
    fn on(fs: F, disk: InMemoryFs, route: Route) -> Broker<F> {
        Broker::open(fs, disk, route, DamagedSegments::Refuse).unwrap()
    }

    fn open(
        fs: F,
        disk: InMemoryFs,
        route: Route,
        damaged_segments: DamagedSegments,
    ) -> Result<Broker<F>, EngineError> {
        let mode = match route {
            Route::Shared | Route::SharedByKey => StorageMode::SharedWal,
            _ => StorageMode::PerStreamLogs,
        };
        let mut config = config(mode);
        config.log.damaged_segments = damaged_segments;
        let mut engine = Engine::open(fs, ManualClock::new(), config)?;
        let by_key = KeyOrdering::KeyShared;
        let members = (0..3).map(MemberId::new);
        match route {
            Route::Default => {}
            Route::DefaultByKey => {
                engine
                    .set_key_ordering_in_stream("", GROUP, by_key)
                    .unwrap();
                for member in members {
                    engine.join_member_in_stream("", GROUP, member);
                }
            }
            Route::DefaultFiltered => {
                engine
                    .set_subject_filter_in_stream("", GROUP, Some("keep.*"))
                    .unwrap();
            }
            Route::Named | Route::Shared => {
                engine.declare_stream(STREAM)?;
            }
            Route::NamedByKey | Route::SharedByKey => {
                engine.declare_stream(STREAM)?;
                engine
                    .set_key_ordering_in_stream(STREAM, GROUP, by_key)
                    .unwrap();
                for member in members {
                    engine.join_member_in_stream(STREAM, GROUP, member);
                }
            }
            Route::NamedFiltered => {
                engine.declare_stream(STREAM)?;
                engine
                    .set_subject_filter_in_stream(STREAM, GROUP, Some("keep.*"))
                    .unwrap();
            }
            Route::Partition => {
                engine.declare_partitioned_stream(STREAM, 2)?;
            }
            Route::Priority => {
                engine.declare_priority_stream(STREAM, 2)?;
            }
        }
        Ok(Broker {
            engine,
            disk,
            route,
            now: 0,
            messages: BTreeMap::new(),
            is_keyless: |_| false,
            damaged: BTreeSet::new(),
        })
    }

    fn produce(&mut self) {
        let number = self.messages.len() as u64;
        let (key, payload) = (key(number), payload(number));
        let stored_key = if (self.is_keyless)(number) {
            &[][..]
        } else {
            &key
        };
        let message = message(number, stored_key, &payload);
        let subject: &[u8] = if wanted(number) {
            b"keep.it"
        } else {
            b"drop.it"
        };
        let lane = match self.route {
            Route::Priority => number % 3 % 2,
            Route::Partition => {
                let partition = partition_for_key(&key, PartitionCount::new(2).unwrap());
                u64::from(partition.get())
            }
            _ => 0,
        };
        let engine = &mut self.engine;
        match self.route {
            Route::Default | Route::DefaultByKey => engine.produce(&message),
            Route::DefaultFiltered => engine.produce_with_subject(&message, subject),
            Route::NamedFiltered => {
                engine.produce_in_stream_with_subject(STREAM, &message, subject)
            }
            Route::Named | Route::NamedByKey | Route::Partition => {
                engine.produce_in_stream(STREAM, &message)
            }
            Route::Shared | Route::SharedByKey => {
                // The messages of another stream lie in between.
                let other = Append {
                    payload: b"noise",
                    ..message
                };
                engine.produce_in_stream("other", &other).unwrap();
                engine.produce_in_stream(STREAM, &message)
            }
            Route::Priority => {
                let priority = u8::try_from(lane).unwrap();
                engine.produce_in_stream_prioritized(STREAM, &message, priority)
            }
        }
        .unwrap();
        let in_lane = |offset: &&u64| *offset >> LANE_SHIFT == lane;
        let offset = self.messages.keys().filter(in_lane).count() as u64;
        self.messages
            .insert(lane << LANE_SHIFT | offset, (number, Fate::Waiting));
    }

    /// Damages the body of the message at `offset`, unless that has happened already.
    fn damage(&mut self, offset: u64, bit: u64) {
        if self.damaged.insert(offset) {
            flip(&self.disk, &payload(self.messages[&offset].0), 3, bit);
        }
    }

    /// Asks for a message as one of three consumers.
    fn poll(&mut self, consumer: u32) -> Result<Poll, EngineError> {
        let (engine, now) = (&mut self.engine, self.now);
        let member = MemberId::new(u64::from(consumer));
        match self.route {
            Route::Default | Route::DefaultFiltered => engine.poll_in(GROUP, now),
            Route::DefaultByKey => engine.poll_in_member(GROUP, member, now),
            Route::Named | Route::NamedFiltered | Route::Shared => {
                engine.poll_in_stream(STREAM, GROUP, now)
            }
            Route::NamedByKey | Route::SharedByKey => {
                engine.poll_in_stream_member(STREAM, GROUP, member, now)
            }
            Route::Priority => engine.poll_priority(STREAM, GROUP, now),
            Route::Partition => {
                let partition = consumer % 2;
                let tag =
                    |offset: Offset| Offset::new(u64::from(partition) << LANE_SHIFT | offset.get());
                let mut polled = engine.poll_partition(STREAM, partition, GROUP, now)?;
                match &mut polled {
                    Poll::Message(delivery) => {
                        delivery.offset = tag(delivery.offset);
                        delivery.token.offset = delivery.offset;
                    }
                    Poll::Damaged(gap) => (gap.from, gap.to) = (tag(gap.from), tag(gap.to)),
                    _ => {}
                }
                Ok(polled)
            }
        }
    }

    fn ack(&mut self, token: &LeaseToken) -> AckResult {
        let engine = &mut self.engine;
        match self.route {
            Route::Default | Route::DefaultByKey | Route::DefaultFiltered => {
                engine.ack_in(GROUP, token)
            }
            Route::Priority => engine.ack_priority(STREAM, GROUP, token),
            Route::Partition => {
                let partition = u32::try_from(token.offset.get() >> LANE_SHIFT).unwrap();
                let offset = Offset::new(token.offset.get() & ((1 << LANE_SHIFT) - 1));
                let token = LeaseToken { offset, ..*token };
                engine.ack_partition(STREAM, partition, GROUP, &token)
            }
            _ => engine.ack_in_stream(STREAM, GROUP, token),
        }
    }

    fn settle(&mut self, offset: u64, fate: Fate) {
        let message = self.messages.get_mut(&offset).unwrap();
        assert_eq!(message.1, Fate::Waiting, "{offset} was settled before");
        message.1 = fate;
    }

    /// Notes what a poll says about the messages, and checks it. Returns the token of a delivered one.
    fn note(&mut self, polled: Poll) -> Option<LeaseToken> {
        match polled {
            Poll::Message(delivery) => {
                let (number, fate) = self.messages[&delivery.offset.get()];
                assert_eq!(fate, Fate::Waiting, "message {number} came again");
                assert_eq!(delivery.record.payload, payload(number));
                assert_eq!(delivery.record.key, key(number)[..]);
                return Some(delivery.token);
            }
            Poll::Damaged(gap) => {
                assert!(gap.from < gap.to, "{gap:?}");
                for offset in gap.from.get()..gap.to.get() {
                    assert!(self.damaged.contains(&offset), "{offset} is intact");
                    self.settle(offset, Fate::Lost);
                }
            }
            Poll::Filtered { from, to } => {
                assert!(from < to);
                for offset in from.get()..to.get() {
                    assert!(!wanted(self.messages[&offset].0), "{offset} was wanted");
                    self.settle(offset, Fate::Filtered);
                }
            }
            Poll::Idle => {}
            other => panic!("unexpected: {other:?}"),
        }
        None
    }

    /// Consumes everything that is left.
    fn drain(&mut self) {
        let mut consumer = 0;
        while consumer < 3 {
            let polled = self.poll(consumer).unwrap();
            if matches!(polled, Poll::Idle) {
                consumer += 1;
                continue;
            }
            consumer = 0;
            if let Some(token) = self.note(polled) {
                assert_eq!(self.ack(&token), AckResult::Acked);
                self.settle(token.offset.get(), Fate::Acked);
            }
        }
    }

    fn with_fate(&self, fate: Fate) -> Vec<u64> {
        let found = self
            .messages
            .iter()
            .filter(|(_, message)| message.1 == fate);
        found.map(|(&offset, _)| offset).collect()
    }
}

#[test]
fn every_message_arrives_or_is_reported_as_lost() {
    for route in ROUTES {
        for seed in 0..60 {
            let mut random = SplitMix64::new(seed);
            let mut broker = Broker::new(route);
            let mut held = Vec::new();
            for _ in 0..150 {
                match random.below(12) {
                    0..=3 => broker.produce(),
                    4 if !broker.messages.is_empty() => {
                        let at = random.below(broker.messages.len() as u64);
                        let mut offsets = broker.messages.keys().copied();
                        let offset = offsets.nth(usize::try_from(at).unwrap()).unwrap();
                        broker.damage(offset, random.below(8));
                    }
                    5..=8 => {
                        let consumer = u32::try_from(random.below(3)).unwrap();
                        let polled = broker.poll(consumer).unwrap();
                        held.extend(broker.note(polled));
                    }
                    9..=10 if !held.is_empty() => {
                        let at = random.below(held.len() as u64);
                        let token = held.swap_remove(usize::try_from(at).unwrap());
                        assert_eq!(broker.ack(&token), AckResult::Acked);
                        broker.settle(token.offset.get(), Fate::Acked);
                    }
                    11 if random.below(4) == 0 => {
                        // A message that is found behind filtered ones is leased at once, and delivered
                        // by the next poll.
                        loop {
                            let polled = broker.poll(0).unwrap();
                            let more = matches!(polled, Poll::Filtered { .. });
                            broker.note(polled);
                            if !more {
                                break;
                            }
                        }
                        // The consumers are gone. What they held is delivered again.
                        held.clear();
                        broker.now += 2 * VISIBILITY_NANOS;
                    }
                    _ => {}
                }
            }
            broker.now += 2 * VISIBILITY_NANOS;
            broker.drain();
            let waiting = broker.with_fate(Fate::Waiting);
            assert!(waiting.is_empty(), "{route:?}, seed {seed}: {waiting:?}");
            let lost = broker.with_fate(Fate::Lost).len() as u64;
            assert_eq!(broker.engine.counters().damage_skipped_records, lost);
        }
    }
}

/// The broker does not start with new damage in a finished file unless it is told to give it up, or it starts
/// without the stream if only that has the file. In the file that it was writing to when it stopped, it always gives
/// it up. Then it goes on where it stopped, as if the messages had gone bad while it was running.
#[test]
fn a_restart_gives_up_nothing_but_the_damaged_messages() {
    let mut damaged_in = BTreeMap::new();
    for route in ROUTES {
        let is_shared = matches!(route, Route::Shared | Route::SharedByKey);
        let is_default = matches!(
            route,
            Route::Default | Route::DefaultByKey | Route::DefaultFiltered
        );
        for seed in 0..20 {
            let mut random = SplitMix64::new(seed);
            let mut broker = Broker::new(route);
            for _ in 0..60 {
                broker.produce();
            }
            for _ in 0..random.below(30) {
                let polled = broker.poll(u32::try_from(random.below(3)).unwrap());
                if let Some(token) = broker.note(polled.unwrap()) {
                    if random.below(5) > 0 {
                        assert_eq!(broker.ack(&token), AckResult::Acked);
                        broker.settle(token.offset.get(), Fate::Acked);
                    }
                }
            }
            broker.engine.checkpoint_all_groups().unwrap();
            let offsets: Vec<u64> = broker.messages.keys().copied().collect();
            let mut is_refused = false;
            for _ in 0..=random.below(4) {
                // One of any, or one of the last, which are in the file that is still written to.
                let last = if random.below(2) == 0 { 5 } else { 60 };
                let offset = offsets[usize::try_from(59 - random.below(last)).unwrap()];
                if broker.damaged.contains(&offset) {
                    continue;
                }
                let (_, _, finished) = find(&broker.disk, &payload(broker.messages[&offset].0));
                // The streams that share one log lose all that is behind such damage.
                if finished || !is_shared {
                    broker.damage(offset, 2);
                    is_refused |= finished;
                    *damaged_in.entry(finished).or_insert(0) += 1;
                }
            }

            let waiting = broker.with_fate(Fate::Waiting);
            let (mut messages, damaged) = (broker.messages, broker.damaged);
            // The broker may forget that a message was acked, and deliver it again.
            for message in messages.values_mut() {
                message.1 = Fate::Waiting;
            }
            let disk = broker.disk;
            let open = |setting| Broker::open(disk.clone(), disk.clone(), route, setting);
            let (refuse, accept) = (DamagedSegments::Refuse, DamagedSegments::Accept);
            if is_refused {
                for setting in [refuse, accept] {
                    if setting == refuse || is_shared {
                        let error = open(setting).err();
                        let is_right = match &error {
                            Some(EngineError::Storage(StorageError::Damaged(_))) => {
                                is_default || is_shared
                            }
                            Some(EngineError::StreamUnavailable { name, .. }) => {
                                name == STREAM && !is_default && !is_shared
                            }
                            _ => false,
                        };
                        assert!(is_right, "{route:?}, seed {seed}: {error:?}");
                    }
                }
                if is_shared {
                    continue;
                }
            }
            // The second start finds no new damage, and the messages that came after the first one.
            for setting in [if is_refused { accept } else { refuse }, refuse] {
                let mut broker = open(setting).unwrap();
                broker.messages.clone_from(&messages);
                broker.damaged.clone_from(&damaged);
                if route == Route::Default && messages.len() == 60 {
                    let counters = broker.engine.counters();
                    assert_eq!(counters.records_skipped, damaged.len() as u64);
                    let end = damaged.last().map_or(0, |last| last + 1);
                    assert_eq!(counters.last_skip_offset, end);
                }
                for _ in 0..4 {
                    broker.produce();
                }
                for (&offset, &(number, _)) in &broker.messages {
                    messages.insert(offset, (number, Fate::Waiting));
                }
                let new = messages.iter().filter(|(_, message)| message.0 >= 60);
                let new = new.map(|(offset, _)| offset);
                broker.drain();
                let left = broker.with_fate(Fate::Waiting);
                assert!(
                    waiting
                        .iter()
                        .chain(new)
                        .all(|offset| !left.contains(offset)),
                    "{route:?}, seed {seed}: {left:?} of {waiting:?}"
                );
            }
        }
    }
    assert!(
        damaged_in[&true] > 100 && damaged_in[&false] > 100,
        "{damaged_in:?}"
    );
}

/// Dead letters and prepared transactions are in logs of their own, which follow the same setting.
#[test]
fn a_damaged_dead_letter_or_transaction_costs_nothing_but_itself() {
    let (refuse, accept) = (DamagedSegments::Refuse, DamagedSegments::Accept);
    let in_newest = (&[18][..], [(refuse, true), (accept, true), (refuse, true)]);
    let in_both = (
        &[4, 18][..],
        [(refuse, false), (accept, true), (refuse, true)],
    );
    for (log, (damaged, starts)) in [
        ("dlq", in_newest),
        ("dlq", in_both),
        ("txn", in_newest),
        ("txn", in_both),
    ] {
        let disk = InMemoryFs::new();
        let mut config = config(StorageMode::PerStreamLogs);
        config.delivery = DeliveryConfig::new(1, false, vec![]).unwrap();
        let mut engine = Engine::open(disk.clone(), ManualClock::new(), config.clone()).unwrap();
        for number in 0..20u64 {
            let payload = payload(number);
            let message = message(number, b"", &payload);
            if log == "txn" {
                let id = number.to_le_bytes();
                engine.txn_prepare(&id, STREAM, &message, b"").unwrap();
                continue;
            }
            // Nobody acks it, so instead of being delivered again it becomes a dead letter.
            engine.produce(&message).unwrap();
            let now = 2 * number * VISIBILITY_NANOS;
            let polled = engine.poll_in(GROUP, now).unwrap();
            assert!(matches!(polled, Poll::Message(_)), "{polled:?}");
            let polled = engine.poll_in(GROUP, now + VISIBILITY_NANOS).unwrap();
            assert!(matches!(polled, Poll::Parked { .. }), "{polled:?}");
        }
        drop(engine);
        for &number in damaged {
            let dir = disk.subdir(log).unwrap();
            assert_eq!(find(&dir, &payload(number)).2, number == 4);
            flip(&dir, &payload(number), 3, 0);
        }

        for (setting, starts) in starts {
            config.log.damaged_segments = setting;
            match Engine::open(disk.clone(), ManualClock::new(), config.clone()) {
                Ok(engine) => {
                    assert!(starts, "{log}");
                    let left = engine.dlq_records() + engine.open_transactions() as u64;
                    assert_eq!(left, 20 - damaged.len() as u64, "{log}");
                }
                Err(EngineError::Storage(StorageError::Damaged(_))) => assert!(!starts, "{log}"),
                Err(e) => panic!("{log}: {e}"),
            }
        }
    }
}

/// The files with messages in `dir`, and what is in them.
fn contents(dir: &InMemoryFs) -> Vec<Vec<u8>> {
    let files = segments(dir);
    files.iter().map(|(file, _)| file.snapshot()).collect()
}

/// Everything that anybody can do with a stream.
fn use_stream(engine: &mut Engine<InMemoryFs, ManualClock>) -> Vec<(&str, Option<EngineError>)> {
    let message = message(1, b"key", b"payload");
    let member = MemberId::new(1);
    let window = Offset::new(1);
    let for_a_while = Subscription {
        is_ephemeral: true,
        ..Subscription::to(STREAM, GROUP)
    };
    vec![
        ("declare", engine.declare_stream(STREAM).err()),
        (
            "declare partitions",
            engine.declare_partitioned_stream(STREAM, 2).err(),
        ),
        (
            "declare lanes",
            engine.declare_priority_stream(STREAM, 2).err(),
        ),
        ("bind", engine.bind_subject(STREAM, "keep.*").err()),
        ("produce", engine.produce_in_stream(STREAM, &message).err()),
        (
            "produce with a subject",
            engine
                .produce_in_stream_with_subject(STREAM, &message, b"keep.it")
                .err(),
        ),
        (
            "produce to a lane",
            engine
                .produce_in_stream_prioritized(STREAM, &message, 1)
                .err(),
        ),
        (
            "prepare",
            engine.txn_prepare(b"id", STREAM, &message, b"").err(),
        ),
        ("poll", engine.poll_in_stream(STREAM, GROUP, 0).err()),
        (
            "poll by key",
            engine.poll_in_stream_member(STREAM, GROUP, member, 0).err(),
        ),
        (
            "poll a partition",
            engine.poll_partition(STREAM, 0, GROUP, 0).err(),
        ),
        ("poll lanes", engine.poll_priority(STREAM, GROUP, 0).err()),
        (
            "read",
            engine
                .stream_fetch_in_stream(STREAM, GROUP, member, Window::new(window, 1, None))
                .err(),
        ),
        (
            "commit",
            engine.stream_commit_in_stream(STREAM, GROUP, window).err(),
        ),
        (
            "look for a time",
            engine
                .stream_resolve_time_in_stream(STREAM, GROUP, Some(1), None)
                .err(),
        ),
        (
            "pause",
            engine.pause_group_in_stream(STREAM, GROUP, 5).err(),
        ),
        (
            "stream",
            engine.set_streaming_in_stream(STREAM, GROUP, true).err(),
        ),
        (
            "filter",
            engine
                .set_subject_filter_in_stream(STREAM, GROUP, Some("keep.*"))
                .err(),
        ),
        (
            "order by key",
            engine
                .set_key_ordering_in_stream(STREAM, GROUP, KeyOrdering::KeyShared)
                .err(),
        ),
        (
            "subscribe for a while",
            engine.subscribe(&for_a_while, member).err(),
        ),
    ]
}

/// Makes message `number` a dead letter: nobody confirms it, and it may only be delivered once. `parent` says what kind of
/// stream it is.
fn give_up(engine: &mut Engine<InMemoryFs, ManualClock>, parent: &str, number: u64) {
    let now = 2 * number * VISIBILITY_NANOS;
    for now in [now, now + VISIBILITY_NANOS] {
        let polled = match parent {
            "pstreams" => engine.poll_partition(STREAM, partition_of(number), GROUP, now),
            "prstreams" => engine.poll_priority(STREAM, GROUP, now),
            _ => engine.poll_in_stream(STREAM, GROUP, now),
        };
        polled.unwrap();
    }
}

/// Nothing is wrong with a file that needs a key, so a broker without one does not go on without the file, but does not
/// start.
fn check_that_a_key_is_needed(
    disk: &InMemoryFs,
    config: &EngineConfig,
    file: &<InMemoryFs as Filesystem>::File,
) {
    let mut header = [0; 64];
    file.read_exact_at(&mut header, 0).unwrap();
    let key = KeyInfo {
        suite: 3,
        key_id: 7,
        key_check: 9,
    };
    let encrypted = SegmentHeader {
        key: Some(key),
        ..SegmentHeader::decode(&header).unwrap()
    };
    file.write_all_at(&encrypted.encode(), 0).unwrap();
    let error = Engine::open(disk.clone(), ManualClock::new(), config.clone()).err();
    let needs_key = matches!(
        error,
        Some(EngineError::Storage(
            StorageError::EncryptedSegmentNoKey { .. }
        ))
    );
    assert!(needs_key, "{error:?}");
    file.write_all_at(&header, 0).unwrap();
}

/// Damage in the files of a named stream only concerns that stream. Whoever uses it is told why it is not there, and
/// above all nobody creates an empty one in its place.
#[test]
fn a_broker_starts_without_a_stream_that_is_damaged() {
    for (parent, log) in [
        ("streams", ""),
        ("streams", "dlq"),
        ("pstreams", ""),
        ("pstreams", "dlq"),
        ("prstreams", ""),
        ("prstreams", "dlq"),
    ] {
        let disk = InMemoryFs::new();
        let mut config = config(StorageMode::PerStreamLogs);
        config.delivery = DeliveryConfig::new(1, false, vec![]).unwrap();
        let mut engine = Engine::open(disk.clone(), ManualClock::new(), config.clone()).unwrap();
        match parent {
            "pstreams" => engine.declare_partitioned_stream(STREAM, 2).unwrap(),
            "prstreams" => engine.declare_priority_stream(STREAM, 2).unwrap(),
            _ => engine.declare_stream(STREAM).unwrap(),
        };
        let produce = |engine: &mut Engine<_, _>, stream: &str, number| {
            let (key, payload) = (key(number), payload(number));
            engine.produce_in_stream(stream, &message(number, &key, &payload))
        };
        let in_transaction = message(40, b"key", b"in a transaction");
        let prepared = engine.txn_prepare(b"transaction", STREAM, &in_transaction, b"");
        prepared.unwrap();
        for number in 0..40 {
            produce(&mut engine, STREAM, number).unwrap();
            produce(&mut engine, "other", 100 + number).unwrap();
            if log == "dlq" {
                give_up(&mut engine, parent, number);
            }
        }
        drop(engine);
        let dir = disk.subdir(parent).unwrap();
        let dir = dir.subdir("6f7264657273").unwrap();
        // Message 4 will be damaged.
        let part = match parent {
            "pstreams" => dir.subdir(&format!("p-{:08x}", partition_of(4))).unwrap(),
            "prstreams" => dir.subdir("p-00000000").unwrap(),
            _ => dir.clone(),
        };
        let log = if log.is_empty() {
            part
        } else {
            part.subdir(log).unwrap()
        };
        let (newest, _) = segments(&log).pop().unwrap();
        check_that_a_key_is_needed(&disk, &config, &newest);

        assert!(find(&log, &payload(4)).2, "{parent}: not finished");
        flip(&log, &payload(4), 3, 0);

        let before = contents(&dir);
        config.max_streams = 3;
        let mut engine = Engine::open(disk.clone(), ManualClock::new(), config.clone()).unwrap();
        assert_eq!(engine.unavailable_streams(), 1, "{parent}");
        assert!(engine.stream_exists(STREAM));
        // Nor does it keep any dead letters of the stream open, such as those of a partition without damage.
        assert_eq!(engine.dlq_records(), 0, "{parent}");
        // It counts as one stream for the limit. That the limit is reached is not why it cannot be used.
        assert_eq!(engine.named_stream_count(), 1, "{parent}");
        engine.declare_stream("third").unwrap();
        let error = engine.declare_stream("fourth").unwrap_err();
        assert!(matches!(error, EngineError::TooManyStreams { max: 3 }));
        for (what, error) in use_stream(&mut engine) {
            let Some(EngineError::StreamUnavailable { name, reason }) = &error else {
                panic!("{parent}, {what}: {error:?}");
            };
            assert_eq!(name, STREAM);
            let is_damage = reason.starts_with("its files are damaged: damaged records at ");
            assert!(is_damage, "{parent}, {what}: {reason}");
        }
        let error = engine.txn_commit(b"transaction").unwrap_err();
        assert!(matches!(error, EngineError::StreamUnavailable { .. }));
        assert_eq!(contents(&dir), before, "{parent}");
        for other in ["streams", "pstreams", "prstreams"] {
            let streams = disk.subdir(other).unwrap().list_subdirs().unwrap();
            let is_there = streams.iter().any(|name| name == "6f7264657273");
            assert_eq!(is_there, other == parent, "{parent}: {other}");
        }
        assert_eq!(produce(&mut engine, "other", 140).unwrap().get(), 40);
        let polled = engine.poll_in_stream("other", GROUP, 0).unwrap();
        assert!(matches!(polled, Poll::Message(_)), "{polled:?}");
        drop(engine);

        // Once the damaged message is given up, the stream is back with all others.
        config.log.damaged_segments = DamagedSegments::Accept;
        let mut engine = Engine::open(disk, ManualClock::new(), config).unwrap();
        assert_eq!(engine.unavailable_streams(), 0, "{parent}");
        engine.txn_commit(b"transaction").unwrap();
        find(&dir, b"in a transaction");
    }
}

/// A broker that may only keep one named stream open closes the others, and opens them again when they are used.
/// If that is refused, the other streams go on.
#[test]
fn a_closed_stream_with_damage_is_refused_by_itself() {
    for setting in [DamagedSegments::Refuse, DamagedSegments::Accept] {
        let disk = InMemoryFs::new();
        let mut config = config(StorageMode::PerStreamLogs);
        config.max_open_streams = 1;
        config.max_streams = 3;
        config.log.damaged_segments = setting;
        let mut engine = Engine::open(disk.clone(), ManualClock::new(), config).unwrap();
        let produce = |engine: &mut Engine<_, _>, stream: &str, number| {
            engine.produce_in_stream(stream, &message(number, b"", &payload(number)))
        };
        for number in 0..40 {
            produce(&mut engine, STREAM, number).unwrap();
        }
        produce(&mut engine, "other", 100).unwrap();
        flip(&disk, &payload(8), 3, 0);

        let (mut arrived, mut lost) = (Vec::new(), Vec::new());
        for _ in 0..41 {
            match engine.poll_in_stream(STREAM, GROUP, 0) {
                Ok(Poll::Message(delivery)) => {
                    engine.ack_in_stream(STREAM, GROUP, &delivery.token);
                    arrived.push(delivery.offset.get());
                }
                Ok(Poll::Damaged(gap)) => lost.push((gap.from.get(), gap.to.get())),
                Ok(Poll::Idle) => {}
                Err(EngineError::StreamUnavailable { name, reason }) => {
                    assert_eq!(name, STREAM);
                    let what = "its files are damaged: damaged records at offsets 8 to 8 ";
                    assert!(reason.starts_with(what), "{reason}");
                }
                other => panic!("unexpected: {other:?}"),
            }
        }
        let is_refused = setting == DamagedSegments::Refuse;
        assert_eq!(engine.unavailable_streams(), usize::from(is_refused));
        assert_eq!(engine.named_stream_count(), usize::from(!is_refused));
        engine.declare_stream("third").unwrap();
        assert!(engine.declare_stream("fourth").is_err());
        if is_refused {
            assert_eq!((arrived, lost), (vec![], vec![]));
            assert!(produce(&mut engine, STREAM, 40).is_err());
        } else {
            assert!(arrived
                .into_iter()
                .eq((0..40).filter(|&offset| offset != 8)));
            assert_eq!(lost, [(8, 9)]);
            assert_eq!(produce(&mut engine, STREAM, 40).unwrap().get(), 40);
        }
        assert_eq!(produce(&mut engine, "other", 101).unwrap().get(), 1);
        let polled = engine.poll_in_stream("other", GROUP, 0).unwrap();
        assert!(matches!(polled, Poll::Message(_)), "{polled:?}");
    }
}

/// Opens a closed stream again while opening the `failing`-th of its files fails. Its consumer has to go on where
/// it was. Returns how many files were opened, and whether the stream was not.
fn reopen_with_failure(failing: u64) -> (u64, bool) {
    let (fs, faults) = FaultFs::new(InMemoryFs::new());
    let mut config = config(StorageMode::PerStreamLogs);
    config.max_open_streams = 1;
    let mut engine = Engine::open(fs, ManualClock::new(), config).unwrap();
    for number in 0..3 {
        let payload = payload(number);
        let message = message(number, b"", &payload);
        engine.produce_in_stream(STREAM, &message).unwrap();
    }
    let polled = engine.poll_in_stream(STREAM, GROUP, 0).unwrap();
    let Poll::Message(first) = polled else {
        panic!("no message: {polled:?}");
    };
    engine.ack_in_stream(STREAM, GROUP, &first.token);
    engine.declare_stream("other").unwrap();
    assert!(!engine.is_named_stream_resident(STREAM));

    let before = faults.open_count();
    faults.fail_open_on(failing);
    let opened = engine.declare_stream(STREAM);
    let files = faults.open_count() - before;
    faults.fail_open_on(0);
    assert!(
        matches!(
            opened,
            Ok(false) | Err(EngineError::Storage(StorageError::Io(_)))
        ),
        "{opened:?}"
    );
    let polled = engine.poll_in_stream(STREAM, GROUP, 0).unwrap();
    let Poll::Message(second) = polled else {
        panic!("no message after failure {failing}: {polled:?}");
    };
    assert_eq!(second.offset.get(), 1, "after failure {failing}");
    assert_eq!(engine.unavailable_streams(), 0);
    (files, opened.is_err())
}

/// If a closed stream cannot be opened again, for example because too many files are open, nothing is wrong with
/// its files. The next request tries it again.
#[test]
fn a_closed_stream_that_fails_to_open_is_tried_again() {
    let (files, has_failed) = reopen_with_failure(0);
    assert!(!has_failed);
    let failed = (1..=files).filter(|&file| reopen_with_failure(file).1);
    let failed: Vec<u64> = failed.collect();
    assert!(
        failed.len() > 1,
        "the messages and the position are in two files, but of {files} files only {failed:?} matter"
    );
}

#[test]
fn a_damaged_message_costs_nothing_but_itself() {
    for route in ROUTES {
        // One bit in the header, just before the body, in the body, and twice in the trailer.
        for (at, bit) in [(-37, 0), (-2, 6), (4, 3), (67, 1), (73, 7)] {
            let mut broker = Broker::new(route);
            for _ in 0..40 {
                broker.produce();
            }
            let mut messages = broker.messages.iter();
            let (&offset, _) = messages.find(|(_, message)| message.0 == 8).unwrap();
            broker.damaged.insert(offset);
            flip(&broker.disk, &payload(8), at, bit);
            broker.drain();
            assert_eq!(broker.with_fate(Fate::Lost), [offset], "{route:?} {at}");
            assert!(broker.with_fate(Fate::Waiting).is_empty());
            assert_eq!(broker.engine.counters().damage_skips, 1);
        }
    }
}

#[test]
fn a_notice_covers_no_message_that_a_consumer_got() {
    for route in [Route::Default, Route::Named, Route::Shared] {
        let mut broker = Broker::new(route);
        for _ in 0..10 {
            broker.produce();
        }
        let mut held = Vec::new();
        for _ in 0..5 {
            let polled = broker.poll(0).unwrap();
            held.extend(broker.note(polled));
        }
        for offset in 0..8 {
            broker.damage(offset, 0);
        }
        // The consumer got 0 to 4 before they were damaged. It finishes 2, and lets go of the rest.
        assert_eq!(broker.ack(&held[2]), AckResult::Acked);
        broker.now += 2 * VISIBILITY_NANOS;
        let mut lost = Vec::new();
        for _ in 0..10 {
            let Poll::Damaged(gap) = broker.poll(0).unwrap() else {
                break;
            };
            lost.extend(gap.from.get()..gap.to.get());
            // The size of the whole run is known, but not that of a part. In a shared WAL every message is
            // a run of its own.
            assert_eq!(gap.bytes > 0, matches!(route, Route::Shared), "{gap:?}");
        }
        assert_eq!(lost, [0, 1, 3, 4, 5, 6, 7], "{route:?}");
    }
}

#[test]
fn a_lost_message_does_not_hold_up_the_others_with_its_key() {
    for route in [Route::DefaultByKey, Route::NamedByKey, Route::SharedByKey] {
        let mut broker = Broker::new(route);
        for _ in 0..5 {
            broker.produce();
        }
        // What the consumers get if they finish nothing. Only one message of a key is out at a time.
        let hold = |broker: &mut Broker<InMemoryFs>| {
            let mut held = Vec::new();
            for consumer in 0..3 {
                for _ in 0..10 {
                    let polled = broker.poll(consumer).unwrap();
                    held.extend(broker.note(polled).map(|token| token.offset.get()));
                }
            }
            held.sort_unstable();
            held
        };
        assert_eq!((key(1), key(2)), (key(4), key(3)));
        assert_eq!(hold(&mut broker), [0, 1, 2], "{route:?}");
        broker.damage(1, 0);
        broker.now += 2 * VISIBILITY_NANOS;
        assert_eq!(hold(&mut broker), [0, 2, 4], "{route:?}");
        assert_eq!(broker.with_fate(Fate::Lost), [1]);
    }
}

/// Compaction removes a message once a later one has the same key. Nobody misses those.
#[test]
fn messages_that_compaction_removed_do_not_count_as_damaged() {
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum Got {
        Message(u64),
        Removed(u64, u64),
        Damaged(u64, u64),
    }
    for route in [
        Route::Default,
        Route::DefaultByKey,
        Route::Named,
        Route::NamedByKey,
    ] {
        let named = matches!(route, Route::Named | Route::NamedByKey);
        let stream = if named { STREAM } else { "" };
        let fetch = |broker: &mut Broker<InMemoryFs>, start| {
            let (engine, member) = (&mut broker.engine, MemberId::new(9));
            let window = Window::new(Offset::new(start), 1_000, None);
            engine
                .stream_fetch_in_stream(stream, "reader", member, window)
                .unwrap()
        };
        let compacted = || {
            let mut broker = Broker::new(route);
            // These always stay, so there is a gap in front of each of them.
            broker.is_keyless = |number| number % 20 == 10;
            let engine = &mut broker.engine;
            engine.set_compaction_config(CompactionConfig::enabled());
            engine
                .set_streaming_in_stream(stream, "reader", true)
                .unwrap();
            for _ in 0..60 {
                broker.produce();
            }
            // The places of the messages in a compacted segment are noted when it is first read.
            assert!(fetch(&mut broker, 0).records.len() < 50, "{route:?}");
            broker
        };
        let consume = |broker: &mut Broker<InMemoryFs>| {
            let mut got = Vec::new();
            let mut consumer = 0;
            while consumer < 3 {
                got.push(match broker.poll(consumer).unwrap() {
                    Poll::Idle => {
                        consumer += 1;
                        continue;
                    }
                    Poll::Message(delivery) => {
                        assert_eq!(broker.ack(&delivery.token), AckResult::Acked);
                        Got::Message(delivery.offset.get())
                    }
                    Poll::Compacted { from, to } => Got::Removed(from.get(), to.get()),
                    Poll::Damaged(gap) => Got::Damaged(gap.from.get(), gap.to.get()),
                    other => panic!("unexpected: {other:?}"),
                });
                consumer = 0;
            }
            got.sort();
            got
        };
        let intact = consume(&mut compacted());
        let mut holes = 0;
        for got in &intact {
            let Got::Removed(start, behind) = *got else {
                continue;
            };
            holes += 1;
            let mut broker = compacted();
            broker.damage(behind, 0);
            let gap = damaged(fetch(&mut broker, start).gap).unwrap();
            assert_eq!((gap.from.get(), gap.to.get()), (behind, behind + 1));
            assert!(gap.bytes > 0);
            let mut expected = intact.clone();
            let message = expected
                .iter_mut()
                .find(|got| **got == Got::Message(behind));
            *message.unwrap() = Got::Damaged(behind, behind + 1);
            expected.sort();
            assert_eq!(consume(&mut broker), expected, "{route:?}");
            assert_eq!(broker.engine.counters().damage_skipped_records, 2);
        }
        assert!(holes > 1, "{route:?}: {intact:?}");
    }
}

#[test]
fn a_message_that_a_consumer_still_holds_is_reported_once_it_lets_go() {
    let mut broker = Broker::new(Route::Default);
    for _ in 0..6 {
        broker.produce();
    }
    let polled = broker.poll(0).unwrap();
    let first = broker.note(polled).unwrap();
    broker.now += VISIBILITY_NANOS / 2;
    let polled = broker.poll(0).unwrap();
    broker.note(polled).unwrap();
    for offset in 0..4 {
        broker.damage(offset, 0);
    }
    // The first message is free again, and the second one is not.
    broker.now += VISIBILITY_NANOS / 2 + 1;
    let mut lost = || match broker.poll(0).unwrap() {
        Poll::Damaged(DamageGap { from, to, .. }) => (from.get(), to.get()),
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(lost(), (0, 1));
    assert_eq!(lost(), (2, 4));
    broker.now += VISIBILITY_NANOS;
    let mut lost = || match broker.poll(0).unwrap() {
        Poll::Damaged(DamageGap { from, to, .. }) => (from.get(), to.get()),
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(lost(), (1, 2));
    // Too late: the consumer was told that this one is lost.
    assert_eq!(broker.ack(&first), AckResult::Fenced);
}

#[test]
fn a_failing_disk_is_not_taken_for_damage() {
    for route in ROUTES {
        let disk = InMemoryFs::new();
        let (fs, faults) = FaultFs::new(disk.clone());
        let mut broker = Broker::on(fs, disk, route);
        for _ in 0..12 {
            broker.produce();
        }
        faults.set_fail_read(true);
        for consumer in 0..3 {
            let failed = broker.poll(consumer);
            assert!(
                matches!(failed, Err(EngineError::Storage(_))),
                "{route:?}: {failed:?}"
            );
            broker.now += 2 * VISIBILITY_NANOS;
        }
        faults.set_fail_read(false);
        broker.drain();
        assert!(broker.with_fate(Fate::Lost).is_empty(), "{route:?}");
        assert!(broker.with_fate(Fate::Waiting).is_empty(), "{route:?}");
        assert_eq!(broker.engine.counters().damage_skips, 0);
    }
}

/// The ways to read a stream from an offset on.
#[derive(Clone, Copy, Debug)]
enum Fetch {
    Records,
    Raw,
}

fn streaming_broker(stream: &str) -> (Engine<InMemoryFs, ManualClock>, InMemoryFs) {
    let disk = InMemoryFs::new();
    let config = config(StorageMode::PerStreamLogs);
    let mut engine = Engine::open(disk.clone(), ManualClock::new(), config).unwrap();
    if !stream.is_empty() {
        engine.declare_stream(stream).unwrap();
    }
    engine.set_streaming_in_stream(stream, GROUP, true).unwrap();
    (engine, disk)
}

fn produce(engine: &mut Engine<InMemoryFs, ManualClock>, stream: &str, number: u64) {
    engine
        .produce_in_stream(stream, &message(number, b"", &payload(number)))
        .unwrap();
}

/// Fetches from `start` on, checks what comes back, and returns the notice, how many messages followed it,
/// and where to go on.
fn fetch(
    engine: &mut Engine<InMemoryFs, ManualClock>,
    how: Fetch,
    stream: &str,
    start: u64,
    max_records: usize,
    max_bytes: Option<usize>,
) -> (Option<DamageGap>, usize, u64) {
    let member = MemberId::new(1);
    let window = Window::new(Offset::new(start), max_records, max_bytes);
    let mut messages = Vec::new();
    let (gap, tail, mut next) = match how {
        Fetch::Records => {
            let batch = engine
                .stream_fetch_in_stream(stream, GROUP, member, window)
                .unwrap();
            (damaged(batch.gap), batch.records, batch.next_offset.get())
        }
        Fetch::Raw => {
            let mut batch = engine
                .stream_fetch_raw_in_stream(stream, GROUP, member, window)
                .unwrap();
            let mut next = batch.next_offset.get();
            let mut offset = batch.raw.first_offset.get();
            let mut rest = &batch.raw.bytes[..];
            while !rest.is_empty() {
                // The client checks the bodies of a raw run. It takes what comes before the damage, and
                // asks again from there.
                let Ok((record, len)) = codec::decode(rest) else {
                    assert!(!messages.is_empty(), "the run starts with a damaged record");
                    batch.tail.clear();
                    next = offset;
                    break;
                };
                messages.push((offset, record.payload.to_vec()));
                offset += 1;
                rest = &rest[len..];
            }
            (damaged(batch.gap), batch.tail, next)
        }
    };
    messages.extend(
        tail.into_iter()
            .map(|r| (r.offset.get(), r.payload.to_vec())),
    );
    if let Some(gap) = gap {
        assert_eq!(gap.from.get(), start);
    }
    // A client counts the notice like a message, and takes no more than it asked for.
    assert!(messages.len() + usize::from(gap.is_some()) <= max_records);
    let mut expected = gap.map_or(start, |gap| gap.to.get());
    for (offset, bytes) in &messages {
        assert_eq!(*offset, expected, "an offset was skipped or repeated");
        assert_eq!(*bytes, payload(expected));
        expected += 1;
    }
    assert_eq!(next, expected);
    next = expected;
    (gap, messages.len(), next)
}

/// The damaged messages in a notice. No message is ever deleted here.
fn damaged(gap: Option<StreamGap>) -> Option<DamageGap> {
    gap.map(|gap| match gap {
        StreamGap::Damaged(gap) => gap,
        StreamGap::Deleted { .. } => panic!("{gap:?}"),
    })
}

#[test]
fn a_streaming_consumer_gets_every_message_or_a_notice() {
    for stream in ["", STREAM] {
        for how in [Fetch::Records, Fetch::Raw] {
            for seed in 0..60 {
                let mut random = SplitMix64::new(seed);
                let (mut engine, disk) = streaming_broker(stream);
                let (mut written, mut next) = (0, 0);
                let mut damaged = BTreeSet::new();
                while written < 60 || next < written {
                    if written < 60 && random.below(2) == 0 {
                        produce(&mut engine, stream, written);
                        written += 1;
                        continue;
                    }
                    if written > 0 && random.below(5) == 0 {
                        let number = random.below(written);
                        if damaged.insert(number) {
                            flip(&disk, &payload(number), 3, random.below(8));
                        }
                    }
                    let max_records = 1 + usize::try_from(random.below(8)).unwrap();
                    let max_bytes = (random.below(3) == 0).then_some(300);
                    let (gap, _, after) =
                        fetch(&mut engine, how, stream, next, max_records, max_bytes);
                    assert!(after > next || next == written, "stuck at {next}");
                    for number in gap.map_or(0..0, |gap| gap.from.get()..gap.to.get()) {
                        assert!(damaged.contains(&number), "{number} is intact");
                    }
                    next = after;
                }
            }
        }
    }
}

#[test]
fn a_notice_takes_the_place_of_a_message() {
    for how in [Fetch::Records, Fetch::Raw] {
        let (mut engine, disk) = streaming_broker("");
        for number in 0..30 {
            produce(&mut engine, "", number);
        }
        flip(&disk, &payload(4), 3, 0);
        let gap = DamageGap {
            from: Offset::new(4),
            to: Offset::new(5),
            // Its header, payload and trailer.
            bytes: 36 + payload(4).len() as u64 + 8,
        };
        let mut fetch = |start, max| fetch(&mut engine, how, "", start, max, None);
        // Nothing asked for, nothing said.
        assert_eq!(fetch(4, 0), (None, 0, 4));
        assert_eq!(fetch(4, 1), (Some(gap), 0, 5));
        assert_eq!(fetch(4, 3), (Some(gap), 2, 7));
        // Damage further on ends the batch, and the next one starts with it.
        assert_eq!(fetch(2, 10), (None, 2, 4));
        // Two notices, and four messages. A raw batch also counts those that its client does not take.
        let counters = engine.counters();
        assert_eq!(counters.damage_skips, 2);
        assert!(counters.delivered >= 4, "{how:?}: {}", counters.delivered);
    }
}
