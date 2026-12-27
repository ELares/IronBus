// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for messages with numbers and for the messages of transactions. None of them is stored twice.

use super::*;
use ironbus_core::producer_seq::DEFAULT_MAX_SEQ_PRODUCERS;
use ironbus_core::txn::{BackCheckConfig, TxnConfig};
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::sim::SplitMix64;

type Fs = InMemoryFs;

/// What a crash does. `None`: only the broker ends. Otherwise the power fails, and these of the directory changes that were
/// not synced are on the disk all the same.
const CRASHES: [Option<u64>; 3] = [None, Some(0), Some(u64::MAX)];

fn crash(disk: &Fs, kind: Option<u64>) {
    if let Some(written) = kind {
        disk.simulate_power_loss_with(written);
    }
}

fn start<F: Filesystem + Clone>(fs: &F, config: &EngineConfig) -> TestEngine<F> {
    Engine::open(fs.clone(), Arc::new(ManualClock::new()), config.clone()).unwrap()
}

/// Appends a message as this number of a producer.
fn append<F: Filesystem>(
    e: &mut TestEngine<F>,
    producer_id: &[u8],
    seq: u64,
    message: &Append<'_>,
) -> AppendOutcome {
    let identity = DedupRequest {
        producer_id,
        epoch: 0,
        msg_id: b"",
        seq: Some(seq),
    };
    e.append_no_sync_dedup(message, Some(identity)).unwrap()
}

/// The payloads of the messages that are in the default stream.
fn stored<F: Filesystem>(e: &TestEngine<F>) -> Vec<Vec<u8>> {
    let first = e.log.earliest_offset();
    let records = e.log.read_range(first, usize::MAX, None).unwrap();
    records.iter().map(|r| r.payload.to_vec()).collect()
}

fn prepare<F: Filesystem + Clone>(e: &mut TestEngine<F>, id: &[u8], payload: &[u8]) {
    e.txn_prepare(id, "", &append_at(payload), b"").unwrap();
}

/// A commit makes several changes on the disk, and the broker can end after each of them.
#[test]
fn a_commit_that_a_crash_interrupts_stores_no_second_message() {
    let config = config(10, 5);
    let (mut was_stored, mut was_not) = (0, 0);
    for (kind, is_first) in CRASHES
        .iter()
        .flat_map(|kind| [(*kind, true), (*kind, false)])
    {
        let is_done = (0..100).any(|changes| {
            let disk = Fs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            let mut e = start(&fs, &config);
            // The first message with a mark makes the broker create files for its producers.
            if !is_first {
                prepare(&mut e, b"other", b"other");
                e.txn_commit(b"other").unwrap();
            }
            e.produce(&append_at(b"before")).unwrap();
            prepare(&mut e, b"id", b"once");
            control.stop_after(control.change_count() + changes);
            let confirmed = e.txn_commit(b"id").ok();
            drop(e);
            crash(&disk, kind);

            let mut e = start(&disk, &config);
            let what = format!("{kind:?}, {changes} changes");
            let mut expected = vec![b"before".to_vec(), b"once".to_vec()];
            if !is_first {
                expected.insert(0, b"other".to_vec());
            }
            if stored(&e).len() == expected.len() {
                was_stored += u32::from(confirmed.is_none());
            } else {
                was_not += 1;
                assert_eq!(confirmed, None, "{what}");
            }
            if confirmed.is_some() {
                assert_eq!(e.txn_prepared_count(), 0, "{what}");
            }
            let offset = e.txn_commit(b"id").unwrap();
            assert_eq!(offset.get(), expected.len() as u64 - 1, "{what}");
            assert_eq!(stored(&e), expected, "{what}");
            drop(e);

            disk.simulate_power_loss();
            let mut e = start(&disk, &config);
            assert_eq!(e.txn_prepared_count(), 0, "{what}");
            assert_eq!(e.txn_commit(b"id").unwrap(), offset, "{what}");
            assert_eq!(stored(&e), expected, "{what}");
            confirmed.is_some()
        });
        assert!(is_done);
    }
    assert!(was_stored >= 3, "{was_stored}");
    assert!(was_not >= 6, "{was_not}");
}

/// If there is only space for the message itself, the commit fails, but the message has its place. The next commit writes
/// down that the transaction is committed, so that it stays so.
#[test]
fn the_next_commit_finishes_one_that_failed() {
    for kind in kinds() {
        let mut was_stored = 0;
        for free in (0..2_000).step_by(20) {
            let config = EngineConfig {
                storage_mode: kind.storage_mode,
                ..config(10, 5)
            };
            let (disk, open) = limited_disk(Fs::new(), config);
            disk.set_reservation(Nothing);
            let mut e = open();
            (kind.declare)(&mut e).unwrap();
            let message = part_keyed(b"key", b"once");
            e.txn_prepare(b"id", kind.stream, &message, b"").unwrap();
            let what = format!("{}, {free} bytes", kind.name);
            let count = |e: &_| kind.log(e).flushed_offset().get();

            disk.set_free(free);
            if let Err(error) = e.txn_commit(b"id") {
                assert!(error.is_at_capacity(), "{what}: {error}");
                was_stored += count(&e);
            }
            disk.set_free(PLENTY);
            for _ in 0..2 {
                assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO, "{what}");
                assert_eq!(count(&e), 1, "{what}");
            }
            drop(e);

            let mut e = open();
            assert_eq!(e.txn_prepared_count(), 0, "{what}");
            assert_eq!(e.txn_commit(b"id").unwrap(), Offset::ZERO, "{what}");
            assert_eq!(count(&e), 1, "{what}");
        }
        assert!(was_stored > 0, "{}", kind.name);
    }
}

/// Whoever has not got the answer asks again, maybe much later.
#[test]
fn a_repeated_commit_says_where_the_message_is() {
    for kind in kinds() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        (kind.declare)(&mut e).unwrap();
        for number in 0..3 {
            kind.publish(&mut e, number).unwrap();
        }
        let message = part_keyed(b"key", b"once");
        e.txn_prepare(b"id", kind.stream, &message, b"").unwrap();
        assert_eq!(
            e.txn_commit(b"id").unwrap(),
            Offset::new(3),
            "{}",
            kind.name
        );
        for number in 4..6 {
            kind.publish(&mut e, number).unwrap();
        }
        assert_eq!(
            e.txn_commit(b"id").unwrap(),
            Offset::new(3),
            "{}",
            kind.name
        );
        drop(e);
        let mut e = start(&disk, &config);
        assert_eq!(
            e.txn_commit(b"id").unwrap(),
            Offset::new(3),
            "{}",
            kind.name
        );
        assert_eq!(kind.log(&e).flushed_offset().get(), 6, "{}", kind.name);
    }
}

/// The broker does not remember for ever which transactions are over. Then the id is free again, but the message of the
/// first transaction can still be there.
#[test]
fn an_id_can_be_used_for_another_transaction() {
    let config = config(10, 5);
    for is_clean in [false, true] {
        let disk = Fs::new();
        let mut e = start(&disk, &config);
        let clock = Arc::new(ManualClock::new());
        let limits = TxnConfig {
            max_resolved_tombstones: 1,
            ..TxnConfig::default()
        };
        let back_check = BackCheckConfig::default();
        let store = TxnStore::open(&disk, clock, LogConfig::default(), limits, back_check);
        e.txn = Some(store.unwrap());
        for (id, payload) in [("id", "first"), ("other", "other")] {
            prepare(&mut e, id.as_bytes(), payload.as_bytes());
            e.txn_commit(id.as_bytes()).unwrap();
        }
        prepare(&mut e, b"id", b"second");
        if is_clean {
            e.checkpoint_all_groups().unwrap();
        }
        drop(e);

        let mut e = start(&disk, &config);
        assert_eq!(e.txn_commit(b"id").unwrap(), Offset::new(2), "{is_clean}");
        let expected = [&b"first"[..], b"other", b"second"];
        assert_eq!(stored(&e), expected, "{is_clean}");
    }
}

/// The broker can only remember some producers. Transactions that are over do not count.
#[test]
fn transactions_push_out_no_producer() {
    let config = config(10, 5);
    let disk = Fs::new();
    let mut e = start(&disk, &config);
    append(&mut e, b"p", 0, &append_at(b"first"));
    for id in 0..=DEFAULT_MAX_SEQ_PRODUCERS as u64 {
        let id = id.to_le_bytes();
        prepare(&mut e, &id, b"");
        // Some of them are rolled back.
        if id[0] % 8 == 0 {
            e.txn_rollback(&id).unwrap();
        } else {
            e.txn_commit(&id).unwrap();
        }
    }
    for is_clean in [false, true] {
        assert_eq!(e.producer_seq_count(), 1);
        let again = append(&mut e, b"p", 0, &append_at(b"first"));
        assert_eq!(again, AppendOutcome::Duplicate(Offset::ZERO));
        if is_clean {
            e.checkpoint_all_groups().unwrap();
        }
        drop(e);
        e = start(&disk, &config);
    }
    assert_eq!(e.producer_seq_count(), 1);
    let second = append(&mut e, b"p", 1, &append_at(b"second"));
    assert_eq!(second, AppendOutcome::Appended(e.log.flushed_offset()));
}

/// If the disk is full, a producer can send the message again later, and those after it have to wait. Each is stored once.
#[test]
fn a_refused_message_can_come_again() {
    for reservation in [Kept, Nothing] {
        let mut refused = [0; 3];
        for free in (0..3_000).step_by(20) {
            let what = format!("{reservation:?}, {free} bytes");
            let (disk, open) = limited_disk(Fs::new(), config(10, 5));
            disk.set_reservation(reservation);
            let mut e = open();
            let payload = |seq: u64| vec![u8::try_from(seq).unwrap(); 50];
            let send = |e: &mut TestEngine<_>, seq| {
                let identity = DedupRequest {
                    producer_id: b"p",
                    epoch: 0,
                    msg_id: b"",
                    seq: Some(seq),
                };
                e.append_no_sync_dedup(&append_at(&payload(seq)), Some(identity))
            };
            disk.set_free(free);
            let mut next = 0;
            while next < 10 {
                match send(&mut e, next) {
                    Ok(stored) => assert_eq!(stored, AppendOutcome::Appended(Offset::new(next))),
                    Err(error) => {
                        assert!(error.is_at_capacity(), "{what}: {error}");
                        break;
                    }
                }
                next += 1;
            }
            if next > 0 && next < 9 {
                let early = send(&mut e, next + 1).unwrap();
                assert_eq!(
                    early,
                    AppendOutcome::OutOfOrder { expected: next },
                    "{what}"
                );
            }
            e.commit_batch().unwrap();
            refused[usize::from(next > 0) + usize::from(next == 10)] += 1;

            disk.set_free(PLENTY);
            for seq in next..10 {
                let stored = send(&mut e, seq).unwrap();
                assert_eq!(stored, AppendOutcome::Appended(Offset::new(seq)), "{what}");
            }
            e.commit_batch().unwrap();
            drop(e);
            let mut e = open();
            for seq in 0..10 {
                let again = send(&mut e, seq).unwrap();
                assert_eq!(again, AppendOutcome::Duplicate(Offset::new(9)), "{what}");
            }
            assert_eq!(
                stored(&e),
                (0..10).map(payload).collect::<Vec<_>>(),
                "{what}"
            );
        }
        // The first message was refused, a later one, or none.
        assert!(
            refused.iter().all(|count| *count > 5),
            "{reservation:?}: {refused:?}"
        );
    }
}

/// A dead letter has the message as its producer has sent it.
#[test]
fn a_dead_letter_shows_no_number() {
    let letters = [false, true].map(|has_number| {
        let disk = Fs::new();
        let mut e = start(&disk, &config_with_fan_out(5, &["first", "second"]));
        let sent = Append {
            headers: b"hd",
            ..part_keyed(b"key", b"payload")
        };
        if has_number {
            append(&mut e, b"p", 0, &sent);
        } else {
            e.append_no_sync(&sent).unwrap();
        }
        e.commit_batch().unwrap();
        let token = message(e.poll_now_in("w").unwrap()).token;
        assert_eq!(e.term_in("w", &token).unwrap(), AckResult::Acked);
        drop(e);
        ["first", "second"].map(|target| {
            let letters = ironbus_storage::dlq::read_dead_letter_entries(&disk, target).unwrap();
            assert_eq!(letters.len(), 1);
            assert_eq!(letters[0].headers, b"hd");
            letters
        })
    });
    assert_eq!(letters[0], letters[1]);
}

/// With encryption at rest, the number is encrypted together with the headers. The broker finds it after a crash all the
/// same, and consumers do not get it.
#[cfg(feature = "encryption")]
#[test]
fn a_number_is_encrypted_with_its_message() {
    use ironbus_storage::crypto::{AeadKey, AeadSuite, KeyRing, SegmentCrypto};

    let disk = Fs::new();
    let start = || {
        let key = || AeadKey::from_bytes([3; 32]);
        let crypto = SegmentCrypto::new(AeadSuite::ChaCha20Poly1305, 7, key());
        let mut ring = KeyRing::new();
        ring.insert(7, key());
        let (crypto, ring) = (Some(Arc::new(crypto)), Some(Arc::new(ring)));
        let clock = Arc::new(ManualClock::new());
        Engine::open_encrypted(disk.clone(), clock, config(10, 5), crypto, ring).unwrap()
    };
    let sent = Append {
        headers: b"hd",
        ..append_at(b"payload")
    };
    for is_repeated in [false, true] {
        let mut e = start();
        let outcome = append(&mut e, b"billing", 0, &sent);
        let is_known =
            matches!(outcome, AppendOutcome::Duplicate(offset) if offset == Offset::ZERO);
        assert_eq!(is_known, is_repeated, "{outcome:?}");
        e.commit_batch().unwrap();
    }
    let segment = disk.open(&segment_file_name(0)).unwrap().snapshot();
    assert!(!segment.windows(7).any(|bytes| bytes == b"billing"));

    let mut e = start();
    assert_eq!(stored(&e), [b"payload"]);
    let record = message(e.poll_now_in("w").unwrap()).record;
    assert_eq!(record.headers, &b"hd"[..]);
}

/// Without a number there is nothing to remember, and so no file for it.
#[test]
fn only_numbered_messages_make_files() {
    let disk = Fs::new();
    let mut e = start(&disk, &config(10, 5));
    let has_file = || {
        disk.list()
            .unwrap()
            .iter()
            .any(|f| f.starts_with("producer"))
    };
    e.produce(&append_at(b"without a number")).unwrap();
    e.checkpoint_all_groups().unwrap();
    assert!(!has_file());
    append(&mut e, b"p", 0, &append_at(b"with a number"));
    assert!(has_file());

    // At a stop, they get what the next start needs.
    let files =
        || ["producers-0.ckpt", "producers-1.ckpt"].map(|f| disk.open(f).unwrap().snapshot());
    let before = files();
    e.checkpoint_all_groups().unwrap();
    assert_ne!(files(), before);
}

/// A commit that was refused can be followed by a rollback. Then nothing is left of the transaction.
#[test]
fn a_rollback_after_a_refused_commit_leaves_nothing() {
    let (disk, open) = limited_disk(Fs::new(), config(10, 5));
    let mut e = open();
    prepare(&mut e, b"id", b"never stored");
    disk.set_free(0);
    let refused = e.txn_commit(b"id");
    assert!(refused.is_err_and(|e| e.is_at_capacity()));
    disk.set_free(PLENTY);
    e.txn_rollback(b"id").unwrap();
    assert_eq!(e.producer_seq_count(), 0);
    assert_eq!(e.log.next_offset(), Offset::ZERO);
}

/// The last message of a producer: its number, and where it is.
type Last = Option<(u64, Offset)>;

/// Five producers, and what the broker has to know of them. A message says who has sent it, and which one it is.
struct Producers<'a> {
    e: TestEngine<Fs>,
    disk: Fs,
    config: EngineConfig,
    compaction: CompactionConfig,
    rng: SplitMix64,
    /// The longer the ids, the less often the broker saves the numbers.
    id_len: usize,
    last: [Last; 5],
    /// The same without the messages that the broker has not confirmed yet.
    confirmed: [Last; 5],
    seen: &'a mut Seen,
}

/// How often the interesting things have happened.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    /// A producer had no answer before a crash, but its message was stored.
    stored: u32,
    /// It was not stored.
    lost: u32,
    /// A message came again after it had been deleted from the log.
    deleted: u32,
    /// The log had a gap, because a message was replaced by a later one with its key.
    compacted: u32,
}

impl Producers<'_> {
    fn new(seed: u64, cases: &mut Seen) -> Producers<'_> {
        let mut rng = SplitMix64::new(seed);
        let mut either = |a, b| if rng.next_u64() % 2 == 0 { a } else { b };
        let config = EngineConfig {
            log: LogConfig {
                max_segment_bytes: either(400, 2_000),
                max_total_bytes: either(0, 6_000),
                ..LogConfig::default()
            },
            max_messages: either(0, 15),
            disk_full_policy: DiskFullPolicy::DropOldest,
            ..config(10, 5)
        };
        let is_compacted = either(0, 1) == 1;
        let id_len = if either(0, 1) == 1 { 3 } else { 250 };
        let disk = Fs::new();
        let mut producers = Producers {
            e: start(&disk, &config),
            disk,
            config,
            compaction: CompactionConfig::default(),
            rng,
            id_len,
            last: [None; 5],
            confirmed: [None; 5],
            seen: cases,
        };
        if is_compacted {
            producers.compaction = CompactionConfig::enabled();
        }
        producers.start();
        producers
    }

    fn start(&mut self) {
        self.e = start(&self.disk, &self.config);
        self.e.set_compaction_config(self.compaction);
    }

    fn below(&mut self, limit: usize) -> usize {
        usize::try_from(self.rng.next_u64() % limit as u64).unwrap()
    }

    /// A producer sends this one of its messages. The broker has to store it if it is the next one, and only then.
    fn send(&mut self, producer: usize, seq: u64) {
        let end = self.e.log.next_offset();
        let expected = match self.last[producer] {
            Some((last, offset)) if seq <= last => AppendOutcome::Duplicate(offset),
            Some((last, _)) if seq > last + 1 => AppendOutcome::OutOfOrder { expected: last + 1 },
            _ => AppendOutcome::Appended(end),
        };
        let id = u8::try_from(producer).unwrap();
        let payload = [&[id], &seq.to_le_bytes()[..]].concat();
        let message = Append {
            key: &[id, u8::try_from(seq % 3).unwrap()],
            ..append_at(&payload)
        };
        let outcome = append(&mut self.e, &vec![id; self.id_len], seq, &message);
        assert_eq!(outcome, expected, "message {seq} of producer {producer}");
        if outcome == AppendOutcome::Appended(end) {
            self.last[producer] = Some((seq, end));
        }
    }

    /// Some of the producers send new messages. The later ones have much less to say.
    fn publish(&mut self) {
        for producer in 0..self.last.len() {
            if self.below(1 + 4 * producer) == 0 {
                let next = self.last[producer].map_or(0, |(last, _)| last + 1);
                for seq in next..=next + self.below(3) as u64 {
                    self.send(producer, seq);
                }
            }
        }
    }

    fn confirm(&mut self) {
        self.e.commit_batch().unwrap();
        self.confirmed = self.last;
    }

    /// A producer sends an old message again, or leaves one out.
    fn send_any(&mut self) {
        let producer = self.below(self.last.len());
        if let Some((last, offset)) = self.last[producer] {
            let seq = (last + 2).saturating_sub(self.below(5) as u64);
            if seq != last + 1 {
                self.send(producer, seq);
                self.seen.deleted += u32::from(offset < self.e.log.earliest_offset());
            }
        }
    }

    /// The broker ends and starts again. It only has to know what it has confirmed, and what is in the log.
    fn restart(&mut self) {
        match self.below(4) {
            0 => {
                self.confirm();
                self.e.checkpoint_all_groups().unwrap();
            }
            1 => {
                let written = self.rng.next_u64();
                self.disk.simulate_power_loss_with(written);
            }
            _ => {}
        }
        self.start();
        let sent = std::mem::replace(&mut self.last, self.confirmed);
        for (producer, seq, offset) in self.messages() {
            if self.last[producer].map_or(true, |(last, _)| last < seq) {
                self.last[producer] = Some((seq, offset));
            }
        }
        for producer in 0..sent.len() {
            self.seen.stored += u32::from(self.last[producer] != self.confirmed[producer]);
            self.seen.lost += u32::from(self.last[producer] != sent[producer]);
        }
        self.confirmed = self.last;
    }

    /// The messages in the log: who has sent them, which ones they are, and where they are.
    fn messages(&self) -> Vec<(usize, u64, Offset)> {
        let first = self.e.log.earliest_offset();
        let records = self.e.log.read_range(first, usize::MAX, None).unwrap();
        let message = |record: &OwnedRecord| {
            let (producer, seq) = record.payload.split_first().unwrap();
            let seq = u64::from_le_bytes(seq.try_into().unwrap());
            (usize::from(*producer), seq, record.offset)
        };
        records.iter().map(message).collect()
    }

    /// No message is there twice, and those of each producer are in their order.
    fn check(&mut self) {
        let messages = self.messages();
        let mut before = [None; 5];
        for (producer, seq, _) in &messages {
            let last = before[*producer].replace(*seq);
            assert!(last < Some(*seq), "producer {producer}: {last:?}, {seq}");
        }
        let has_gap = messages
            .windows(2)
            .any(|w| w[0].2.checked_next() != Some(w[1].2));
        self.seen.compacted += u32::from(has_gap);
    }
}

/// Five producers number their messages. Meanwhile the broker crashes, deletes messages and compacts its log.
#[test]
fn every_message_is_stored_once() {
    let mut seen = Seen::default();
    for seed in 0..200 {
        let mut producers = Producers::new(seed, &mut seen);
        for _ in 0..150 {
            match producers.below(10) {
                0 => producers.restart(),
                1 | 2 => {
                    producers.publish();
                    producers.restart();
                }
                3..=5 => producers.send_any(),
                _ => {
                    producers.publish();
                    producers.confirm();
                }
            }
            producers.check();
        }
    }
    let Seen {
        stored,
        lost,
        deleted,
        compacted,
    } = seen;
    assert!(
        stored.min(lost).min(deleted).min(compacted) > 500,
        "{seen:?}"
    );
}
