// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions. Whatever the broker has said about one stays true, and consumers get its message if it is committed, and only then.

use super::*;
use ironbus_core::txn::{TxnError, TxnOutcome, TxnState, DEFAULT_TXN_TIMEOUT_MS};
use ironbus_proto::message::TxnCheckDecision;
use ironbus_storage::sim::seeds;
use std::collections::BTreeSet;

/// The producers that are asked about a transaction.
const GROUP: &[u8] = b"group";

/// What the producer of a transaction knows about it.
#[derive(Clone, Copy, Debug, Default)]
struct Known {
    /// The broker has said that it is prepared.
    is_prepared: bool,
    /// The producer has asked for a commit, whatever the answer was.
    can_be_committed: bool,
    /// The producer has asked for a rollback, or it has been silent for too long.
    can_be_rolled_back: bool,
    /// What the broker has said about its end.
    outcome: Option<TxnOutcome>,
    /// When its time has begun, in milliseconds.
    since: u64,
}

/// How often the interesting things have happened.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    committed: u32,
    rolled_back: u32,
    /// Nobody has ended it in time.
    timed_out: u32,
    /// The producer got no answer to its commit, but the message is there.
    finished: u32,
    /// The broker refused something after a fault.
    refused: u32,
}

/// What happens to one broker and the producers.
struct Course<'a> {
    kind: Kind<Fs>,
    machine: Machine,
    e: TestEngine<Fs>,
    /// The transactions. The id and the message of each are its number.
    known: Vec<Known>,
    /// The last one for which a request has failed. Its producer tries again, or gives up.
    failed: Option<usize>,
    /// All of them. If that was a commit, streams without numbers ([`Course::has_numbers`]) can have the message all the same, and the next
    /// start does not know that (section 9.2 of `docs/RECOVERY.md`).
    unsure: BTreeSet<usize>,
    seen: &'a mut Seen,
}

fn id_of(number: usize) -> [u8; 4] {
    u32::try_from(number).unwrap().to_le_bytes()
}

impl Course<'_> {
    fn new(kind: Kind<Fs>, seed: u64, counts: &mut Seen) -> Course<'_> {
        let (machine, e) = Machine::start(&kind, seed, |below| EngineConfig {
            log: LogConfig::new([300, 1_000, 10_000][below(3)]).unwrap(),
            ..config(10, 5)
        });
        Course {
            kind,
            machine,
            e,
            known: Vec::new(),
            failed: None,
            unsure: BTreeSet::new(),
            seen: counts,
        }
    }

    fn below(&mut self, end: usize) -> usize {
        self.machine.below(end)
    }

    /// Whether the log of the stream says which transaction a message belongs to.
    fn has_numbers(&self) -> bool {
        ["default", "named"].contains(&self.kind.name)
    }

    fn now(&self) -> u64 {
        self.e.log.now_monotonic() / 1_000_000
    }

    /// One of the last transactions, or the one for which a request has failed. `None` if there is none yet.
    fn any(&mut self) -> Option<usize> {
        let back = self.below(6) + 1;
        let failed = self.failed.filter(|_| back <= 3);
        failed.or_else(|| self.known.len().checked_sub(back))
    }

    /// A request was refused. That only happens after something has failed.
    fn is_refused(&mut self, error: &EngineError) {
        assert!(self.machine.has_failed, "{}: {error}", self.kind.name);
        self.seen.refused += 1;
    }

    /// The broker has said what became of a transaction.
    fn learn(&mut self, number: usize, outcome: TxnOutcome) {
        let can_change = self.unsure.contains(&number) && !self.has_numbers();
        let known = &mut self.known[number];
        let is_possible = match outcome {
            TxnOutcome::Committed(_) => known.can_be_committed,
            TxnOutcome::RolledBack => known.can_be_rolled_back,
        };
        let is_new = known.outcome.map_or(true, |before| before == outcome);
        assert!(
            is_possible && (is_new || can_change),
            "{}, transaction {number}: {outcome:?}, {known:?}",
            self.kind.name
        );
        known.outcome = Some(outcome);
    }

    /// What the producer makes of an answer to one of its requests.
    fn hear(&mut self, number: usize, answer: Result<Option<TxnOutcome>, EngineError>) {
        match answer {
            Ok(Some(outcome))
            | Err(EngineError::Txn(
                TxnError::AlreadyResolved { outcome } | TxnError::TxnIdSpent { outcome },
            )) => self.learn(number, outcome),
            Ok(None) => self.known[number].is_prepared = true,
            Err(EngineError::Txn(TxnError::UnknownTxn)) => {
                assert!(
                    !self.known[number].is_prepared,
                    "transaction {number} is gone"
                );
            }
            Err(error) => {
                self.unsure.insert(number);
                self.failed = Some(number);
                self.is_refused(&error);
            }
        }
    }

    /// Mostly a new transaction. Otherwise a producer has got no answer, and tries it again.
    fn prepare(&mut self) {
        let number = match self.any() {
            Some(number) if self.below(4) == 0 => number,
            _ => {
                self.known.push(Known::default());
                self.known.len() - 1
            }
        };
        let id = id_of(number);
        let message = part_keyed(b"key", &id);
        let prepared = self.e.txn_prepare(&id, self.kind.stream, &message, GROUP);
        if prepared.is_ok() {
            self.known[number].since = self.now();
        }
        self.hear(number, prepared.map(|()| None));
    }

    fn commit(&mut self, number: usize) {
        self.known[number].can_be_committed = true;
        let offset = self.e.txn_commit(&id_of(number));
        // Either it has ended, or its producer has as much time again.
        self.known[number].since = self.now();
        let outcome = offset.map(|offset| Some(TxnOutcome::Committed(offset)));
        self.hear(number, outcome);
    }

    fn roll_back(&mut self, number: usize) {
        self.known[number].can_be_rolled_back = true;
        let result = self.e.txn_rollback(&id_of(number));
        self.hear(number, result.map(|()| Some(TxnOutcome::RolledBack)));
    }

    /// The broker asks about the transactions whose producers are silent, and gets some answers.
    fn answer(&mut self) {
        for id in self.e.txn_questions(GROUP) {
            let number = u32::from_le_bytes(id[..].try_into().unwrap()) as usize;
            let decision = match self.below(3) {
                0 => TxnCheckDecision::Commit,
                1 => TxnCheckDecision::Rollback,
                _ => TxnCheckDecision::Unknown,
            };
            let known = &mut self.known[number];
            known.can_be_committed |= decision == TxnCheckDecision::Commit;
            known.can_be_rolled_back |= decision == TxnCheckDecision::Rollback;
            let answer = self.e.txn_answer(&id, decision, GROUP);
            if decision == TxnCheckDecision::Commit {
                self.known[number].since = self.now();
            }
            if let Err(error) = answer {
                self.hear(number, Err(error));
            }
        }
    }

    /// Time goes by, and the broker ends the transactions that nobody else has ended.
    fn wait(&mut self, millis: u64) {
        self.e.log.clock_clone().advance_millis(millis);
        let now = self.now();
        for known in &mut self.known {
            known.can_be_rolled_back |= now - known.since >= DEFAULT_TXN_TIMEOUT_MS;
        }
        self.e.look_after_transactions();
        if !self.machine.has_failed {
            for (number, known) in self.known.iter().enumerate() {
                let is_over = now - known.since >= DEFAULT_TXN_TIMEOUT_MS;
                let is_open = self.state(number) == Some(TxnState::Open);
                assert!(
                    !(is_over && is_open),
                    "{}: {number} is still open",
                    self.kind.name
                );
            }
        }
    }

    fn do_something(&mut self) {
        let any = self.any();
        match (self.below(15), any) {
            (0..=3, _) | (_, None) => self.prepare(),
            (4..=7, Some(number)) => self.commit(number),
            (8..=9, Some(number)) => self.roll_back(number),
            (10, _) => self.answer(),
            (11, _) => {
                if let Err(error) = self.kind.publish(&mut self.e, u32::MAX) {
                    self.is_refused(&error);
                }
            }
            (12, _) => {
                if let Err(error) = publish_elsewhere(&mut self.e) {
                    self.is_refused(&error);
                }
            }
            (13, _) => self.wait(40_000),
            _ => self.wait(DEFAULT_TXN_TIMEOUT_MS / 2),
        }
    }

    fn restart(&mut self) {
        self.e = self.machine.start_again();
        for known in &mut self.known {
            known.since = 0;
        }
    }

    fn state(&self, number: usize) -> Option<TxnState> {
        let store = self.e.txn.as_ref()?;
        store.table().state(&id_of(number))
    }

    /// The messages of the stream that consumers can get, and where they are. `None` if the broker cannot open it.
    fn messages(&mut self) -> Option<Vec<(u32, Offset)>> {
        let is_shared = self.kind.name == "shared";
        let log = match log_of(&self.kind, &mut self.e) {
            Ok(log) => log,
            Err(error) => {
                self.is_refused(&error);
                return None;
            }
        };
        // A power failure can have taken some that nobody has confirmed, although the disk has later ones.
        let records = numbered::read_all(log).0;
        let numbers = records.iter().filter_map(|record| {
            // Those of the other stream are longer.
            let number = record.payload[..].try_into().ok()?;
            Some((u32::from_le_bytes(number), record.offset))
        });
        if !is_shared {
            return Some(numbers.collect());
        }
        // There, each stream counts its own messages.
        let offsets = (0..).map(Offset::new);
        Some(numbers.map(|(number, _)| number).zip(offsets).collect())
    }

    /// What the broker knows fits to what it has said, and to the messages in the stream.
    fn check(&mut self) {
        let Some(messages) = self.messages() else {
            return;
        };
        let has_numbers = self.has_numbers();
        for (number, known) in self.known.iter().enumerate() {
            let state = self.state(number);
            let places = messages.iter().filter(|(of, _)| *of as usize == number);
            let places: Vec<Offset> = places.map(|(_, offset)| *offset).collect();
            let is_right = match state {
                // If its message was refused, it does not have to be there.
                None => !known.is_prepared && places.is_empty(),
                Some(TxnState::Open) => known.outcome.is_none() && places.is_empty(),
                Some(TxnState::Stored(offset)) => known.can_be_committed && places == [offset],
                Some(TxnState::Ended(outcome)) => {
                    let is_possible = match outcome {
                        TxnOutcome::Committed(offset) => {
                            known.can_be_committed && places == [offset]
                        }
                        TxnOutcome::RolledBack => known.can_be_rolled_back && places.is_empty(),
                    };
                    is_possible && known.outcome.map_or(true, |known| known == outcome)
                }
            };
            let is_unsure = self.unsure.contains(&number) && !has_numbers;
            assert!(
                is_right || is_unsure,
                "{}, transaction {number}: {state:?}, its message is at {places:?}, {known:?}",
                self.kind.name
            );
        }
    }

    fn run(&mut self) {
        for _ in 0..60 {
            match self.below(12) {
                0 => self.restart(),
                1 | 2 => {
                    self.machine.stop_soon();
                    for _ in 0..3 {
                        self.do_something();
                    }
                    self.restart();
                }
                3 => self.machine.fail_soon(),
                4 => self.machine.fill(3_000),
                5 => self.machine.make_room(),
                _ => self.do_something(),
            }
            self.check();
        }
        // In the end, nothing stays open.
        self.restart();
        self.check();
        self.wait(DEFAULT_TXN_TIMEOUT_MS);
        self.check();
        assert_eq!(self.e.open_transactions(), 0, "{}", self.kind.name);
        for number in 0..self.known.len() {
            let Some(TxnState::Ended(outcome)) = self.state(number) else {
                continue;
            };
            let known = self.known[number];
            match outcome {
                TxnOutcome::Committed(_) => self.seen.committed += 1,
                TxnOutcome::RolledBack => self.seen.rolled_back += 1,
            }
            if known.outcome.is_none() {
                match outcome {
                    TxnOutcome::Committed(_) => self.seen.finished += 1,
                    TxnOutcome::RolledBack => self.seen.timed_out += 1,
                }
            }
            self.commit(number);
            self.roll_back(number);
        }
        self.check();
    }
}

#[test]
fn each_transaction_ends_one_way() {
    for name in KINDS {
        let mut seen = Seen::default();
        for seed in seeds(0..60) {
            Course::new(kind_called(name), seed, &mut seen).run();
        }
        println!("{name}: {seen:?}");
        let Seen {
            committed,
            rolled_back,
            timed_out,
            finished,
            refused,
        } = seen;
        let least = [committed, rolled_back, timed_out, finished, refused];
        assert!(least.iter().min() > Some(&20), "{name}: {seen:?}");
    }
}
