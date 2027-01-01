// SPDX-License-Identifier: MIT OR Apache-2.0
//! Consumer groups. Each of them gets every message that the broker has confirmed, until it has confirmed the message itself, or the
//! message is among the dead letters.

use super::*;
use ironbus_proto::message::AckOp;
use ironbus_storage::dlq::{read_dead_letter_entries, DLQ_SUBDIR};
use ironbus_storage::sim::seeds;
use std::collections::{BTreeMap, BTreeSet};

/// They read the same stream.
const GROUPS: [&str; 2] = ["first", "second"];

/// How often a message can be delivered.
const MAX_DELIVER: u32 = 3;

/// A message that a consumer has got.
struct Held {
    number: u32,
    token: LeaseToken,
    since: u64,
    /// Before that, nobody else gets it.
    until: u64,
}

#[derive(Default)]
struct Group {
    held: Vec<Held>,
    /// Where the messages are that it has got.
    places: BTreeMap<u32, u64>,
    /// It is done with these, as far as the broker has to know it: they cannot come again.
    done: BTreeSet<u32>,
    /// The same when the broker has last saved that. After a crash, only these cannot come again.
    saved: BTreeSet<u32>,
    /// How many of them the file of the position has, as far as the broker knows.
    on_disk: u64,
    /// It was done with these once.
    ever_done: BTreeSet<u32>,
    /// The broker has said that these are among the dead letters.
    dead: BTreeSet<u32>,
    /// A consumer does not want to get these again before that.
    put_off: BTreeMap<u32, u64>,
    /// How often its consumers have got each message.
    deliveries: BTreeMap<u32, u32>,
    /// The same as the broker has counted it since it was started. After a crash, it can have forgotten some.
    counted: BTreeMap<u32, u32>,
    /// The same at the last save without an error. The broker does not forget that of a message that it was never done with.
    saved_counts: BTreeMap<u32, u32>,
}

impl Group {
    fn is_done_with(&mut self, number: u32) {
        self.done.insert(number);
        self.ever_done.insert(number);
    }

    /// The broker has saved all that the group is done with, or a part of it: what is before `end`, and maybe something after that.
    fn note_saved(&mut self, end: Option<u64>) {
        let is_saved = |number: &&u32| end.map_or(true, |end| self.places[*number] < end);
        self.saved = self.done.iter().filter(is_saved).copied().collect();
    }

    /// The broker has this message for a consumer, or for the dead letters. Returns whether it can do that now.
    fn can_get(&mut self, number: u32, now: u64) -> bool {
        let is_held = |held: &Held| held.number == number && held.until > now;
        let is_held = self.held.iter().any(is_held);
        self.held.retain(|held| held.number != number);
        let is_due = self.put_off.remove(&number).map_or(true, |at| at <= now);
        !is_held && is_due && !self.done.contains(&number)
    }
}

/// How often the interesting things have happened.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    /// A message came once more.
    again: u32,
    /// It came although the group had confirmed it, because the broker had ended before it could save that.
    after_confirmation: u32,
    dead: u32,
    /// A group had confirmed messages after others that it had not when the broker saved that.
    out_of_order: u32,
    /// The broker could not save all of that.
    partly_saved: u32,
    /// Messages that all groups had read were deleted.
    deleted: u64,
    /// The broker refused something after a fault.
    refused: u32,
    /// Messages were lost in front of others, before anybody had a confirmation for them.
    lost: u64,
}

/// What happens to one broker and the consumers.
struct Course<'a> {
    kind: Kind<Fs>,
    machine: Machine,
    e: TestEngine<Fs>,
    /// How many messages were sent. The content of each is its number.
    sent: u32,
    /// Those that the broker has confirmed, and where they are.
    confirmed: BTreeMap<u64, u32>,
    groups: [Group; 2],
    /// How often the broker could not save how far a group is.
    failures: u64,
    seen: &'a mut Seen,
}

fn number_of(record: &OwnedRecord) -> u32 {
    u32::from_le_bytes(record.payload[..].try_into().unwrap())
}

impl Course<'_> {
    fn new(kind: Kind<Fs>, seed: u64, counts: &mut Seen) -> Course<'_> {
        let (machine, e) = Machine::start(&kind, seed, |below| EngineConfig {
            log: LogConfig::new([300, 1_000, 10_000][below(3)]).unwrap(),
            delivery: DeliveryConfig::new(MAX_DELIVER, false, vec![]).unwrap(),
            max_in_flight: [1, 4, 20][below(3)],
            checkpoint_interval: [1, 5, 1_000][below(3)],
            max_messages: [0, 10][below(2)],
            max_retained_bytes: [0, 500][below(2)],
            ..config(10, 5)
        });
        let mut course = Course {
            kind,
            machine,
            e,
            sent: 0,
            confirmed: BTreeMap::new(),
            groups: Default::default(),
            failures: 0,
            seen: counts,
        };
        // From now on, the broker knows them, and keeps messages for them.
        for at in 0..GROUPS.len() {
            assert!(!course.poll(at));
        }
        course
    }

    fn below(&mut self, end: usize) -> usize {
        self.machine.below(end)
    }

    fn now(&self) -> u64 {
        self.e.log.now_monotonic()
    }

    /// The broker could not do something. That only happens after something has failed.
    fn is_refused(&mut self, error: &EngineError) {
        assert!(self.machine.has_failed, "{}: {error}", self.kind.name);
        self.seen.refused += 1;
    }

    fn publish(&mut self) {
        let number = self.sent;
        self.sent += 1;
        match self.kind.publish(&mut self.e, number) {
            Ok(offset) => {
                let before = self.confirmed.insert(offset.get(), number);
                assert_eq!(before, None, "{}: {offset:?}", self.kind.name);
            }
            Err(error) => self.is_refused(&error),
        }
    }

    fn publish_elsewhere(&mut self) {
        if let Err(error) = publish_elsewhere(&mut self.e) {
            self.is_refused(&error);
        }
        if self.kind.name == "named" {
            // Maybe the stream that the groups read was closed.
            self.look_what_is_saved();
        }
    }

    /// A consumer of this group asks for a message. Returns whether there was something.
    fn poll(&mut self, at: usize) -> bool {
        let (name, now) = (self.kind.name, self.now());
        let polled = self
            .e
            .poll_group(&self.kind.group(GROUPS[at]), MemberId::default());
        let group = &mut self.groups[at];
        match polled {
            Ok(Poll::Message(d)) => {
                let number = number_of(&d.record);
                group.places.insert(number, d.record.offset.get());
                assert!(group.can_get(number, now), "{name}: {number}");
                let deliveries = group.deliveries.entry(number).or_default();
                *deliveries += 1;
                let most = MAX_DELIVER.min(*deliveries);
                assert!(d.deliveries <= most, "{name}: {number}, {}", d.deliveries);
                let before = group.counted.insert(number, d.deliveries);
                let least = group.saved_counts.get(&number).copied();
                let least = least.filter(|_| !group.ever_done.contains(&number));
                let is_right = match before {
                    Some(before) => d.deliveries == before + 1,
                    None => d.deliveries > least.unwrap_or(0),
                };
                let counts = format!("{before:?}, {least:?}, {}", d.deliveries);
                assert!(is_right, "{name}: {number}, {counts}");
                self.seen.after_confirmation += u32::from(group.ever_done.contains(&number));
                self.seen.again += u32::from(d.deliveries > 1);
                group.held.push(Held {
                    number,
                    token: d.token,
                    since: now,
                    until: now + self.machine.config.lease.visibility_nanos,
                });
            }
            Ok(Poll::Parked { record, .. }) => {
                let number = number_of(&record);
                group.places.insert(number, record.offset.get());
                assert!(group.can_get(number, now), "{name}: {number}");
                let deliveries = group.deliveries.get(&number);
                let is_right = deliveries.is_some_and(|count| *count >= MAX_DELIVER);
                assert!(is_right, "{name}: {number}, {deliveries:?}");
                group.is_done_with(number);
                group.dead.insert(number);
                self.seen.dead += 1;
            }
            // Some messages were deleted that the group had confirmed before a crash.
            Ok(Poll::Truncated {
                earliest_retained,
                skipped,
            }) => {
                let end = earliest_retained.get();
                for (offset, number) in self.confirmed.range(end - skipped..end) {
                    let is_done = group.ever_done.contains(number);
                    assert!(is_done, "{name}: {number} at {offset} is gone");
                }
            }
            // The power has failed while the disk was writing these, and it has some after them.
            Ok(Poll::Damaged(gap)) => {
                let mut lost = self.confirmed.range(gap.from.get()..gap.to.get());
                assert_eq!(lost.next(), None, "{name}: {gap:?}");
                self.seen.lost += gap.to.get() - gap.from.get();
            }
            Ok(Poll::Passed) => {}
            Ok(Poll::Idle) => return false,
            Ok(other) => panic!("{name}: {other:?}"),
            Err(error) => {
                self.is_refused(&error);
                return false;
            }
        }
        true
    }

    /// The consumer of this group does something with one of the messages that it has got.
    fn settle_one(&mut self, at: usize) {
        let count = self.groups[at].held.len();
        if count == 0 {
            return;
        }
        let which = self.below(count);
        let (op, delay_ms) = match self.below(10) {
            0 | 1 => (AckOp::Nack, 0),
            2 => (AckOp::Nack, 1),
            3 => (AckOp::Term, 0),
            4 => (AckOp::Progress, 0),
            _ => (AckOp::Ack, 0),
        };
        self.settle(at, which, op, delay_ms);
    }

    fn settle(&mut self, at: usize, which: usize, op: AckOp, delay_ms: u64) {
        let now = self.now();
        let mut held = self.groups[at].held.swap_remove(which);
        let number = held.number;
        let group = self.kind.group(GROUPS[at]);
        let member = MemberId::default();
        let settled = self.e.settle(&group, member, &held.token, op, delay_ms);
        let group = &mut self.groups[at];
        let lease = &self.machine.config.lease;
        let last = held.since + lease.hard_cap_nanos;
        match settled {
            Ok(Settled::Done) => match op {
                AckOp::Ack | AckOp::Term => group.is_done_with(number),
                AckOp::Nack => {
                    group.put_off.insert(number, now + delay_ms * 1_000_000);
                }
                AckOp::Progress => {
                    held.until = last.min(now + lease.visibility_nanos);
                    group.held.push(held);
                }
            },
            Ok(Settled::NoMoreTime) => {
                assert!(op == AckOp::Progress && now >= last, "{number}");
                group.held.push(held);
            }
            Ok(Settled::NotHeld) => assert!(held.until <= now, "{}: {number}", self.kind.name),
            Err(error) => self.is_refused(&error),
        }
    }

    /// The broker writes down what the groups have confirmed.
    fn save(&mut self) {
        match self.e.checkpoint_all_groups() {
            Ok(()) => {
                for group in &mut self.groups {
                    group.saved_counts.extend(&group.counted);
                }
            }
            Err(error) => self.is_refused(&error),
        }
        self.look_what_is_saved();
        // As long as nothing has failed, that is everything.
        for group in self.groups.iter().filter(|_| !self.machine.has_failed) {
            assert_eq!(group.saved, group.done, "{}", self.kind.name);
        }
    }

    /// The broker has maybe saved how far the groups are, or a part of it, whatever has failed meanwhile.
    fn look_what_is_saved(&mut self) {
        let failures = self.e.housekeeping_failures().positions;
        let has_failed = failures > std::mem::replace(&mut self.failures, failures);
        for (name, group) in GROUPS.iter().zip(&mut self.groups) {
            let known = self.e.groups_of(&self.kind.log_id());
            let known = known.and_then(|(groups, saved)| Some((groups.get(*name)?, saved)));
            let Some((known, saved)) = known else {
                // The stream is closed. Then the broker has saved everything.
                group.note_saved(None);
                continue;
            };
            let has_gaps = known.backlog.cursor().ahead_runs() > 0;
            self.seen.out_of_order += u32::from(has_gaps);
            // Whatever is saved now, it is not less than before.
            let (on_disk, least) = (known.on_disk, group.saved.len());
            let is_enough = on_disk >= least as u64;
            assert!(is_enough, "{}: {on_disk}, {least}", self.kind.name);
            let is_new = on_disk != std::mem::replace(&mut group.on_disk, on_disk);
            if known.unsaved() == 0 {
                group.note_saved(None);
            } else if is_new || has_failed {
                self.seen.partly_saved += 1;
                let end = saved.get(*name).copied().unwrap_or(0);
                group.note_saved(Some(end));
            }
        }
    }

    fn wait(&mut self, nanos: u64) {
        self.e.log.clock_clone().advance_monotonic_nanos(nanos);
        self.e.do_what_is_due();
    }

    /// The consumer of this group gets some messages, and confirms all that it has.
    fn catch_up(&mut self, at: usize) {
        for _ in 0..self.below(12) {
            self.poll(at);
            self.confirm_all(at);
        }
    }

    /// The consumer of this group gets more messages, and confirms every second one that it has. The more gaps there are, the longer is a
    /// save.
    fn make_gaps(&mut self, at: usize) {
        for _ in 0..10 {
            self.poll(at);
        }
        for which in (0..self.groups[at].held.len()).rev().step_by(2) {
            self.settle(at, which, AckOp::Ack, 0);
        }
        if self.below(3) == 0 {
            self.machine.fail_soon();
        }
        match self.below(3) {
            0 => self.save(),
            1 => self.publish_elsewhere(),
            _ => {}
        }
    }

    fn confirm_all(&mut self, at: usize) {
        for _ in 0..self.groups[at].held.len() {
            self.settle(at, 0, AckOp::Ack, 0);
        }
    }

    fn do_something(&mut self) {
        let at = self.below(GROUPS.len());
        match self.below(17) {
            0..=3 => {
                for _ in 0..=self.below(6) {
                    self.publish();
                }
            }
            4 => self.publish_elsewhere(),
            5..=7 => {
                for _ in 0..=self.below(8) {
                    self.poll(at);
                }
            }
            8 | 9 => self.settle_one(at),
            10 => self.make_gaps(at),
            11 | 12 => self.catch_up(at),
            13 => self.wait(10),
            14 => self.wait(2_000_000),
            _ => self.save(),
        }
    }

    fn restart(&mut self) {
        self.e = self.machine.start_again();
        self.failures = 0;
        for group in &mut self.groups {
            group.held.clear();
            group.put_off.clear();
            group.counted.clear();
            group.done = group.saved.clone();
        }
    }

    /// The dead letters: the group that has given up a message, and which one.
    fn dead_letters(&self) -> Vec<(String, u32)> {
        let root = self.e.log.filesystem();
        let stream = |streams: &str| {
            let streams = root.subdir(streams).unwrap();
            let name = stream_subdir_name(self.kind.stream);
            streams.subdir(&name).unwrap()
        };
        let dir = match self.kind.name {
            "default" => root.clone(),
            "partitioned" => stream("pstreams").subdir("p-00000001").unwrap(),
            "priority" => stream("prstreams").subdir("p-00000000").unwrap(),
            _ => stream("streams"),
        };
        let entries = read_dead_letter_entries(&dir, DLQ_SUBDIR).unwrap();
        let entries = entries.into_iter().map(|entry| {
            let number = u32::from_le_bytes(entry.payload[..].try_into().unwrap());
            (entry.group, number)
        });
        entries.collect()
    }

    fn run(&mut self) {
        for _ in 0..150 {
            match self.below(25) {
                0 => {
                    self.save();
                    self.restart();
                }
                1 | 2 => {
                    self.machine.stop_soon();
                    for _ in 0..4 {
                        self.do_something();
                    }
                    self.restart();
                }
                3 => self.machine.fail_soon(),
                4 => {
                    let end = [100, 3_000][self.below(2)];
                    self.machine.fill(end);
                }
                5 => self.machine.make_room(),
                _ => self.do_something(),
            }
        }
        // Nothing fails any more, and the consumers take all that they can get.
        self.restart();
        let first = log_of(&self.kind, &mut self.e).unwrap().earliest_offset();
        self.seen.deleted += first.get();
        for at in 0..GROUPS.len() {
            // It also hears once of messages that are gone.
            for _ in 0..=self.sent + 1 {
                self.poll(at);
                self.confirm_all(at);
            }
            assert!(!self.poll(at), "{}", self.kind.name);
        }
        let dead = self.dead_letters();
        for (name, group) in GROUPS.iter().zip(&self.groups) {
            let missing = |number: &&u32| !group.ever_done.contains(*number);
            let missing: Vec<&u32> = self.confirmed.values().filter(missing).collect();
            assert!(
                missing.is_empty(),
                "{}, {name}: {missing:?}",
                self.kind.name
            );
            for number in &group.ever_done {
                let is_same = |(by, of): &&(String, u32)| by == name && of == number;
                let copies = dead.iter().filter(is_same).count();
                let is_right = copies == 1 || (copies == 0 && !group.dead.contains(number));
                assert!(is_right, "{}, {name}: {number}, {copies}", self.kind.name);
            }
        }
    }
}

#[test]
fn each_group_gets_every_message() {
    let (mut gaps, mut parts) = (0, 0);
    for name in KINDS {
        let mut seen = Seen::default();
        for seed in seeds(0..60) {
            Course::new(kind_called(name), seed, &mut seen).run();
        }
        println!("{name}: {seen:?}");
        let Seen {
            again,
            after_confirmation,
            dead,
            out_of_order,
            partly_saved,
            deleted,
            refused,
            lost,
        } = seen;
        let often = [again, after_confirmation, dead, out_of_order, refused];
        let least = often.into_iter().min();
        assert!(least > Some(20) && deleted > 20, "{name}: {seen:?}");
        gaps += lost;
        parts += partly_saved;
    }
    assert!(gaps > 5 && parts > 5, "{gaps}, {parts}");
}
