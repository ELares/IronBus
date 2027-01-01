// SPDX-License-Identifier: MIT OR Apache-2.0
//! New streams. Once the broker has said that one is there, it stays there, with its partitions or levels, with its subject, and with all
//! messages that the broker has confirmed.

use super::*;
use ironbus_core::partition::partition_for_key;
use ironbus_storage::sim::seeds;

/// How the messages of a stream are divided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Whole,
    Partitions,
    Levels,
}

/// How many partitions or levels a stream has.
const PARTS: u32 = 2;

/// What the broker has said about a stream.
struct Known {
    name: &'static str,
    layout: Layout,
    /// It is there.
    is_there: bool,
    /// Its messages: the partition or level of each, its place there, and its number.
    messages: BTreeMap<(u32, u64), u32>,
    /// Whether its subject belongs to it. `None` if that is not known, because a request has failed.
    has_subject: Option<bool>,
}

/// How often the interesting things have happened.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    /// The broker had a stream that nobody had a confirmation for, because it was interrupted when it created that.
    unconfirmed: u32,
    messages: u32,
    /// The broker refused something after a fault.
    refused: u32,
}

/// What happens to one broker and its streams.
struct Course<'a> {
    machine: Machine,
    e: TestEngine<Fs>,
    /// How many messages were sent. Each has its number.
    sent: u32,
    streams: [Known; 3],
    seen: &'a mut Seen,
}

fn subject_of(name: &str) -> String {
    format!("of.{name}")
}

impl Course<'_> {
    fn new<'a>(kind: &Kind<Fs>, seed: u64, counts: &'a mut Seen) -> Course<'a> {
        let (machine, e) = Machine::start(kind, seed, |below| EngineConfig {
            log: LogConfig::new([300, 1_000, 10_000][below(3)]).unwrap(),
            ..config(10, 5)
        });
        // In a log that all streams share, none has parts.
        let parts = match kind.storage_mode {
            StorageMode::SharedWal => [Layout::Whole; 3],
            StorageMode::PerStreamLogs => [Layout::Whole, Layout::Partitions, Layout::Levels],
        };
        let known = |name, layout| Known {
            name,
            layout,
            is_there: false,
            messages: BTreeMap::new(),
            has_subject: Some(false),
        };
        Course {
            machine,
            e,
            sent: 0,
            streams: [
                known("a", parts[0]),
                known("b", parts[1]),
                known("c", parts[2]),
            ],
            seen: counts,
        }
    }

    fn below(&mut self, end: usize) -> usize {
        self.machine.below(end)
    }

    /// A request was refused. That only happens after something has failed.
    fn is_refused(&mut self, error: &EngineError) {
        assert!(self.machine.has_failed, "{error}");
        self.seen.refused += 1;
    }

    fn declare(&mut self, at: usize) {
        let Known { name, layout, .. } = self.streams[at];
        let declared = match layout {
            Layout::Whole => self.e.declare_stream(name),
            Layout::Partitions => self.e.declare_partitioned_stream(name, PARTS),
            Layout::Levels => self.e.declare_priority_stream(name, PARTS),
        };
        match declared {
            Ok(_) => self.streams[at].is_there = true,
            Err(error) => self.is_refused(&error),
        }
    }

    /// The first message of a stream creates it, unless it has parts.
    fn publish(&mut self, at: usize) {
        let Known {
            name,
            layout,
            is_there,
            ..
        } = self.streams[at];
        if layout != Layout::Whole && !is_there {
            return;
        }
        let number = self.sent;
        self.sent += 1;
        let key = number.to_le_bytes();
        let payload = [&[u8::try_from(at).unwrap()], &key[..]].concat();
        let message = Append {
            key: &key,
            ..append_at(&payload)
        };
        let (part, priority) = match layout {
            Layout::Whole => (0, 0),
            Layout::Partitions => {
                let count = PartitionCount::new(PARTS).unwrap();
                (partition_for_key(&key, count).get(), 0)
            }
            Layout::Levels => (number % PARTS, u8::try_from(number % PARTS).unwrap()),
        };
        match self
            .e
            .produce_in_stream_prioritized(name, &message, priority)
        {
            Ok(offset) => {
                let known = &mut self.streams[at];
                known.is_there = true;
                let before = known.messages.insert((part, offset.get()), number);
                assert_eq!(before, None, "{name}: {offset:?}");
                self.seen.messages += 1;
            }
            Err(error) => self.is_refused(&error),
        }
    }

    /// Gives the stream its subject, or takes it away.
    fn change_subject(&mut self, at: usize, has_subject: bool) {
        let Known {
            name,
            layout,
            is_there,
            ..
        } = self.streams[at];
        if layout != Layout::Whole && !is_there {
            return;
        }
        let subject = subject_of(name);
        let changed = if has_subject {
            self.e.bind_subject(name, &subject).map(drop)
        } else {
            self.e.unbind_subject(name, &subject)
        };
        match changed {
            Ok(()) => {
                let known = &mut self.streams[at];
                known.has_subject = Some(has_subject);
                // This also creates it.
                known.is_there |= has_subject;
            }
            Err(EngineError::SubjectNotBound { .. }) => {
                assert!(
                    !has_subject && self.streams[at].has_subject != Some(true),
                    "{name}"
                );
                self.streams[at].has_subject = Some(false);
            }
            Err(error) => {
                self.streams[at].has_subject = None;
                self.is_refused(&error);
            }
        }
    }

    /// The messages that are in a stream.
    fn messages(&mut self, at: usize) -> Result<BTreeMap<(u32, u64), u32>, EngineError> {
        let Known { name, layout, .. } = self.streams[at];
        let id = StreamId::named(name).unwrap();
        let of_this = |record: &OwnedRecord| {
            let (stream, number) = record.payload.split_first()?;
            let number = u32::from_le_bytes(number.try_into().ok()?);
            (usize::from(*stream) == at).then_some((record.offset.get(), number))
        };
        let of_log = |log: &Log<Fs, Arc<ManualClock>>| {
            let records = numbered::read_all(log).0;
            records.iter().filter_map(of_this).collect::<Vec<_>>()
        };
        if let Some(shared) = self.e.shared_wal.as_ref() {
            // There, each stream counts its own messages.
            let messages = of_log(shared.shared_log()).into_iter().zip(0..);
            return Ok(messages
                .map(|((_, number), offset)| ((0, offset), number))
                .collect());
        }
        if layout == Layout::Whole {
            self.e.ensure_named_stream_open(&id)?;
            let messages = of_log(self.e.streams.get(&id).unwrap()).into_iter();
            return Ok(messages
                .map(|(offset, number)| ((0, offset), number))
                .collect());
        }
        let stream = &self.e.partitioned[&id];
        let parts = (0..PARTS).flat_map(|part| {
            let log = stream.partition(PartitionIndex::new(part)).unwrap();
            of_log(log)
                .into_iter()
                .map(move |(offset, number)| ((part, offset), number))
        });
        Ok(parts.collect())
    }

    /// Everything that the broker has said is true.
    fn check(&mut self) {
        for at in 0..self.streams.len() {
            let Known {
                name,
                layout,
                is_there,
                has_subject,
                ..
            } = self.streams[at];
            if let Some(has_subject) = has_subject {
                let found = self.e.resolve_subject(&subject_of(name));
                let found = found.as_ref().map(StreamId::name);
                assert_eq!(found.ok(), has_subject.then_some(name));
            }
            if !is_there {
                self.seen.unconfirmed += u32::from(self.e.stream_exists(name));
                continue;
            }
            let parts = if layout == Layout::Whole { 1 } else { PARTS };
            assert_eq!(self.e.logs_of(name), parts, "{name}");
            let found = match self.messages(at) {
                Ok(found) => found,
                Err(error) => {
                    self.is_refused(&error);
                    continue;
                }
            };
            for (place, number) in &self.streams[at].messages {
                assert_eq!(found.get(place), Some(number), "{name}: {place:?}");
            }
        }
    }

    fn do_something(&mut self) {
        let at = self.below(self.streams.len());
        match self.below(14) {
            0..=2 => self.declare(at),
            3..=7 => self.publish(at),
            8 => self.change_subject(at, true),
            9 => self.change_subject(at, false),
            10 => self.check(),
            11 => {
                let nanos = [10, 20_000_000_000][self.below(2)];
                self.e.log.clock_clone().advance_monotonic_nanos(nanos);
                self.e.do_what_is_due();
            }
            _ => {
                if let Err(error) = self.e.checkpoint_all_groups() {
                    self.is_refused(&error);
                }
            }
        }
    }

    fn restart(&mut self) {
        self.e = self.machine.start_again();
        self.check();
    }

    /// Whatever has happened, the broker can create each stream after a restart, and nothing that it has found stands in the way.
    fn use_all(&mut self) {
        for at in 0..self.streams.len() {
            self.declare(at);
            self.publish(at);
            self.change_subject(at, true);
        }
        self.check();
    }

    fn run(&mut self) {
        for _ in 0..60 {
            match self.below(12) {
                0 => self.restart(),
                1..=3 => {
                    self.machine.stop_soon();
                    for _ in 0..4 {
                        self.do_something();
                    }
                    self.restart();
                }
                4 => self.machine.fail_soon(),
                5 => self.machine.fill(3_000),
                6 => self.machine.make_room(),
                _ => self.do_something(),
            }
        }
        self.restart();
        self.use_all();
    }
}

#[test]
fn a_new_stream_stays() {
    for name in ["default", "shared"] {
        let mut seen = Seen::default();
        for seed in seeds(0..150) {
            Course::new(&kind_called(name), seed, &mut seen).run();
        }
        println!("{name}: {seen:?}");
        let Seen {
            unconfirmed,
            messages,
            refused,
        } = seen;
        assert!(
            unconfirmed > 100 && messages > 1_000 && refused > 1_000,
            "{seen:?}"
        );
    }
}
