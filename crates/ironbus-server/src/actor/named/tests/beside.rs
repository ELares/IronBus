// SPDX-License-Identifier: MIT OR Apache-2.0
//! Another thread does the syncs for named streams, and the actor goes on.

use super::*;
use crate::actor::tests::{direct_engine, held_flusher, HeldFlusher};
use crate::actor::{process_publish, EngineAccess, Pipeline, ProduceCapGate};
use crate::engine::Destination;
use crate::flusher::{sync_files, SLOW_SYNC_NANOS};
use std::collections::VecDeque;
use std::sync::mpsc::Sender;

type Actor = Engine<Fs, ManualClock>;

const QUICK: u64 = SLOW_SYNC_NANOS - 1;
const HOUR: u64 = 3_600_000_000_000;
const A: Place = ("a", 0);
const B: Place = ("b", 0);
const DEFAULT: Place = ("", 0);

impl Broker {
    /// Lets the actor do something, but does not wait for ever.
    fn ask<T: Send + 'static>(&self, question: impl FnOnce(&mut Actor) -> T + Send + 'static) -> T {
        let (reply, answer) = sync_channel(1);
        let job = move |e: &mut Actor| {
            let _ = reply.send(question(e));
        };
        self.handle.tx.send(Command::Run(Box::new(job))).unwrap();
        answer.recv_timeout(Duration::from_secs(20)).unwrap()
    }

    /// Publishes a message, and returns while its sync runs. That one only ends when the gate is opened.
    fn begin_sync(&self, place: Place, number: u8) -> Outcome {
        // The actor would do a quick one itself.
        self.ask(|e| e.set_named_sync_nanos(SLOW_SYNC_NANOS));
        self.control.close_sync_gate();
        let outcome = self.publish(place, append(&[number]));
        self.control.wait_for_sync_gate_entered(1);
        outcome
    }
}

fn is_stored(outcome: &Outcome) -> bool {
    match answer(outcome) {
        ProduceOutcome::Appended(_) => true,
        ProduceOutcome::Failed(EngineError::StreamUnavailable { .. }) => false,
        other => panic!("{other:?}"),
    }
}

/// The numbers of the messages in the stream `name`.
fn stored_in<'s>(name: &str, stored: &'s [(&str, Vec<u8>)]) -> &'s [u8] {
    let stream = stored.iter().find(|(stream, _)| *stream == name);
    &stream.unwrap().1
}

/// While the disk syncs, the actor goes on with all other requests, and also writes the messages that come. The next commit is
/// for them.
#[test]
fn a_commit_does_not_hold_up_other_requests() {
    for setup in setups(DurabilityLevel::Sync) {
        if setup.name == "one open stream" {
            continue; // Closing a stream needs a sync, and waits for it.
        }
        let broker = Broker::start(&setup);
        let before = broker.control.sync_count();
        let mut outcomes = vec![broker.begin_sync(A, 1)];
        for number in 2..=3 {
            let places = setup.places.iter().filter(|place| !place.0.is_empty());
            outcomes.extend(places.map(|&place| broker.publish(place, append(&[number]))));
            broker.ask(|_| ());
            assert!(outcomes.iter().all(|outcome| outcome.try_recv().is_err()));
        }
        broker.control.open_sync_gate();
        assert!(outcomes.iter().all(is_stored));
        let syncs = broker.control.sync_count() - before;
        assert_eq!(syncs, 1 + setup.logs, "{}", setup.name);
        let stored = broker.after_power_loss(&setup);
        assert_eq!(stored_in("a", &stored), [0, 0, 1, 2, 3]);
        assert_eq!(stored_in("b", &stored), [0, 0, 2, 3]);
    }
}

/// If a sync fails, the messages that came for the same log in the meantime are not stored, either. The other logs go on.
#[test]
fn a_failed_sync_also_concerns_the_messages_after_it() {
    for setup in setups(DurabilityLevel::Sync) {
        if setup.name == "one open stream" {
            continue; // Closing the stream would fail, too.
        }
        let broker = Broker::start(&setup);
        let first = broker.begin_sync(A, 1);
        let later = [A, B].map(|place| broker.publish(place, append(&[2])));
        broker.ask(|_| ());
        broker.control.fail_sync_on(1);
        broker.control.open_sync_gate();
        assert!(!is_stored(&first));
        let has_own_log = setup.logs > 1;
        assert_eq!(later.map(|later| is_stored(&later)), [false, has_own_log]);
        assert!(is_stored(&broker.publish(DEFAULT, append(&[3]))));
        assert_eq!(is_stored(&broker.publish(B, append(&[3]))), has_own_log);
        let stored = broker.after_power_loss(&setup);
        if has_own_log {
            assert_eq!(stored_in("b", &stored), [0, 0, 2, 3]);
        }
    }
}

/// A transaction syncs the log of its message itself, and so does the closing of a stream. That can be while the other thread
/// syncs the same log.
#[test]
fn a_commit_can_overlap_with_other_syncs_of_its_logs() {
    for setup in setups(DurabilityLevel::Sync) {
        let broker = Broker::start(&setup);
        let first = broker.begin_sync(A, 1);
        let (reply, stored) = sync_channel(2);
        let publish = move |e: &mut Actor| {
            for (stream, number) in [("b", 2), ("a", 3)] {
                let to = Destination {
                    stream,
                    ..Destination::default()
                };
                let stored = e.publish(&to, &append(&[number]).message(), None);
                let _ = reply.send(stored.is_ok());
            }
        };
        let job = Command::Run(Box::new(publish));
        broker.handle.tx.send(job).unwrap();
        let last = broker.publish(A, append(&[4]));
        broker.control.open_sync_gate();
        for _ in 0..2 {
            assert!(stored.recv_timeout(Duration::from_secs(20)).unwrap());
        }
        assert!(is_stored(&first) && is_stored(&last));
        let stored = broker.after_power_loss(&setup);
        assert_eq!(stored_in("a", &stored), [0, 0, 1, 3, 4], "{}", setup.name);
        assert_eq!(stored_in("b", &stored), [0, 0, 2], "{}", setup.name);
    }
}

/// A broker that stops waits for the commit that runs, and commits what came after it.
#[test]
fn a_stop_waits_for_the_commit_that_runs() {
    for setup in setups(DurabilityLevel::Sync) {
        // Otherwise the last connection has ended.
        for is_asked_to in [true, false] {
            let broker = Broker::start(&setup);
            let first = broker.begin_sync(A, 1);
            let second = broker.publish(A, append(&[2]));
            if is_asked_to {
                let stop = Command::Shutdown(sync_channel(1).0);
                broker.handle.tx.send(stop).unwrap();
            }
            let control = broker.control.clone();
            let stored = std::thread::scope(|scope| {
                scope.spawn(move || {
                    std::thread::sleep(Duration::from_millis(10));
                    control.open_sync_gate();
                });
                broker.after_power_loss(&setup)
            });
            assert!(is_stored(&first) && is_stored(&second));
            assert_eq!(stored_in("a", &stored), [0, 0, 1, 2], "{}", setup.name);
        }
    }
}

/// A sync that does not end is noticed, although the actor goes on.
#[test]
fn a_sync_that_hangs_is_noticed() {
    const BOUND: u64 = 1_000;
    let [setup, ..] = setups(DurabilityLevel::Sync);
    let broker = Broker::start(&setup);
    broker.handle.set_actor_watchdog_bound(BOUND);
    let too_late = broker.handle.now_monotonic_nanos() + BOUND + 2;
    let is_noticed = |now| broker.handle.actor_watchdog_overran(now);
    let outcome = broker.begin_sync(A, 1);
    // By then, the actor has nothing to do.
    std::thread::sleep(Duration::from_millis(20));
    assert!(is_noticed(too_late));
    assert!(!is_noticed(too_late - 2));
    broker.control.open_sync_gate();
    assert!(is_stored(&outcome));
    let mut is_over = |_| {
        std::thread::sleep(Duration::from_millis(1));
        !is_noticed(too_late)
    };
    assert!((0..5_000).any(&mut is_over));
}

/// `sync_max_dirty_bytes` also counts for all named streams together.
#[test]
fn the_engine_waits_if_too_many_bytes_do() {
    let [mut setup, ..] = setups(DurabilityLevel::Sync);
    setup.config.sync_max_dirty_bytes = 3;
    let broker = Broker::start(&setup);
    let mut outcomes = vec![broker.begin_sync(A, 1)];
    // There is room for two of these.
    outcomes.extend([A, B, A].map(|place| broker.publish(place, append(&[2]))));
    let (reply, answer) = sync_channel(1);
    let job = move |_: &mut Actor| {
        let _ = reply.send(());
    };
    broker.handle.tx.send(Command::Run(Box::new(job))).unwrap();
    assert!(answer.recv_timeout(Duration::from_millis(50)).is_err());
    broker.control.open_sync_gate();
    assert!(answer.recv_timeout(Duration::from_secs(20)).is_ok());
    assert!(outcomes.iter().all(is_stored));
}

/// The end of a pass of the actor.
struct Pass<'a> {
    e: Actor,
    pipeline: Pipeline<'a, Fs, ManualClock>,
    named: NamedPublishes<'a, Fs>,
    commands: SyncSender<Command<Fs, ManualClock>>,
    rx: Receiver<Command<Fs, ManualClock>>,
    threads: Threads,
}

/// The two threads that do syncs. The test plays them.
struct Threads {
    for_default: HeldFlusher,
    jobs: Receiver<NamedFlushJob<<Fs as Filesystem>::File>>,
    results: Sender<Synced>,
}

fn with_pass(test: impl FnOnce(&mut Pass<'_>)) {
    let (for_default, req_tx, done_rx) = held_flusher();
    let (watchdog, clock) = (ActorWatchdog::new(0), ManualClock::new());
    let (cap_gate, queue_room) = (ProduceCapGate::new(0), QueueRoom::new(1 << 20));
    let pipeline = Pipeline {
        parked: VecDeque::new(),
        in_flight: None,
        patience: Patience::default(),
        next_seq: 0,
        req_tx: Some(req_tx),
        done_rx,
        flusher: None,
        max_dirty_bytes: 0,
        watchdog: &watchdog,
        clock: &clock,
        cap_gate: &cap_gate,
        queue_room: &queue_room,
    };
    let ((to_do, jobs), (results, done)) = (sync_channel(1), channel());
    let syncer = Syncer {
        jobs: to_do,
        results: done,
        thread: std::thread::spawn(|| ()),
    };
    let (commands, rx) = sync_channel(10);
    test(&mut Pass {
        e: direct_engine(),
        pipeline,
        named: NamedPublishes::with_thread(syncer, &watchdog, 3),
        commands,
        rx,
        threads: Threads {
            for_default,
            jobs,
            results,
        },
    });
}

impl Pass<'_> {
    /// Says how long a sync probably takes.
    fn expect(&mut self, nanos: u64) {
        self.e.set_last_fsync_nanos_for_test(nanos);
        self.e.set_named_sync_nanos(nanos);
        self.named.sync_nanos = nanos;
    }

    /// What the next sync for `place` waits for.
    fn patience(&mut self, place: Place) -> &mut Patience {
        if place == DEFAULT {
            &mut self.pipeline.patience
        } else {
            &mut self.named.patience
        }
    }

    /// Appends a message. Returns where its answer comes.
    fn publish(&mut self, place: Place) -> Outcome {
        let (publish, outcome) = message(place);
        process_publish(&mut self.e, &mut self.pipeline, &mut self.named, publish);
        outcome
    }

    /// Sends a message to the actor. It gets there at the end of this pass, or in the next one.
    fn send(&self, place: Place) -> Outcome {
        let (publish, outcome) = message(place);
        self.commands.send(Command::Publish(publish, 0)).unwrap();
        outcome
    }

    /// Finishes the pass, with another command in the queue or not. Returns whether the actor has taken that one.
    fn finish(&mut self, has_command: bool) -> bool {
        if has_command {
            let job = Command::Run(Box::new(|_: &mut Actor| ()));
            self.commands.send(job).unwrap();
        }
        let (e, named) = (&mut self.e, &mut self.named);
        let next = self.pipeline.finish_pass(e, named, &self.rx);
        // If it has nothing to wait for, it leaves the command there.
        let are_left = self.rx.try_iter().count();
        assert!(are_left == 0 || (has_command && next.is_none() && are_left == 1));
        next.is_some()
    }

    /// Lets the thread do its sync that is for `place`. There has to be one.
    fn sync(&self, place: Place) {
        if place == DEFAULT {
            return self.threads.for_default.complete_one_flight();
        }
        let (files, nanos) = self.threads.jobs.try_recv().unwrap();
        let mut synced = sync_files(&files, nanos);
        // As for the default stream, whatever the machine does.
        synced.nanos = 1_000;
        self.threads.results.send(synced).unwrap();
    }
}

fn message(place: Place) -> (Publish, Outcome) {
    let (reply, outcome) = sync_channel(1);
    let publish = Publish::WithReply {
        append: append(b"x"),
        to: Some(Box::new(to(place))),
        reply,
    };
    (publish, outcome)
}

fn has_answer(outcome: &Outcome) -> bool {
    match outcome.try_recv() {
        Ok(ProduceOutcome::Appended(_)) => true,
        Err(TryRecvError::Empty) => false,
        other => panic!("{other:?}"),
    }
}

/// The actor only does a sync itself if it is quick, and if there is nothing else to do. Another thread takes a moment to start.
#[test]
fn the_actor_only_does_a_single_quick_sync_itself() {
    let cases: [(u64, &[Place], bool, bool); 8] = [
        (QUICK, &[A], false, true),
        (QUICK, &[DEFAULT], false, true),
        (SLOW_SYNC_NANOS, &[A], false, false),
        (SLOW_SYNC_NANOS, &[DEFAULT], false, false),
        (QUICK, &[A, A], false, false),
        (QUICK, &[A, DEFAULT], false, false),
        (QUICK, &[A], true, false),
        (QUICK, &[DEFAULT], true, false),
    ];
    for (nanos, places, has_command, is_over) in cases {
        with_pass(|pass| {
            pass.expect(nanos);
            let outcomes: Vec<_> = places.iter().map(|&place| pass.publish(place)).collect();
            assert_eq!(pass.finish(has_command), has_command);
            if !is_over {
                assert!(!outcomes.iter().any(has_answer), "{places:?}");
                for place in places.iter().collect::<BTreeSet<_>>() {
                    pass.sync(*place);
                }
                assert!(!pass.finish(false));
            }
            assert!(outcomes.iter().all(has_answer), "{places:?}");
        });
    }
    // If the sync waits for a moment, there will probably be more messages.
    for place in [A, DEFAULT] {
        with_pass(|pass| {
            pass.expect(QUICK);
            pass.patience(place).wait_for(1, Instant::now(), HOUR, 1);
            let outcome = pass.publish(place);
            assert!(!pass.finish(false));
            assert!(!has_answer(&outcome));
            pass.sync(place);
            assert!(!pass.finish(false));
            assert!(has_answer(&outcome));
        });
    }
    // If a sync runs, there will soon be something to do.
    for (first, second) in [(A, DEFAULT), (DEFAULT, A)] {
        with_pass(|pass| {
            pass.expect(SLOW_SYNC_NANOS);
            let runs = pass.publish(first);
            pass.finish(false);
            pass.expect(QUICK);
            let next = pass.publish(second);
            pass.finish(false);
            assert!(!has_answer(&next));
            pass.sync(second);
            pass.finish(false);
            assert!(has_answer(&next) && !has_answer(&runs));
            pass.sync(first);
            pass.finish(false);
            assert!(has_answer(&runs));
        });
    }
}

/// While as many bytes wait for the disk as may do so, the next message is not appended.
#[test]
fn a_message_waits_until_there_is_room() {
    with_pass(|pass| {
        pass.expect(SLOW_SYNC_NANOS);
        let mut outcomes = Vec::new();
        // Each message has one byte, and three have room. Returns how many wait for their answer.
        let mut publish = |pass: &mut Pass<'_>| {
            outcomes.push(pass.publish(A));
            outcomes.retain(|outcome| !has_answer(outcome));
            outcomes.len()
        };
        assert_eq!([publish(pass), publish(pass)], [1, 2]);
        // The commit for these two has nothing to do with the limit.
        assert!(!pass.finish(false));
        assert_eq!(publish(pass), 3);
        // This message waits for that commit. After it, one starts for the third message. The test has to play the thread
        // before that.
        pass.sync(A);
        assert_eq!([publish(pass), publish(pass)], [2, 3]);
        pass.sync(A);
        assert_eq!(publish(pass), 3);
    });
}

/// If the thread is gone, nobody has synced the files. So no message counts as stored then.
#[test]
fn nothing_is_stored_without_the_thread() {
    with_pass(|pass| {
        pass.expect(SLOW_SYNC_NANOS);
        let first = pass.publish(A);
        assert!(!pass.finish(false));
        (pass.threads.jobs, pass.threads.results) = (sync_channel(1).1, channel().0);
        let second = pass.publish(B);
        assert!(!pass.finish(false));
        assert!(!is_stored(&first) && !is_stored(&second));
        // The default stream has another one.
        let other = pass.publish(DEFAULT);
        assert!(!pass.finish(false));
        pass.sync(DEFAULT);
        assert!(!pass.finish(false));
        assert!(has_answer(&other));
    });
}

/// If several messages are there, there will probably be more of them soon. A sync waits for these.
#[test]
fn a_sync_waits_for_the_rest_of_a_burst() {
    // Whether it does if so many messages are there, and if another sync runs or not.
    let waits = |place: Place, nanos: u64, count: usize, is_running: bool| {
        let mut waits = false;
        with_pass(|pass| {
            pass.expect(nanos);
            if is_running {
                pass.publish(place);
                assert!(!pass.finish(false));
                assert!(pass.pipeline.in_flight.is_some() || pass.named.is_running());
            }
            for _ in 0..count {
                pass.publish(place);
            }
            pass.finish(true);
            waits = pass.patience(place).may_wait();
        });
        waits
    };
    for place in [A, DEFAULT] {
        // The machine may take too long now and then.
        assert!((0..100).any(|_| waits(place, HOUR, 2, false)), "{place:?}");
        for (nanos, count, is_running) in [(HOUR, 1, false), (QUICK, 2, false), (HOUR, 2, true)] {
            let never = (0..20).all(|_| !waits(place, nanos, count, is_running));
            assert!(never, "{place:?} {nanos} {count} {is_running}");
        }
        with_pass(|pass| {
            pass.expect(HOUR);
            let mut outcomes = vec![pass.publish(place), pass.publish(place)];
            // It begins in a minute, so that the time plays no part.
            let later = Instant::now() + Duration::from_secs(60);
            pass.patience(place).wait_for_burst(later, HOUR, 2);
            outcomes.push(pass.send(place));
            // This other request does not end the wait.
            assert!(pass.finish(true));
            assert!(pass.patience(place).may_wait());
            pass.patience(place).has_started();
            // Nothing comes now, so it soon starts, and is for all of them.
            assert!(!pass.finish(false));
            pass.sync(place);
            assert!(!pass.finish(false));
            assert!(outcomes.iter().all(has_answer), "{place:?}");
        });
    }
}

/// A commit that has waited long enough does not wait for the rest of the queue, too.
#[test]
fn a_commit_starts_in_the_middle_of_a_long_pass() {
    for setup in setups(DurabilityLevel::Sync) {
        if setup.name == "one open stream" {
            continue; // To open a stream, another one has to be closed. That needs a sync, too.
        }
        let broker = Broker::start(&setup);
        let first = broker.begin_sync(A, 1);
        // So the next one waits for the producer that gets its answer now.
        std::thread::sleep(Duration::from_millis(2));
        broker.control.open_sync_gate();
        assert!(is_stored(&first));
        let (entered, release) = send_blocking_job(&broker.handle);
        entered.recv().unwrap();
        // It is back, and behind its message is a job that takes its time.
        let second = broker.publish(A, append(&[2]));
        let (has_started, seen) = sync_channel(1);
        let control = broker.control.clone();
        let before = control.sync_count();
        let job = move |_: &mut Actor| {
            let end = Instant::now() + Duration::from_secs(5);
            while control.sync_count() == before && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = has_started.send(control.sync_count() > before);
        };
        let job = Command::Run(Box::new(job));
        broker.handle.tx.send(job).unwrap();
        release.send(()).unwrap();
        let has_started = seen.recv_timeout(Duration::from_secs(20)).unwrap();
        assert!(has_started, "{}", setup.name);
        assert!(is_stored(&second));
    }
}

/// The messages for the default stream and those for the others may wait for producers that will soon be back. That does not
/// concern the others.
#[test]
fn nobody_waits_for_the_producers_of_others() {
    for (waits, other) in [(A, DEFAULT), (DEFAULT, A)] {
        with_pass(|pass| {
            pass.expect(SLOW_SYNC_NANOS);
            let waiting = pass.publish(waits);
            // Two are expected. The last sync ends in a minute, so that the time plays no part.
            let later = Instant::now() + Duration::from_secs(60);
            pass.patience(waits).wait_for(1, later, HOUR, 1);
            let first = pass.publish(other);
            assert!(pass.finish(true));
            pass.sync(other);
            let second = pass.publish(other);
            // This waits until the command is there, and meanwhile ends the sync and starts the next one.
            assert!(pass.finish(true));
            assert!(has_answer(&first));
            pass.sync(other);
            assert!(pass.finish(true));
            assert!(has_answer(&second) && !has_answer(&waiting));
            let expected = pass.publish(waits);
            assert!(!pass.finish(false));
            pass.sync(waits);
            assert!(!pass.finish(false));
            assert!(has_answer(&waiting) && has_answer(&expected));
        });
    }
}
