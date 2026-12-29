// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for producers that wait until a consumer has confirmed their message (level 2, #497).

use super::*;
use crate::engine::AckResult;
use std::cell::RefCell;
use std::sync::mpsc::SyncSender;

/// A broker whose consumer has confirmed each message in the default stream before the connection of its producer goes on. The
/// disk for the other streams is slow.
struct QuickConsumer {
    engine: DirectEngine<InMemoryFs, Arc<ManualClock>>,
    /// Where the outcome of the last message for another stream has to be sent.
    outcome: RefCell<Option<SyncSender<ProduceOutcome>>>,
}

impl QuickConsumer {
    fn new() -> QuickConsumer {
        let clock = Arc::new(ManualClock::new());
        QuickConsumer {
            engine: DirectEngine::new(engine_with(clock, 5)),
            outcome: RefCell::default(),
        }
    }
}

impl EngineAccess<InMemoryFs, Arc<ManualClock>> for QuickConsumer {
    fn produce(&self, append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
        let outcome = self.engine.produce(append);
        confirm_next(&self.engine);
        outcome
    }

    fn publish_to(
        &self,
        _to: OwnedDestination,
        _append: OwnedAppend,
    ) -> Result<ProduceSubmission, ActorGone> {
        let (submission, outcome) = ProduceSubmission::pending_for_test();
        self.outcome.replace(Some(outcome));
        Ok(submission)
    }

    fn with<R, J>(&self, job: J) -> Result<R, ActorGone>
    where
        R: Send + 'static,
        J: FnOnce(&mut Engine<InMemoryFs, Arc<ManualClock>>) -> R + Send + 'static,
    {
        self.engine.with(job)
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.engine.now_monotonic_nanos()
    }

    fn consumer_credit_caps(&self) -> (u32, u64) {
        self.engine.consumer_credit_caps()
    }
}

/// A consumer gets the next message and confirms it.
fn confirm_next(engine: &DirectEngine<InMemoryFs, Arc<ManualClock>>) {
    let mut e = engine.engine_mut();
    let Poll::Message(delivery) = e.poll_now().unwrap() else {
        panic!("there is a message");
    };
    assert_eq!(e.ack(&delivery.token), AckResult::Acked);
}

fn level_2(payload: &[u8]) -> Vec<u8> {
    let body = pub_body_with_flags(2 << PUB_FLAG_ACK_LEVEL_SHIFT, payload);
    frame(FrameType::Pub, &body)
}

#[test]
fn a_consumer_can_be_faster_than_the_connection_of_the_producer() {
    let engine = QuickConsumer::new();
    let mut producer = Session::with_member_id(MemberId::new(1));
    let mut out = Vec::new();
    let sent = [frame(FrameType::Connect, b""), level_2(b"a"), level_2(b"b")];
    producer.process(&engine, &sent.concat(), &mut out).unwrap();
    let told = replies(&out);
    assert_eq!(told[1..], ["ack 0", "ack 1", "confirm 0", "confirm 1"]);
}

/// The ack of a message may be there, but wait for that of an earlier one, whose stream is slower. Until then, its confirm waits,
/// too.
#[test]
fn a_confirm_waits_while_the_ack_of_its_message_does() {
    let engine = QuickConsumer::new();
    let mut producer = Session::with_member_id(MemberId::new(1));
    let mut pass = |requests: &[Vec<u8>]| {
        let mut out = Vec::new();
        let requests = requests.concat();
        producer.process(&engine, &requests, &mut out).unwrap();
        replies(&out)
    };
    pass(&[frame(FrameType::Connect, &streams_connect_body())]);
    let slow = pubto_frame(b"orders", b"b");
    let sent = [level_2(b"a"), slow, level_2(b"c"), level_2(b"d")];
    assert_eq!(pass(&sent), ["ack 0", "confirm 0"]);
    assert!(pass(&[]).is_empty());
    let outcome = engine.outcome.take().unwrap();
    outcome
        .send(ProduceOutcome::Appended(Offset::new(7)))
        .unwrap();
    let told = ["ack 7", "ack 1", "ack 2", "confirm 1", "confirm 2"];
    assert_eq!(pass(&[]), told);
}

/// In a cluster, a message can be consumed before enough replicas have it. Its producer could not place the confirm yet.
#[test]
fn each_confirm_comes_after_the_ack_of_its_message() {
    let (mut producer, engine) = gated_producer();
    let nothing: [&str; 0] = [];
    let sent = [level_2(b"a"), level_2(b"b"), level_2(b"c")];
    assert_eq!(pass(&mut producer, &engine, &sent), nothing);
    for _ in 0..3 {
        confirm_next(&engine.engine);
    }
    assert_eq!(pass(&mut producer, &engine, &[]), nothing);
    engine.committed.set(2);
    assert_eq!(
        pass(&mut producer, &engine, &[]),
        ["ack 0", "ack 1", "confirm 0", "confirm 1"]
    );
    engine.committed.set(3);
    assert_eq!(pass(&mut producer, &engine, &[]), ["ack 2", "confirm 2"]);
    assert_eq!(pass(&mut producer, &engine, &[]), nothing);
}
