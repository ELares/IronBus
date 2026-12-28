// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for producers that wait until a consumer has confirmed their message (level 2, #497).

use super::*;
use crate::engine::AckResult;

/// A broker whose consumer has confirmed each message before the connection of its producer goes on.
struct QuickConsumer(DirectEngine<InMemoryFs, Arc<ManualClock>>);

impl EngineAccess<InMemoryFs, Arc<ManualClock>> for QuickConsumer {
    fn produce(&self, append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
        let outcome = self.0.produce(append);
        confirm_next(&self.0);
        outcome
    }

    fn with<R, J>(&self, job: J) -> Result<R, ActorGone>
    where
        R: Send + 'static,
        J: FnOnce(&mut Engine<InMemoryFs, Arc<ManualClock>>) -> R + Send + 'static,
    {
        self.0.with(job)
    }

    fn now_monotonic_nanos(&self) -> u64 {
        self.0.now_monotonic_nanos()
    }

    fn consumer_credit_caps(&self) -> (u32, u64) {
        self.0.consumer_credit_caps()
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
    let clock = Arc::new(ManualClock::new());
    let engine = QuickConsumer(DirectEngine::new(engine_with(clock, 5)));
    let mut producer = Session::with_member_id(MemberId::new(1));
    let mut out = Vec::new();
    let sent = [frame(FrameType::Connect, b""), level_2(b"a"), level_2(b"b")];
    producer.process(&engine, &sent.concat(), &mut out).unwrap();
    let told = replies(&out);
    assert_eq!(told[1..], ["ack 0", "ack 1", "confirm 0", "confirm 1"]);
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
