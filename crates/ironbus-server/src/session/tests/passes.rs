// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for clients that send many requests at once. The broker sends the answers bit by bit. Otherwise, it would have to
//! hold all of them at the same time.

use super::consumer::{
    engine_with_stream, new_session, publish_to, request, subscribe_frame, KINDS, TOKEN,
};
use super::*;
use crate::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};

/// Each message is so large that two of them are enough to end a pass.
const SIZE: usize = 40 * 1024;
const MESSAGES: u8 = 20;

type TestEngine = DirectEngine<InMemoryFs, ManualClock>;

/// How a consumer gets messages.
#[derive(Clone, Copy, Debug)]
struct Way {
    kind: &'static str,
    verb: FrameType,
    takes_batches: bool,
}

/// All ways that there are for the different kinds of streams.
fn ways() -> Vec<Way> {
    let mut ways = Vec::new();
    for kind in KINDS {
        for verb in [FrameType::Flow, FrameType::Fetch, FrameType::StreamFetch] {
            for takes_batches in [false, true] {
                ways.push(Way {
                    kind,
                    verb,
                    takes_batches,
                });
            }
        }
    }
    ways.retain(|way| {
        way.verb != FrameType::StreamFetch
            || !["shared", "partitioned", "priority"].contains(&way.kind)
    });
    ways
}

impl Way {
    /// A broker with large messages, and a consumer for them. There is no limit for the bytes that it can hold.
    fn start(self) -> (TestEngine, Session) {
        let config = EngineConfig {
            max_in_flight: 64,
            ..test_config()
        };
        let mut engine =
            engine_with_stream(self.kind, InMemoryFs::new(), ManualClock::new(), config);
        for number in 0..MESSAGES {
            let message = Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &vec![number; SIZE],
            };
            publish_to(&mut engine, self.kind, 1, &message);
        }
        let e = DirectEngine::new(engine);
        let scopes = &[Scope::Subscribe, Scope::Publish];
        let auth = mt_auth(&[(TOKEN, scopes, "acme")], &[]);
        let (mut session, connect) = new_session(self.kind, &auth);
        let is_streaming = self.verb == FrameType::StreamFetch;
        session.process(&e, &connect, &mut Vec::new()).unwrap();
        session.deliver_batch_enabled = self.takes_batches;
        session.streaming_enabled = is_streaming;
        if is_streaming {
            session.default_tier = ConsumeTier::Streaming;
        }
        let subscribe = if self.kind.starts_with("default") {
            frame(FrameType::Sub, b"w")
        } else {
            subscribe_frame(self.kind, 1)
        };
        let mut out = Vec::new();
        session.process(&e, &subscribe, &mut out).unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "{self:?}");
        (e, session)
    }

    /// Asks for two messages.
    fn ask(self, start: u8) -> Vec<u8> {
        match self.verb {
            FrameType::StreamFetch => stream_fetch_frame(u64::from(start), 2, 0),
            verb => request(verb, 2),
        }
    }
}

/// A client gets the same answers in the same order, whether it sends its requests one by one or all at once. But the
/// broker never has more to send at a time than one long answer after 64 KiB of others.
#[test]
fn many_requests_are_not_answered_in_one_go() {
    for way in ways() {
        let mut requests = Vec::new();
        for start in (0..MESSAGES).step_by(2) {
            requests.push(way.ask(start));
            requests.push(frame(FrameType::Ping, b""));
            requests.push(pub_frame(b"published in between"));
        }
        let (e, mut session) = way.start();
        let mut one_by_one = Vec::new();
        let mut longest = 0;
        for request in &requests {
            let answer = answers(&mut session, &e, request);
            longest = longest.max(answer.len());
            one_by_one.extend(answer);
        }
        let count = usize::from(MESSAGES);
        assert!(longest > 2 * SIZE && one_by_one.len() > count * SIZE);

        let (e, mut session) = way.start();
        // The last request has not come completely yet.
        requests.push(way.ask(0)[..3].to_vec());
        let at_once = passes(&mut session, &e, &requests.concat());
        for pass in &at_once {
            assert!(pass.frames.len() < 64 * 1024 + longest, "{way:?}");
        }
        let at_once: Vec<_> = at_once.into_iter().flat_map(|pass| pass.frames).collect();
        assert!(at_once == one_by_one, "{way:?}");
    }
}

/// Short answers still go out together.
#[test]
fn many_short_answers_are_sent_at_once() {
    let e = DirectEngine::new(engine());
    let mut session = connected_session(&e);
    let pings = frame(FrameType::Ping, b"").repeat(10_000);
    let passes = passes(&mut session, &e, &pings);
    assert_eq!(passes.len(), 1);
    assert_eq!(passes[0].frames, frame(FrameType::Pong, b"").repeat(10_000));
}

/// What the session keeps for the next publishes can be given back in between.
#[test]
fn a_session_gives_back_the_memory_for_its_publishes() {
    let (engine, actor) = spawn_actor(engine(), DEFAULT_CHANNEL_BOUND);
    let mut session = Session::new();
    let connect = frame(FrameType::Connect, b"");
    session.process(&engine, &connect, &mut Vec::new()).unwrap();
    let ask = |session: &mut Session, requests: &[u8]| {
        let mut out = Vec::new();
        session.process(&engine, requests, &mut out).unwrap();
        let types = decode_all(&out).into_iter().map(|answer| answer.0);
        types.collect::<Vec<_>>()
    };
    let mut wants_no_answer = Vec::new();
    let message = PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: true,
        payload: b"x",
    };
    encode_pub(&message, &mut wants_no_answer).unwrap();
    let ping = frame(FrameType::Ping, b"");
    let requests = [
        frame(FrameType::Pub, &wants_no_answer),
        pub_frame(b"y"),
        ping.clone(),
    ];
    // The second time, it takes the memory again.
    for _ in 0..2 {
        for _ in 0..2 {
            let answers = ask(&mut session, &requests.concat());
            assert_eq!(answers, [FrameType::PubAck, FrameType::Pong]);
        }
        assert!(session.level0_pending.capacity() > 0);
        assert!(session.parked.capacity() > 0);
        session.trim(&engine);
        assert_eq!(session.level0_pending.capacity(), 0);
        assert_eq!(session.parked.capacity(), 0);
    }

    // A publish without its answer needs its memory.
    std::thread::scope(|scope| {
        let (entered, is_busy) = std::sync::mpsc::channel();
        let (release, is_over) = std::sync::mpsc::channel::<()>();
        let engine = &engine;
        scope.spawn(move || {
            let job = move |_: &mut Engine<_, _>| {
                entered.send(()).unwrap();
                let _ = is_over.recv();
            };
            engine.with(job)
        });
        is_busy.recv().unwrap();
        assert!(ask(&mut session, &pub_frame(b"z")).is_empty());
        session.trim(engine);
        drop(release);
    });
    let answers = ask(&mut session, &ping);
    assert_eq!(answers, [FrameType::PubAck, FrameType::Pong]);
    engine.shutdown().unwrap().unwrap();
    assert_eq!(actor.join().unwrap().flushed_offset().get(), 9);
}

/// What the caller has left in the buffer does not count, so that every pass does something.
#[test]
fn a_pass_ends_with_enough_answers_of_its_own() {
    let e = DirectEngine::new(engine());
    let mut session = connected_session(&e);
    let pong = frame(FrameType::Pong, b"");
    session.portions.pass = 2 * pong.len();
    let pings = frame(FrameType::Ping, b"").repeat(5);
    let (mut rest, mut out) = (&pings[..], vec![0; 100]);
    for pongs in [2, 2, 1] {
        let began = out.len();
        let progress = session.process(&e, rest, &mut out).unwrap();
        assert_eq!(out[began..], pong.repeat(pongs));
        rest = &rest[progress.consumed..];
    }
}
