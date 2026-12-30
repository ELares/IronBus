// SPDX-License-Identifier: MIT OR Apache-2.0
//! A connection goes on while its messages are on their way to the disk (#450, #1193).

use super::consumer::TOKEN;
use super::*;
use crate::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};
use crate::flusher::SLOW_SYNC_NANOS;
use ironbus_proto::err::{decode_err_body, ServerErrorCode};
use ironbus_storage::fault::{FaultControl, FaultFs};

type Fs = FaultFs<InMemoryFs>;

/// What a producer hears: where its message is, or why it is not stored.
type Answer = Result<u64, Option<ServerErrorCode>>;

/// A broker with a disk that does not end a sync while the gate is closed, and a producer.
struct Rig {
    handle: EngineHandle<Fs, ManualClock>,
    actor: std::thread::JoinHandle<Engine<Fs, ManualClock>>,
    control: FaultControl,
    session: Session,
    /// What the producer has got and not read yet.
    out: Vec<u8>,
}

impl Rig {
    /// Messages with a subject such as `a.b` go to the stream `orders`.
    fn new(is_tenant: bool) -> Rig {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let engine = Engine::open(fs, ManualClock::new(), test_config()).unwrap();
        let (handle, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);
        let (session, connect) = if is_tenant {
            let scopes = &[Scope::Publish, Scope::Admin];
            let auth = mt_auth(&[(TOKEN, scopes, "acme")], &[]);
            let session = Session::with_member_id_and_auth(MemberId::new(1), auth, None);
            (session, mt_connect(TOKEN, true))
        } else {
            let connect = frame(FrameType::Connect, &streams_connect_body());
            (Session::new(), connect)
        };
        let mut rig = Rig {
            handle,
            actor,
            control,
            session,
            out: Vec::new(),
        };
        rig.send(&connect);
        rig.send(&bind_frame(b"orders", b"a.*"));
        let kinds = decode_all(&std::mem::take(&mut rig.out));
        let kinds: Vec<_> = kinds.iter().map(|(kind, _)| *kind).collect();
        assert_eq!(kinds, [FrameType::Info, FrameType::Ok]);
        rig.wait_for_engine();
        rig
    }

    /// Waits until the engine has dealt with everything that it has got, except for syncs.
    fn wait_for_engine(&self) {
        self.handle
            .with(|_: &mut Engine<Fs, ManualClock>| ())
            .unwrap();
    }

    fn send(&mut self, requests: &[u8]) {
        let progress = self
            .session
            .process(&self.handle, requests, &mut self.out)
            .unwrap();
        assert_eq!(progress.consumed, requests.len());
    }

    /// Waits for all answers, and reads them.
    fn answers(&mut self) -> Vec<Answer> {
        self.session
            .flush_all_parked_blocking(&mut self.out)
            .unwrap();
        let answers = decode_all(&std::mem::take(&mut self.out));
        let read = |(kind, body): &(FrameType, Vec<u8>)| match kind {
            FrameType::PubAck => Ok(decode_pub_ack(body).unwrap().offset),
            FrameType::Err => Err(decode_err_body(body).code),
            other => panic!("{other:?}"),
        };
        answers.iter().map(read).collect()
    }

    fn stop(self) {
        drop(self.handle);
        self.actor.join().unwrap();
    }
}

/// A message that comes too late for a broker is not refused, because the next one can store it. The connection only ends.
#[test]
fn a_broker_that_has_stopped_refuses_nothing() {
    for fire_and_forget in [false, true] {
        let mut out = Vec::new();
        let end = write_pub_reply(ProduceOutcome::Stopped, fire_and_forget, &mut out);
        assert!(matches!(end, Err(SessionError::ActorGone)) && out.is_empty());
    }
}

/// While the disk syncs, the connection takes the next messages, whichever streams they are for. The answers come in the order of
/// the requests.
#[test]
fn a_producer_need_not_wait_for_the_disk() {
    let publishes = [
        pub_frame(b"x"),
        pubto_frame(b"orders", b"x"),
        pubsub_frame(b"a.b", b"x"),
        pubto_frame(b"", b"x"),
    ];
    for is_tenant in [false, true] {
        let mut rig = Rig::new(is_tenant);
        rig.control.close_sync_gate();
        for _ in 0..5 {
            for publish in &publishes {
                rig.send(publish);
            }
        }
        assert!(rig.out.is_empty());
        rig.control.open_sync_gate();
        // Two of four are for the default stream, and two for `orders`.
        let offsets = (0..5).flat_map(|n| [2 * n, 2 * n, 2 * n + 1, 2 * n + 1]);
        assert_eq!(rig.answers(), offsets.map(Ok).collect::<Vec<_>>());
        rig.stop();
    }
}

/// The messages for one stream keep their order, whether they need an answer or not, and whether they name the stream or a
/// subject.
#[test]
fn the_messages_of_one_producer_keep_their_order() {
    for is_tenant in [false, true] {
        let mut rig = Rig::new(is_tenant);
        rig.send(&bind_frame(b"", b"d.*"));
        assert_eq!(
            decode_all(&std::mem::take(&mut rig.out))[0].0,
            FrameType::Ok
        );
        let publishes = [
            l0_pub_frame(b"x"),
            l0_pub_frame(b"x"),
            pubsub_frame(b"d.e", b"x"),
            l0_pub_frame(b"x"),
            pubto_frame(b"", b"x"),
            pub_frame(b"x"),
        ];
        rig.send(&publishes.concat());
        assert_eq!(rig.answers(), [Ok(2), Ok(4), Ok(5)]);
        rig.stop();
    }
}

/// All messages that come while the disk syncs share the next sync, although they come from one connection.
#[test]
fn the_messages_of_one_producer_share_their_syncs() {
    for is_tenant in [false, true] {
        let mut rig = Rig::new(is_tenant);
        // The engine would do a quick sync itself, and wait for its end.
        let is_slow = |e: &mut Engine<Fs, _>| e.set_named_sync_nanos(SLOW_SYNC_NANOS);
        rig.handle.with(is_slow).unwrap();
        let before = rig.control.sync_count();
        rig.control.close_sync_gate();
        rig.send(&pubto_frame(b"orders", b"x"));
        rig.control.wait_for_sync_gate_entered(1);
        for _ in 0..10 {
            rig.send(&pubto_frame(b"orders", b"x"));
            rig.send(&pubsub_frame(b"a.b", b"x"));
        }
        rig.wait_for_engine();
        rig.control.open_sync_gate();
        assert_eq!(rig.answers(), (0..21).map(Ok).collect::<Vec<_>>());
        assert_eq!(rig.control.sync_count() - before, 2);
        rig.stop();
    }
}

/// A message without an answer does not hold up its producer, either. It keeps its place among the others.
#[test]
fn a_message_without_an_answer_does_not_wait_for_the_disk() {
    for is_tenant in [false, true] {
        let mut rig = Rig::new(is_tenant);
        rig.control.close_sync_gate();
        rig.send(&pubto_frame(b"orders", b"x"));
        for _ in 0..5 {
            rig.send(&l0_pub_frame(b"x"));
        }
        rig.send(&pub_frame(b"x"));
        assert!(rig.out.is_empty());
        rig.control.open_sync_gate();
        assert_eq!(rig.answers(), [Ok(0), Ok(5)]);
        rig.stop();
    }
}

/// A message that is refused at once, by the connection or by the engine, is still answered after those before it.
#[test]
fn a_refusal_comes_after_the_answers_before_it() {
    let message = |flags: u8, headers: &[u8]| {
        let message = PubBody {
            flags,
            timestamp_ms: 0,
            key: b"",
            headers,
            dedup: None,
            fire_and_forget: false,
            payload: b"x",
        };
        let mut body = Vec::new();
        encode_pub(&message, &mut body).unwrap();
        body
    };
    let to_orders = |pub_body: &[u8]| {
        let request = ironbus_proto::message::PubToBody {
            stream_id: b"orders",
            pub_body,
            ..ironbus_proto::message::PubToBody::default()
        };
        let mut body = Vec::new();
        ironbus_proto::message::encode_pub_to(&request, &mut body).unwrap();
        frame(FrameType::PubTo, &body)
    };
    let raw_due_time = message(0, b"DUE1????????");
    let refused = [
        (frame(FrameType::Pub, b""), None),
        (frame(FrameType::PubTo, b""), None),
        (frame(FrameType::PubSubject, b""), None),
        // Only the default stream knows level 2.
        (
            to_orders(&message(2 << PUB_FLAG_ACK_LEVEL_SHIFT, b"")),
            None,
        ),
        (
            pubsub_frame(b"b.c", b"x"),
            Some(ServerErrorCode::NoStreamForSubject),
        ),
        (
            frame(FrameType::Pub, &raw_due_time),
            Some(ServerErrorCode::InvalidDelayHeader),
        ),
        (
            to_orders(&raw_due_time),
            Some(ServerErrorCode::InvalidDelayHeader),
        ),
    ];
    for is_tenant in [false, true] {
        for (refused, code) in &refused {
            for publish in [
                pub_frame(b"x"),
                pubto_frame(b"orders", b"x"),
                pubsub_frame(b"a.b", b"x"),
            ] {
                let mut rig = Rig::new(is_tenant);
                rig.control.close_sync_gate();
                let control = rig.control.clone();
                let answers = std::thread::scope(|scope| {
                    scope.spawn(move || {
                        control.wait_for_sync_gate_entered(1);
                        control.open_sync_gate();
                    });
                    rig.send(&[&publish[..], refused, &publish].concat());
                    rig.answers()
                });
                assert_eq!(answers, [Ok(0), Err(*code), Ok(1)]);
                rig.stop();
            }
        }
    }
}

#[test]
fn a_producer_hears_why_its_message_is_not_stored() {
    let write = |fire_and_forget| {
        let failure = ProduceOutcome::Failed(EngineError::StreamUnavailable {
            name: "orders".to_string(),
            reason: "the disk has failed".to_string(),
        });
        let mut out = Vec::new();
        write_pub_reply(failure, fire_and_forget, &mut out).unwrap();
        out
    };
    let (kind, body) = one_response(&write(false));
    assert_eq!(kind, FrameType::Err);
    let error = decode_err_body(&body);
    assert_eq!(error.code, Some(ServerErrorCode::Storage));
    assert!(error.message.contains("the disk has failed"), "{error:?}");
    assert!(write(true).is_empty());
}
