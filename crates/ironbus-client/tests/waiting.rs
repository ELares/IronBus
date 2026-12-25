// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the client does while it waits: for a notice, which it can only poll for, or for the caller.

mod scripted;

use ironbus_client::proto::PubBody;
use ironbus_client::{Client, ClientConfig, ClientError, ConfirmOutcome, TxnDecision};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    encode_produce_confirm, encode_pub_ack, produce_confirm_status, ProduceConfirmBody, PubAckBody,
};
use scripted::{broker, pong};
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// How long an impatient client waits for a reply: long enough for a busy machine to give one.
const IMPATIENT: Duration = Duration::from_millis(500);

fn connect_impatient(addr: SocketAddr) -> Client {
    let config = ClientConfig {
        read_timeout: Some(IMPATIENT),
        ..ClientConfig::default()
    };
    Client::connect_with(addr, &config).unwrap()
}

fn message(payload: &[u8]) -> PubBody<'_> {
    PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
}

fn pub_ack(offset: u64) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_pub_ack(&PubAckBody { offset }, &mut body);
    (FrameType::PubAck, body)
}

/// A broker that acks a message at offset 0, says that it was consumed at the first `Ping` that comes at
/// least `delay` after the message, and reports every `Ping`.
fn confirms_after(delay: Duration) -> (SocketAddr, mpsc::Receiver<()>) {
    let (seen, pings) = mpsc::channel();
    let addr = broker(move |peer| {
        let mut published = None;
        peer.serve(|ty, _| {
            if ty == FrameType::Pub {
                published = Some(Instant::now());
                return vec![pub_ack(0)];
            }
            let _ = seen.send(());
            if published.map_or(true, |at| at.elapsed() < delay) {
                return vec![pong()];
            }
            let mut body = Vec::new();
            let status = produce_confirm_status::CONSUMED;
            encode_produce_confirm(&ProduceConfirmBody { offset: 0, status }, &mut body);
            vec![pong(), (FrameType::ProduceConfirm, body)]
        });
    });
    (addr, pings)
}

/// Far more than a paced wait of half a second needs, and far fewer than a busy loop sends.
const FEW: usize = 50;

#[test]
fn waiting_for_a_confirmation_does_not_keep_the_broker_busy() {
    let (addr, pings) = confirms_after(Duration::MAX);
    let mut client = Client::connect(addr).unwrap();
    let confirmation = client
        .produce_confirmed(&message(b"m"), Duration::from_millis(500))
        .unwrap();
    assert_eq!(confirmation.outcome, ConfirmOutcome::LocalTimeout);
    let pings = pings.try_iter().count();
    assert!((1..FEW).contains(&pings), "{pings} pings");
}

#[test]
fn listening_for_transaction_checks_does_not_keep_the_broker_busy() {
    let (addr, pings) = confirms_after(Duration::MAX);
    let mut client = Client::connect(addr).unwrap();
    let answered = client
        .run_transaction_listener(|_| TxnDecision::Unknown, Duration::from_millis(500))
        .unwrap();
    assert_eq!(answered, 0);
    let pings = pings.try_iter().count();
    assert!((1..FEW).contains(&pings), "{pings} pings");
}

#[test]
fn a_confirmation_that_arrives_during_the_last_pause_is_noticed() {
    let (addr, _pings) = confirms_after(Duration::from_millis(200));
    let mut client = Client::connect(addr).unwrap();
    let confirmation = client
        .produce_confirmed(&message(b"m"), Duration::from_millis(201))
        .unwrap();
    assert_eq!(confirmation.outcome, ConfirmOutcome::Consumed);
}

#[test]
fn a_wait_may_have_no_end() {
    let (addr, _pings) = confirms_after(Duration::from_millis(20));
    let mut client = Client::connect(addr).unwrap();
    let confirmation = client
        .produce_confirmed(&message(b"m"), Duration::MAX)
        .unwrap();
    assert_eq!(confirmation.outcome, ConfirmOutcome::Consumed);
}

#[test]
fn a_produce_stream_waits_for_a_slow_source() {
    let addr = broker(|peer| {
        let mut offset = 0..;
        peer.serve(|ty, _| match ty {
            FrameType::Pub => vec![pub_ack(offset.next().unwrap())],
            _ => vec![pong()],
        });
    });
    let mut client = connect_impatient(addr);
    // Between two messages the broker owes nothing, for longer than the client waits for a reply.
    let source = (0..3).map(|nth| {
        std::thread::sleep(IMPATIENT * nth * 5 / 4);
        message(b"m")
    });
    let summary = client.produce_stream(source, 1).unwrap();
    assert_eq!((summary.acked, summary.last_offset), (3, Some(2)));
    client.ping().unwrap();
}

#[test]
fn a_produce_stream_still_times_out_when_the_broker_goes_silent() {
    let mut client = connect_impatient(answers_once());
    let started = Instant::now();
    let result = client.produce_stream([message(b"answered"), message(b"not")], 1);
    assert!(matches!(result, Err(ClientError::Io(_))), "{result:?}");
    assert!(started.elapsed() < 20 * IMPATIENT);
    assert!(client.is_closed());
}

/// The broker answers the first message, and then keeps the connection open without a word.
fn answers_once() -> SocketAddr {
    broker(|peer| {
        let mut acks = vec![vec![pub_ack(0)]];
        peer.serve(|_, _| acks.pop().unwrap_or_default());
    })
}

#[test]
fn a_panic_in_the_callers_messages_ends_a_produce_stream() {
    let mut client = connect_impatient(answers_once());
    let (done, outcome) = mpsc::channel();
    std::thread::spawn(move || {
        let source = (0..2).map(|nth| {
            assert_eq!(nth, 0, "this panic belongs to the test");
            message(b"m")
        });
        let stream = AssertUnwindSafe(|| client.produce_stream(source, 1));
        let panicked = catch_unwind(stream).is_err();
        let _ = done.send((panicked, client.is_closed()));
    });
    let outcome = outcome.recv_timeout(Duration::from_secs(60));
    assert_eq!(outcome.expect("the call hangs"), (true, true));
}

#[test]
fn a_produce_stream_takes_no_reply_that_it_did_not_ask_for() {
    // Two replies to one message, and a `Pong` in place of the reply to a message.
    let too_many = || vec![pub_ack(0), pub_ack(1)];
    let wrong = || vec![pong()];
    for replies in [too_many, wrong] {
        let addr = broker(move |peer| peer.serve(|_, _| replies()));
        let mut client = connect_impatient(addr);
        let source = (0..3).map(|_| {
            // Time for all replies to the message before.
            std::thread::sleep(IMPATIENT / 5);
            message(b"m")
        });
        let result = client.produce_stream(source, 1);
        assert!(
            matches!(result, Err(ClientError::BadResponse(_))),
            "{result:?}"
        );
        assert!(client.is_closed());
    }
}
