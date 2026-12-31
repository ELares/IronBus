// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the client does while it waits for a notice, which it can only poll for. As in the blocking client.

#[path = "../../ironbus-client/tests/scripted/notices.rs"]
mod notices;
mod scripted;

use ironbus_client_async::proto::PubBody;
use ironbus_client_async::{AsyncClient, ClientConfig, ConfirmOutcome, TxnDecision};
use notices::{confirms_after, confirms_with_ping, early_broker, slow_broker, FEW};
use std::time::Duration;
use tokio::time::timeout;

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

#[tokio::test]
async fn waiting_for_a_confirmation_does_not_keep_the_broker_busy() {
    let (addr, pings) = confirms_after(Duration::MAX);
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let time = Duration::from_millis(500);
    let confirmation = client.produce_confirmed(&message(b"m"), time).await;
    assert_eq!(confirmation.unwrap().outcome, ConfirmOutcome::LocalTimeout);
    assert!(!client.is_closed());
    let pings = pings.try_iter().count();
    assert!((1..FEW).contains(&pings), "{pings} pings");
}

#[tokio::test]
async fn listening_for_transaction_checks_does_not_keep_the_broker_busy() {
    let (addr, pings) = confirms_after(Duration::MAX);
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let answered = client
        .run_transaction_listener(
            |_| std::future::ready(TxnDecision::Unknown),
            Duration::from_millis(500),
        )
        .await;
    assert_eq!(answered.unwrap(), 0);
    assert!(!client.is_closed());
    let pings = pings.try_iter().count();
    assert!((1..FEW).contains(&pings), "{pings} pings");
}

#[tokio::test]
async fn a_confirmation_that_arrives_during_the_last_pause_is_noticed() {
    let (addr, _pings) = confirms_after(Duration::from_millis(200));
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let time = Duration::from_millis(201);
    let confirmation = client.produce_confirmed(&message(b"m"), time).await;
    assert_eq!(confirmation.unwrap().outcome, ConfirmOutcome::Consumed);
}

#[tokio::test]
async fn a_wait_may_have_no_end() {
    let (addr, _pings) = confirms_after(Duration::from_millis(20));
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let confirmation = client
        .produce_confirmed(&message(b"m"), Duration::MAX)
        .await;
    assert_eq!(confirmation.unwrap().outcome, ConfirmOutcome::Consumed);
}

#[tokio::test]
async fn a_confirmation_that_arrived_earlier_is_still_found() {
    let mut client = AsyncClient::connect(early_broker()).await.unwrap();
    client.ping().await.unwrap();
    let retry = message(b"retry");
    let confirmation = client.produce_confirmed(&retry, Duration::ZERO).await;
    assert_eq!(confirmation.unwrap().outcome, ConfirmOutcome::Consumed);
}

#[tokio::test]
async fn waiting_for_a_confirmation_leaves_no_reply_behind() {
    let time = Duration::from_secs(5);
    for number in 1..=3 {
        let addr = confirms_with_ping(number);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let confirmation = client.produce_confirmed(&message(b"m"), time).await;
        let confirmation = confirmation.unwrap();
        assert_eq!(confirmation.offset, 7);
        assert_eq!(confirmation.outcome, ConfirmOutcome::Consumed);
        assert_eq!(client.produce(&message(b"next")).await.unwrap(), 8);
    }
}

#[tokio::test]
async fn a_confirmation_wait_outlasts_a_slow_broker_but_not_its_deadline() {
    let config = ClientConfig {
        read_timeout: Some(Duration::from_millis(500)),
        ..ClientConfig::default()
    };
    let mut client = AsyncClient::connect_with(slow_broker(), &config)
        .await
        .unwrap();
    let message = message(b"m");
    let slow = client.produce_confirmed(&message, Duration::from_secs(30));
    assert_eq!(slow.await.unwrap().outcome, ConfirmOutcome::Consumed);

    // The message is stored, so the caller must learn that, not get an error it would retry on.
    let silent = client.produce_confirmed(&message, Duration::from_millis(50));
    let silent = silent.await.unwrap();
    assert_eq!(silent.offset, 8);
    assert_eq!(silent.outcome, ConfirmOutcome::LocalTimeout);
    assert!(client.is_closed(), "the broker still owes a Pong");
}

/// The broker owes nothing between two questions, so whoever stops waiting there can go on with the client.
#[tokio::test]
async fn a_client_is_still_usable_after_a_cancelled_wait() {
    // A wait that is cancelled while the broker answers closes the client, but nearly all of the time is pauses.
    for _ in 0..20 {
        let (addr, _pings) = confirms_after(Duration::MAX);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let message = message(b"m");
        let wait = client.produce_confirmed(&message, Duration::MAX);
        let cancelled = timeout(Duration::from_millis(100), wait).await;
        assert!(cancelled.is_err(), "{cancelled:?}");
        if !client.is_closed() {
            return client.ping().await.unwrap();
        }
    }
    panic!("a cancelled wait always closes the client");
}
