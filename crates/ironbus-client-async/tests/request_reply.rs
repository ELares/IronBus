// SPDX-License-Identifier: MIT OR Apache-2.0
//! What requesters and responders ask a broker for (#764), as in the blocking client.

#[path = "../../ironbus-client/tests/scripted/requests.rs"]
mod requests;
mod scripted;

use ironbus_client_async::{AsyncClient, ClientConfig, ClientError};
use ironbus_proto::frame::FrameType;
use requests::{
    broker_that_ends, broker_without_confirmations, check_that_it_has_paused, hasty_broker,
    requests_broker, REFUSED, REQUESTER, RESPONDER,
};
use scripted::Peer;
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);

#[tokio::test]
async fn a_requester_only_asks_for_its_own_replies() {
    for (refused, expected) in REQUESTER {
        let (addr, requests) = requests_broker(refused);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let reply = client.request("a.b", b"work", PATIENCE).await.unwrap();
        assert_eq!(reply.payload, b"done");
        drop(client);
        assert_eq!(requests.iter().collect::<Vec<_>>(), expected, "{refused:?}");
    }
}

/// If the broker refuses something, the client is as it was before.
#[tokio::test]
async fn a_refused_request_leaves_no_subscription() {
    for (refused, count) in REFUSED {
        let (addr, requests) = requests_broker(refused);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let answer = client.request("a.b", b"work", PATIENCE).await;
        let was_refused = matches!(answer, Err(ClientError::Server(_)));
        assert!(was_refused, "{refused:?}: {answer:?}");
        assert_eq!(requests.try_iter().count(), count, "{refused:?}");
        client.request("a.b", b"work", PATIENCE).await.unwrap();
    }
}

/// A broker that answers at once although there is nothing must not be asked without end.
#[tokio::test]
async fn a_client_does_not_ask_all_the_time() {
    let (addr, requests) = hasty_broker();
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let wait = Duration::from_millis(300);
    let start = Instant::now();
    let reply = client.request("a.b", b"work", wait).await;
    assert!(
        matches!(reply, Err(ClientError::RequestTimeout)),
        "{reply:?}"
    );
    client.subscribe("workers").await.unwrap();
    assert_eq!(client.next_request(wait).await.unwrap(), None);
    let took = start.elapsed();
    drop(client);
    check_that_it_has_paused(&requests, wait, took);
}

#[tokio::test]
async fn a_responder_joins_before_requests_can_come() {
    for (refused, expected) in RESPONDER {
        let (addr, requests) = requests_broker(refused);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let registered = client.register_responder("rpc.echo", "workers");
        registered.await.unwrap();
        drop(client);
        assert_eq!(requests.iter().collect::<Vec<_>>(), expected, "{refused:?}");
    }
}

/// A connection has one subscription, and requests and responders both need it.
#[tokio::test]
async fn a_client_does_one_thing_at_a_time() {
    let is_refused = |error| matches!(error, ClientError::WrongSubscription(_));
    let (addr, _requests) = requests_broker(&[]);
    let mut client = AsyncClient::connect(addr).await.unwrap();
    assert!(is_refused(client.next_request(PATIENCE).await.unwrap_err()));
    client.subscribe("workers").await.unwrap();
    let request = client.request("a.b", b"work", PATIENCE).await;
    assert!(is_refused(request.unwrap_err()));
    client.unsubscribe().await.unwrap();
    client.request("a.b", b"work", PATIENCE).await.unwrap();
    assert!(is_refused(client.next_request(PATIENCE).await.unwrap_err()));
}

#[tokio::test]
async fn a_reply_that_has_arrived_counts_even_if_the_connection_ends() {
    let connect = |addr| AsyncClient::connect(addr);
    let addr = broker_that_ends(1, FrameType::Unsub, drop);
    let mut client = connect(addr).await.unwrap();
    let reply = client.request("a.b", b"m", PATIENCE).await;
    assert_eq!(reply.unwrap().payload, b"done");
    assert!(client.is_closed());

    let addr = broker_that_ends(3, FrameType::Unsub, drop);
    let mut client = connect(addr).await.unwrap();
    let replies = client.request_many("a.b", b"m", 3, PATIENCE).await;
    assert_eq!(replies.unwrap().len(), 3);
    assert!(client.is_closed());

    // Another reply is wanted, and it can no longer arrive. The error is the one that made it so.
    let silent = |mut peer: Peer| while peer.recv().is_some() {};
    let addr = broker_that_ends(2, FrameType::Ack, silent);
    let impatient = ClientConfig {
        read_timeout: Some(Duration::from_secs(1)),
        ..ClientConfig::default()
    };
    let mut client = AsyncClient::connect_with(addr, &impatient).await.unwrap();
    let replies = client.request_many("a.b", b"m", 3, PATIENCE).await;
    assert!(matches!(replies, Err(ClientError::Io(_))), "{replies:?}");
}

/// The request comes again if the broker has not heard that somebody has answered it.
#[tokio::test]
async fn a_reply_that_is_not_confirmed_is_an_error() {
    let addr = broker_without_confirmations();
    let mut client = AsyncClient::connect(addr).await.unwrap();
    client.subscribe("workers").await.unwrap();
    let request = client.next_request(PATIENCE).await.unwrap().unwrap();
    let replied = client.reply(&request, b"done").await;
    assert!(replied.is_err() && client.is_closed(), "{replied:?}");
}

#[tokio::test]
async fn a_responder_answers_no_further_request_once_the_connection_is_lost() {
    let addr = broker_without_confirmations();
    let mut client = AsyncClient::connect(addr).await.unwrap();
    client.subscribe("workers").await.unwrap();
    let mut handled = 0;
    let served = client.serve_requests(2, PATIENCE, |_| {
        handled += 1;
        async { b"done".to_vec() }
    });
    let served = served.await;
    assert!(served.is_err(), "{served:?}");
    assert_eq!(handled, 1);
}
