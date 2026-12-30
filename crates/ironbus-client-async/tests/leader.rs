// SPDX-License-Identifier: MIT OR Apache-2.0
//! A client finds the node of a cluster that leads (#1378), like the blocking one. The other nodes are real ones.

mod scripted;

use ironbus_client_async::{AsyncClient, ClientConfig, ClientError};
use ironbus_server::server::TlsTermination;
use scripted::{broker, late_broker, nobody, pong, Follower, Peer};
use std::time::{Duration, Instant};

fn answer_pings(peer: Peer) {
    peer.serve(|_, _| vec![pong()]);
}

#[tokio::test]
async fn a_client_goes_on_to_the_leader() {
    let config = ClientConfig {
        connect_timeout: Some(Duration::from_secs(60)),
        ..ClientConfig::default()
    };
    // At first, the follower does not know that the last leader is gone, and then nobody leads for a while.
    let leader = broker(answer_pings);
    let answers = [Some(nobody()), None, Some(leader)];
    let follower = Follower::start(&answers, TlsTermination::default());
    // One of the nodes is down.
    let nodes = [nobody(), follower.addr];
    let client = AsyncClient::connect_with(&nodes[..], &config).await;
    client.unwrap().ping().await.unwrap();
}

/// In a takeover, one node is gone, and another one ends its connections because it begins to lead.
#[tokio::test]
async fn a_client_asks_again_if_the_nodes_end_its_connections() {
    let config = ClientConfig {
        connect_timeout: Some(Duration::from_secs(60)),
        ..ClientConfig::default()
    };
    let nodes = [late_broker(3, answer_pings), nobody()];
    let client = AsyncClient::connect_with(&nodes[..], &config).await;
    client.unwrap().ping().await.unwrap();
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn a_client_goes_on_to_the_leader_over_tls() {
    let config = ClientConfig {
        tls: Some(scripted::tls()),
        ..ClientConfig::default()
    };
    let leader = scripted::tls_broker(answer_pings);
    let follower = Follower::start(&[Some(leader)], scripted::tls_termination());
    let client = AsyncClient::connect_with(follower.addr, &config).await;
    client.unwrap().ping().await.unwrap();
}

#[tokio::test]
async fn a_client_gives_up_if_nobody_leads() {
    let patience = Duration::from_millis(300);
    let config = ClientConfig {
        connect_timeout: Some(patience),
        ..ClientConfig::default()
    };
    let follower = Follower::start(&[None], TlsTermination::default());
    let start = Instant::now();
    let error = AsyncClient::connect_with(follower.addr, &config).await;
    let (error, time) = (error.err().unwrap(), start.elapsed());
    let is_right = matches!(error, ClientError::NotLeader { leader_hint: None });
    assert!(is_right && time >= patience, "{error} after {time:?}");
    // Without a cluster, there is nothing to wait for.
    let error = AsyncClient::connect_with(nobody(), &config).await;
    let error = error.err().unwrap();
    assert!(matches!(error, ClientError::Io(_)), "{error}");
}
