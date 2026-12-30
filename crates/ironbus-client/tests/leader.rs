// SPDX-License-Identifier: MIT OR Apache-2.0
//! A client finds the node of a cluster that leads (#1378). The other nodes are real ones.

mod scripted;

use ironbus_client::{Client, ClientConfig, ClientError};
use ironbus_server::server::TlsTermination;
use scripted::{broker, late_broker, nobody, pong, Follower, Peer};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

fn answer_pings(peer: Peer) {
    peer.serve(|_, _| vec![pong()]);
}

#[test]
fn a_client_goes_on_to_the_leader() {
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
    let mut client = Client::connect_with(&nodes[..], &config).unwrap();
    client.ping().unwrap();
}

/// In a takeover, one node is gone, and another one ends its connections because it begins to lead.
#[test]
fn a_client_asks_again_if_the_nodes_end_its_connections() {
    let config = ClientConfig {
        connect_timeout: Some(Duration::from_secs(60)),
        ..ClientConfig::default()
    };
    let nodes = [late_broker(3, answer_pings), nobody()];
    let mut client = Client::connect_with(&nodes[..], &config).unwrap();
    client.ping().unwrap();
    // With one address, it could also be a broker without a cluster that is stopping.
    let start = Instant::now();
    let error = Client::connect_with(late_broker(1, answer_pings), &config);
    let error = error.err().unwrap();
    let is_end = matches!(error, ClientError::Io(_) | ClientError::Closed);
    assert!(is_end && start.elapsed().as_secs() < 30, "{error}");
}

#[cfg(feature = "tls")]
#[test]
fn a_client_goes_on_to_the_leader_over_tls() {
    let config = ClientConfig {
        tls: Some(scripted::tls()),
        ..ClientConfig::default()
    };
    let leader = scripted::tls_broker(answer_pings);
    let follower = Follower::start(&[Some(leader)], scripted::tls_termination());
    let mut client = Client::connect_with(follower.addr, &config).unwrap();
    client.ping().unwrap();
}

#[test]
fn a_client_gives_up_if_nobody_leads() {
    let patience = Duration::from_millis(300);
    let config = ClientConfig {
        connect_timeout: Some(patience),
        ..ClientConfig::default()
    };
    let connect = |addr: SocketAddr| {
        let start = Instant::now();
        let error = Client::connect_with(addr, &config).err().unwrap();
        (error, start.elapsed())
    };
    let follower = Follower::start(&[None], TlsTermination::default());
    let (error, time) = connect(follower.addr);
    let is_right = matches!(error, ClientError::NotLeader { leader_hint: None });
    assert!(is_right && time >= patience, "{error} after {time:?}");
    // Without a cluster, there is nothing to wait for.
    let (error, _) = connect(nobody());
    assert!(matches!(error, ClientError::Io(_)), "{error}");
}
