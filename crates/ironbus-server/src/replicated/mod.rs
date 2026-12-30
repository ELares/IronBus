// SPDX-License-Identifier: MIT OR Apache-2.0
//! A cluster of brokers that all have the same files.
//!
//! One node, the leader, runs an ordinary broker. Whatever this changes in its files, it does not change at once: the nodes first
//! agree on it with Raft, and then each of them makes the same change in its own files. A sync of the broker returns when a majority
//! of the nodes has stored all changes before it. So a confirmed message is on the disks of a majority, and so is everything else
//! that a broker keeps: the positions of the consumers, transactions, dead letters and the names of the streams.
//!
//! If the leader fails, another node starts its broker on its files. For that broker, they look as after a power failure of a
//! single one: some of the last changes that were not synced are missing. It recovers from that as at every start.
//!
//! `ironbus serve --cluster-id` starts a broker like this. What is still missing is in #1378.

pub mod broker;
pub mod cluster;
pub mod identity;
pub mod key;
pub mod link;
pub mod node;
pub mod offline;
pub mod raft_log;
pub mod restore;

/// An address on this host at which nothing listens, for tests that have to tell others where they are going to listen.
///
/// A port that the system has chosen can go to somebody else once the socket that got it is closed, such as to the next
/// connection of another test. The system chooses none from this range, and no other test in this program gets the same one.
#[cfg(all(test, unix))]
pub(crate) fn free_addr() -> std::net::SocketAddr {
    use std::sync::atomic::{AtomicU32, Ordering};
    static TRIES: AtomicU32 = AtomicU32::new(0);
    loop {
        let tries = TRIES.fetch_add(1, Ordering::Relaxed);
        assert!(tries < 10_000, "no port is free");
        // Several such programs can run at the same time.
        let first = std::process::id() % 100 * 100;
        let port = 20_000 + (first + tries) % 10_000;
        let port = u16::try_from(port).expect("it is below 30,000");
        let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
        if std::net::TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
}
