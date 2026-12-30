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
