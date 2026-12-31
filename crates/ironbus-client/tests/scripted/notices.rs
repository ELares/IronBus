// SPDX-License-Identifier: MIT OR Apache-2.0
//! Brokers that send something on their own initiative: that a message was confirmed (#497), or a question about a transaction
//! (#640). Both Rust clients use this file for their tests.

// Every test file compiles its own copy, and none uses all of it.
#![allow(dead_code)]

use crate::scripted::{broker, deliver, flow_end, pong, pub_ack};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    encode_produce_confirm, encode_txn_resolve, produce_confirm_status, ProduceConfirmBody,
    TxnResolveBody,
};
use std::net::SocketAddr;
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

pub fn consumed(offset: u64) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    let status = produce_confirm_status::CONSUMED;
    encode_produce_confirm(&ProduceConfirmBody { offset, status }, &mut body);
    (FrameType::ProduceConfirm, body)
}

pub fn txn_check(txn_id: &[u8]) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_txn_resolve(&TxnResolveBody { txn_id }, &mut body).unwrap();
    (FrameType::TxnCheck, body)
}

/// A broker that puts a confirmation and a transaction check in front of every reply.
pub fn chatty_broker() -> SocketAddr {
    let mut next = 0;
    broker(move |peer| {
        peer.serve(move |ty, _| {
            let reply = match ty {
                FrameType::Ping => vec![pong()],
                FrameType::Pub => {
                    next += 1;
                    vec![pub_ack(next - 1)]
                }
                FrameType::Ack => vec![(FrameType::AckStatus, vec![1])],
                FrameType::Flow => vec![deliver(0), flow_end()],
                other => panic!("unexpected request {other:?}"),
            };
            [vec![consumed(900), txn_check(b"t")], reply].concat()
        });
    })
}

/// A broker that knows the message already, with the offset 7. It confirms it at the first `Ping`, before the message comes again.
pub fn early_broker() -> SocketAddr {
    broker(|peer| {
        peer.serve(|ty, _| match ty {
            FrameType::Ping => vec![consumed(7), pong()],
            // A retry of an earlier message: the broker answers with that message's offset.
            FrameType::Pub => vec![(FrameType::PubAckDuplicate, pub_ack(7).1)],
            other => panic!("unexpected request {other:?}"),
        });
    })
}

/// A broker that stores the first message with the offset 7, and confirms it with the given `Ping`, always right after the
/// `Pong`, as the real one does.
pub fn confirms_with_ping(number: u32) -> SocketAddr {
    broker(move |peer| {
        let (mut pings, mut next) = (0, 7);
        peer.serve(move |ty, _| match ty {
            FrameType::Ping => {
                pings += 1;
                if pings == number {
                    vec![pong(), consumed(7)]
                } else {
                    vec![pong()]
                }
            }
            FrameType::Pub => {
                next += 1;
                vec![pub_ack(next - 1)]
            }
            other => panic!("unexpected request {other:?}"),
        });
    })
}

/// A broker that needs longer for its answer to a `Ping` than a client with a limit of half a second waits for something to
/// happen. It confirms the first message (offset 7), and is silent after the second one (offset 8).
pub fn slow_broker() -> SocketAddr {
    broker(|mut peer| {
        peer.recv().unwrap();
        peer.send(&[pub_ack(7)]);
        peer.recv().unwrap();
        std::thread::sleep(Duration::from_millis(1250));
        peer.send(&[pong(), consumed(7)]);
        peer.recv().unwrap();
        peer.send(&[pub_ack(8)]);
        while peer.recv().is_some() {}
    })
}

/// A broker that acks a message at offset 0, says that it was consumed at the first `Ping` that comes at
/// least `delay` after the message, and reports every `Ping`.
pub fn confirms_after(delay: Duration) -> (SocketAddr, Receiver<()>) {
    let (seen, pings) = channel();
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
            vec![pong(), consumed(0)]
        });
    });
    (addr, pings)
}

/// Far more pings than a paced wait of half a second needs, and far fewer than a busy loop sends.
pub const FEW: usize = 50;
