// SPDX-License-Identifier: MIT OR Apache-2.0
//! Brokers for the tests of produce streams. Both clients use them.

// Every test file compiles its own copy, and none uses all of it.
#![allow(dead_code)]

use crate::scripted::{broker, pong, pub_ack, Peer};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::decode_pub;
use std::net::SocketAddr;
use std::sync::mpsc::{channel, Receiver};

/// The broker answers everything at once.
pub fn answers_each() -> SocketAddr {
    broker(|peer| {
        let mut offsets = 0..;
        peer.serve(|ty, _| match ty {
            FrameType::Pub => vec![pub_ack(offsets.next().unwrap())],
            _ => vec![pong()],
        });
    })
}

/// The broker answers so many messages, and then keeps the connection open without a word. It reports each request.
pub fn answers_only(count: u64) -> (SocketAddr, Receiver<()>) {
    let (report, requests) = channel();
    let addr = broker(move |peer| {
        let mut offsets = 0..count;
        peer.serve(|_, _| {
            let _ = report.send(());
            offsets.next().map(pub_ack).into_iter().collect()
        });
    });
    (addr, requests)
}

/// The broker answers each request with two answers to a message.
pub fn answers_twice() -> SocketAddr {
    broker(|peer| peer.serve(|_, _| vec![pub_ack(0), pub_ack(1)]))
}

/// The broker answers each request like a `Ping`.
pub fn answers_with_pongs() -> SocketAddr {
    broker(|peer| peer.serve(|_, _| vec![pong()]))
}

/// The broker refuses each message, and says so in many bytes. Every message has to have its own payload.
pub fn refuses_at_length(peer: Peer, bytes: usize, payload: fn(usize) -> Vec<u8>) {
    let padding = "x".repeat(bytes);
    let mut numbers = 0..;
    peer.serve(|ty, body| {
        if ty != FrameType::Pub {
            return vec![pong()];
        }
        let nth = numbers.next().unwrap();
        let received = decode_pub(body).unwrap().payload;
        assert!(received == payload(nth), "message {nth} was garbled");
        vec![(FrameType::Err, format!("{nth} {padding}").into_bytes())]
    });
}
