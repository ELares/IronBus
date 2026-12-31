// SPDX-License-Identifier: MIT OR Apache-2.0
//! Brokers that send something on their own initiative: that a message was confirmed (#497), or a question about a transaction
//! (#640). Both Rust clients use this file for their tests.

// Every test file compiles its own copy, and none uses all of it.
#![allow(dead_code)]

use crate::scripted::{broker, deliver, flow_end, ok, pong, pub_ack, Peer};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_txn_check_result, encode_produce_confirm, encode_txn_resolve, produce_confirm_status,
    ProduceConfirmBody, TxnCheckDecision, TxnResolveBody,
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

/// A broker that asks about the transactions `one` and `two` with its first `Pong`. Both answers must be to commit them. A
/// message gets the offset 7.
pub fn asks_about_two() -> SocketAddr {
    broker(|peer| {
        let mut pings = 0;
        peer.serve(move |ty, body| match ty {
            FrameType::Ping => {
                pings += 1;
                if pings == 1 {
                    vec![pong(), txn_check(b"one"), txn_check(b"two")]
                } else {
                    vec![pong()]
                }
            }
            FrameType::TxnCheckResult => {
                let answer = decode_txn_check_result(body).unwrap();
                assert_eq!(answer.decision, TxnCheckDecision::Commit);
                vec![ok()]
            }
            FrameType::Pub => vec![pub_ack(7)],
            other => panic!("unexpected request {other:?}"),
        });
    })
}

/// A broker that asks about three transactions, and says nothing more before it has all answers.
pub fn wants_all_answers() -> SocketAddr {
    broker(|mut peer| {
        assert_eq!(peer.recv().unwrap().0, FrameType::Ping);
        peer.send(&[pong(), txn_check(b"a"), txn_check(b"b"), txn_check(b"c")]);
        for _ in 0..3 {
            assert_eq!(peer.recv().unwrap().0, FrameType::TxnCheckResult);
        }
        peer.send(&vec![ok(); 3]);
        peer.serve(|_, _| vec![pong()]);
    })
}

/// A broker that asks about the transactions `slow` and `next`, and reports the first answer.
pub fn reports_first_answer() -> (SocketAddr, Receiver<()>) {
    let (arrived, first_answer) = channel();
    let addr = broker(move |mut peer| {
        assert_eq!(peer.recv().unwrap().0, FrameType::Ping);
        peer.send(&[pong(), txn_check(b"slow"), txn_check(b"next")]);
        assert_eq!(peer.recv().unwrap().0, FrameType::TxnCheckResult);
        arrived.send(()).unwrap();
        peer.send(&[ok()]);
        assert_eq!(peer.recv().unwrap().0, FrameType::TxnCheckResult);
        peer.send(&[ok()]);
        while peer.recv().is_some() {}
    });
    (addr, first_answer)
}

/// A broker that asks about another transaction with each reply.
pub fn always_asks() -> SocketAddr {
    broker(|peer| {
        let mut asked = 0;
        peer.serve(move |ty, _| {
            asked += 1;
            let reply = match ty {
                FrameType::Ping => pong(),
                FrameType::TxnCheckResult => ok(),
                other => panic!("unexpected request {other:?}"),
            };
            vec![reply, txn_check(format!("t{asked}").as_bytes())]
        });
    })
}

/// A broker that asks about the transactions `late` and `fine`. It refuses the first answer, and asks about `next` then. A
/// message gets the offset 7.
pub fn refuses_first_answer() -> SocketAddr {
    broker(|peer| {
        let mut pings = 0;
        peer.serve(move |ty, body| match ty {
            FrameType::Ping => {
                pings += 1;
                if pings == 1 {
                    vec![pong(), txn_check(b"late"), txn_check(b"fine")]
                } else {
                    vec![pong()]
                }
            }
            FrameType::TxnCheckResult => {
                let answer = decode_txn_check_result(body).unwrap();
                if answer.txn_id == b"late" {
                    let refusal = (FrameType::Err, b"already rolled back".to_vec());
                    vec![refusal, txn_check(b"next")]
                } else {
                    vec![ok()]
                }
            }
            FrameType::Pub => vec![pub_ack(7)],
            other => panic!("unexpected request {other:?}"),
        });
    })
}

/// A broker that asks about a transaction, and replies to the `Ping` and to the answer with these frames.
pub fn replies_to_an_answer([first, second]: [(FrameType, Vec<u8>); 2]) -> SocketAddr {
    broker(move |mut peer| {
        peer.recv().unwrap();
        peer.send(&[first, txn_check(b"a")]);
        if peer.recv().is_some() {
            peer.send(&[second]);
        }
    })
}

/// A broker that asks about a transaction with its first reply, and is silent after that.
pub fn asks_and_falls_silent() -> SocketAddr {
    broker(|mut peer| {
        peer.recv().unwrap();
        peer.send(&[pong(), txn_check(b"kept")]);
        while peer.recv().is_some() {}
    })
}

/// A broker that asks about the transactions `kept`, `committed` and `cancelled` before it answers the first `Ping`.
pub fn asks_in_between() -> SocketAddr {
    broker(|peer| {
        let mut pings = 0;
        peer.serve(move |ty, _| match ty {
            FrameType::Ping => {
                pings += 1;
                if pings == 1 {
                    let ids = [&b"kept"[..], b"committed", b"cancelled"];
                    let mut frames = Vec::from(ids.map(txn_check));
                    frames.push(pong());
                    frames
                } else {
                    vec![pong()]
                }
            }
            FrameType::TxnCommit => vec![pub_ack(7)],
            FrameType::TxnRollback | FrameType::TxnCheckResult => vec![ok()],
            other => panic!("unexpected request {other:?}"),
        });
    })
}

/// How many transactions [`asks_about_many`] asks about.
pub const MANY: usize = 1024;

/// Asks about [`MANY`] transactions, and sends its replies to the answers before it reads any of those. The replies are larger
/// than `buffers` together.
pub fn asks_about_many(mut peer: Peer, buffers: usize) {
    let id = |nth: usize| format!("{nth:0>256}").into_bytes();
    assert_eq!(peer.recv().unwrap().0, FrameType::Ping);
    let mut frames: Vec<_> = (0..MANY).map(|nth| txn_check(&id(nth))).collect();
    frames.push(pong());
    let padding = vec![0; buffers / MANY];
    frames.extend((0..MANY).map(|_| (FrameType::Ok, padding.clone())));
    peer.send(&frames);
    for nth in 0..MANY {
        let (ty, body) = peer.recv().expect("the client hung up");
        assert_eq!(ty, FrameType::TxnCheckResult);
        assert_eq!(decode_txn_check_result(&body).unwrap().txn_id, id(nth));
    }
    peer.serve(|_, _| vec![pong()]);
}

/// Far more pings than a paced wait of half a second needs, and far fewer than a busy loop sends.
pub const FEW: usize = 50;
