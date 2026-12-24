// SPDX-License-Identifier: MIT OR Apache-2.0
//! A request that is interrupted must never leave its reply for the next request to read (#819).
//!
//! The wire has no request ids: the broker answers in order, and the client pairs the Nth reply with the
//! Nth request. These tests run the client against a scripted broker, which decides exactly what is sent
//! and when, and check that pairing after every way a request can end.

use ironbus_client::proto::{AckLevel, PubBody};
use ironbus_client::{
    Client, ClientConfig, ClientError, ConfirmOutcome, StreamConsumerConfig, TxnDecision, TxnId,
};
use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{
    decode_stream_fetch, decode_txn_check_result, encode_deliver, encode_info,
    encode_produce_confirm, encode_pub_ack, encode_txn_resolve, produce_confirm_status,
    DeliverBody, InfoBody, ProduceConfirmBody, PubAckBody, TxnCheckDecision, TxnResolveBody,
};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;

/// The broker's end of one connection.
struct Peer {
    socket: TcpStream,
    buf: Vec<u8>,
}

impl Peer {
    /// The next request, or `None` once the client has hung up.
    fn recv(&mut self) -> Option<(FrameType, Vec<u8>)> {
        loop {
            if let FrameDecode::Frame {
                type_tag,
                body,
                consumed,
            } = decode_frame(&self.buf).unwrap()
            {
                let request = (FrameType::from_u8(type_tag).unwrap(), body.to_vec());
                self.buf.drain(..consumed);
                return Some(request);
            }
            let mut chunk = [0u8; 4096];
            match self.socket.read(&mut chunk) {
                Ok(n) if n > 0 => self.buf.extend_from_slice(&chunk[..n]),
                _ => return None,
            }
        }
    }

    /// Sends the frames in ONE write, as the broker flushes everything a request produced.
    fn send(&mut self, frames: &[(FrameType, Vec<u8>)]) {
        let mut wire = Vec::new();
        for (ty, body) in frames {
            encode_frame(*ty, body, &mut wire).unwrap();
        }
        // The client may already have given up on this connection.
        let _ = self.socket.write_all(&wire);
    }

    /// Answers every request with whatever `answer` returns, until the client hangs up.
    fn serve(mut self, mut answer: impl FnMut(FrameType, &[u8]) -> Vec<(FrameType, Vec<u8>)>) {
        while let Some((ty, body)) = self.recv() {
            let frames = answer(ty, &body);
            self.send(&frames);
        }
    }
}

/// Starts a broker for one connection. It completes the handshake, confirming every capability, and
/// hands the connection to `script`.
fn broker(script: impl FnOnce(Peer) + Send + 'static) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut peer = Peer {
            socket,
            buf: Vec::new(),
        };
        assert_eq!(peer.recv().unwrap().0, FrameType::Connect);
        let mut info = Vec::new();
        encode_info(
            &InfoBody {
                ephemeral_groups: true,
                streaming: true,
                streams: true,
                ..InfoBody::default()
            },
            &mut info,
        );
        peer.send(&[(FrameType::Info, info)]);
        script(peer);
    });
    addr
}

/// Connects with every capability on, and a read timeout short enough to test.
fn connect(addr: SocketAddr) -> Client {
    Client::connect_with(
        addr,
        &ClientConfig {
            read_timeout: Some(Duration::from_millis(100)),
            write_timeout: Some(Duration::from_millis(100)),
            understands_streams: true,
            understands_streaming: true,
            request_ephemeral_groups: true,
            request_subject_filter: true,
            ..ClientConfig::default()
        },
    )
    .unwrap()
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

fn consumed(offset: u64) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    let status = produce_confirm_status::CONSUMED;
    encode_produce_confirm(&ProduceConfirmBody { offset, status }, &mut body);
    (FrameType::ProduceConfirm, body)
}

fn txn_check(txn_id: &[u8]) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_txn_resolve(&TxnResolveBody { txn_id }, &mut body).unwrap();
    (FrameType::TxnCheck, body)
}

fn pong() -> (FrameType, Vec<u8>) {
    (FrameType::Pong, Vec::new())
}

fn flow_end() -> (FrameType, Vec<u8>) {
    (FrameType::FlowEnd, 0u32.to_le_bytes().to_vec())
}

type Request = fn(&mut Client) -> Result<(), ClientError>;

/// Every request the client can make.
const REQUESTS: &[(&str, Request)] = &[
    ("produce", |c| c.produce(&message(b"m")).map(drop)),
    ("produce_dedup", |c| {
        c.produce_dedup(&message(b"m")).map(drop)
    }),
    ("produce_with_ack_level", |c| {
        c.produce_with_ack_level(&message(b"m"), AckLevel::ServerAndClientAck)
            .map(drop)
    }),
    ("produce_confirmed", |c| {
        c.produce_confirmed(&message(b"m"), Duration::ZERO)
            .map(drop)
    }),
    ("produce_to_leader", |c| {
        c.produce_to_leader(&message(b"m"), &ClientConfig::default(), 1)
            .map(drop)
    }),
    ("produce_window", |c| {
        c.produce_window(&[message(b"m"), message(b"n")]).map(drop)
    }),
    ("produce_stream", |c| {
        c.produce_stream([message(b"m"), message(b"n")], 2)
            .map(drop)
    }),
    ("pipelined_producer", |c| {
        let mut producer = c.pipelined_producer();
        producer.produce(&message(b"m"))?;
        producer.produce(&message(b"n"))?;
        producer.finish().map(drop)
    }),
    ("fetch", |c| c.fetch(8).map(drop)),
    ("fetch_batch", |c| {
        c.fetch_batch(8, 0, Duration::ZERO, true).map(drop)
    }),
    ("stream_fetch", |c| c.stream_fetch(0, 8, 0).map(drop)),
    ("stream_fetch_by_time", |c| {
        c.stream_fetch_by_time(0, None, 8, 0).map(drop)
    }),
    ("stream_commit", |c| c.stream_commit("g", 1)),
    ("streaming_consumer", |c| {
        c.streaming_consumer("g").next_batch().map(drop)
    }),
    ("ack", |c| c.ack(0, 1).map(drop)),
    ("ack_many", |c| c.ack_many(&[(0, 1), (1, 1)]).map(drop)),
    ("nack", |c| c.nack(0, 1, None).map(drop)),
    ("term", |c| c.term(0, 1).map(drop)),
    ("progress", |c| c.progress(0, 1).map(drop)),
    ("ping", Client::ping),
    ("subscribe", |c| c.subscribe("g")),
    ("unsubscribe", Client::unsubscribe),
    ("cumulative_ack", |c| c.cumulative_ack("g", 1)),
    ("declare_stream", |c| c.declare_stream("s")),
    ("declare_priority_stream", |c| {
        c.declare_priority_stream("s", 3)
    }),
    ("pause_group", |c| c.pause_group("s", "g", 1)),
    ("resume_group", |c| c.resume_group("s", "g")),
    ("stream_info", |c| c.stream_info("s").map(drop)),
    ("publish_to", |c| {
        c.publish_to("s", &message(b"m")).map(drop)
    }),
    ("publish_to_with_priority", |c| {
        c.publish_to_with_priority("s", 1, &message(b"m")).map(drop)
    }),
    ("prepare", |c| c.prepare("s", &message(b"m")).map(drop)),
    ("commit", |c| c.commit(&TxnId::new(*b"t")).map(drop)),
    ("rollback", |c| c.rollback(&TxnId::new(*b"t"))),
    ("register_transaction_listener", |c| {
        c.register_transaction_listener(b"g")
    }),
    ("transact", |c| {
        c.transact(&TxnId::new(*b"t"), "s", &message(b"m"), || {
            Ok::<(), ClientError>(())
        })
        .map(drop)
    }),
    ("subscribe_to", |c| c.subscribe_to("s", "g")),
    ("subscribe_ephemeral", |c| c.subscribe_ephemeral("s", "g")),
    ("bind_subject", |c| c.bind_subject("s", "a.*")),
    ("publish_subject", |c| {
        c.publish_subject("a.b", &message(b"m")).map(drop)
    }),
    ("subscribe_subject", |c| c.subscribe_subject("a.b", "g")),
    ("subscribe_subject_filtered", |c| {
        c.subscribe_subject_filtered("a.*", "g")
    }),
    ("register_responder", |c| c.register_responder("a.b", "g")),
    ("request", |c| {
        c.request("a.b", b"m", Duration::ZERO).map(drop)
    }),
    ("serve_requests", |c| {
        c.serve_requests(1, Duration::ZERO, <[u8]>::to_vec)
            .map(drop)
    }),
];

/// Runs `check` once for every request in [`REQUESTS`], each on its own connection to a broker that
/// answers with `answer`.
fn for_every_request(
    answer: fn(FrameType) -> Vec<(FrameType, Vec<u8>)>,
    check: fn(&str, Result<(), ClientError>, &mut Client),
) {
    std::thread::scope(|scope| {
        for &(name, request) in REQUESTS {
            scope.spawn(move || {
                let addr = broker(move |peer| peer.serve(|ty, _| answer(ty)));
                let mut client = connect(addr);
                let result = request(&mut client);
                check(name, result, &mut client);
            });
        }
    });
}

#[test]
fn a_late_ack_is_never_taken_for_the_next_message() {
    let (gave_up, client_gave_up) = mpsc::channel();
    let (sent, late_ack_sent) = mpsc::channel();
    let addr = broker(move |mut peer| {
        peer.recv().unwrap();
        client_gave_up.recv().unwrap();
        peer.send(&[pub_ack(41)]);
        sent.send(()).unwrap();
        // The second message is never answered, so it must never look stored.
        while peer.recv().is_some() {}
    });
    let mut client = connect(addr);

    let first = client.produce(&message(b"first"));
    assert!(matches!(first, Err(ClientError::Io(_))), "{first:?}");
    gave_up.send(()).unwrap();
    late_ack_sent.recv().unwrap();

    let second = client.produce(&message(b"second"));
    assert!(matches!(second, Err(ClientError::Closed)), "{second:?}");
}

#[test]
fn every_request_that_gets_no_reply_closes_the_client() {
    for_every_request(
        |_| Vec::new(),
        |name, result, client| {
            assert!(
                matches!(result, Err(ClientError::Io(_))),
                "{name}: {result:?}"
            );
            assert!(client.is_closed(), "{name}");
            let next = client.ping();
            assert!(
                matches!(next, Err(ClientError::Closed)),
                "{name}, then ping: {next:?}"
            );
        },
    );
}

#[test]
fn every_request_that_gets_a_senseless_reply_closes_the_client() {
    for_every_request(
        |_| vec![(FrameType::Connect, Vec::new())],
        |name, result, client| {
            assert!(
                matches!(result, Err(ClientError::Unexpected(FrameType::Connect))),
                "{name}: {result:?}"
            );
            assert!(client.is_closed(), "{name}");
        },
    );
}

#[test]
fn a_refused_request_leaves_the_client_usable() {
    for_every_request(
        |ty| match ty {
            FrameType::Ping => vec![pong()],
            _ => vec![(FrameType::Err, b"refused".to_vec())],
        },
        |name, result, client| {
            // `produce_stream` counts refusals instead of failing.
            assert!(
                matches!(result, Ok(()) | Err(ClientError::Server(_))),
                "{name}: {result:?}"
            );
            assert!(!client.is_closed(), "{name}");
            client.ping().unwrap_or_else(|e| panic!("{name}: {e}"));
        },
    );
}

#[test]
fn a_request_cut_off_while_being_sent_closes_the_client() {
    let (done, test_done) = mpsc::channel::<()>();
    let addr = broker(move |peer| {
        // Never reads, so a request larger than the socket buffers cannot be sent whole.
        let _ = test_done.recv();
        drop(peer);
    });
    let mut client = connect(addr);
    let result = client.produce(&message(&vec![0; 12 << 20]));
    assert!(matches!(result, Err(ClientError::Io(_))), "{result:?}");
    assert!(client.is_closed());
    drop(done);
}

#[test]
fn a_fire_and_forget_publish_owes_no_reply() {
    let addr = broker(|peer| {
        peer.serve(|ty, _| match ty {
            FrameType::Pub => Vec::new(),
            _ => vec![pong()],
        });
    });
    let mut client = connect(addr);
    client.produce_fire_and_forget(&message(b"m")).unwrap();
    client.ping().unwrap();
    client
        .produce_with_ack_level(&message(b"m"), AckLevel::NoAck)
        .unwrap();
    client.ping().unwrap();
    let mut producer = client.fire_and_forget_producer();
    producer.send(&message(b"m")).unwrap();
    producer.flush().unwrap();
    drop(producer);
    client.ping().unwrap();
}

#[test]
fn a_request_that_cannot_be_encoded_leaves_the_client_usable() {
    let addr = broker(|peer| peer.serve(|_, _| vec![pong()]));
    let mut client = connect(addr);
    let too_large = client.produce(&message(&vec![0; 17 << 20]));
    assert!(
        matches!(too_large, Err(ClientError::Frame(_) | ClientError::Body(_))),
        "{too_large:?}"
    );
    assert!(!client.is_closed());
    client.ping().unwrap();
}

/// A broker that puts a confirmation and a transaction check in front of every reply.
fn chatty_broker() -> SocketAddr {
    let mut next = 0;
    broker(move |peer| {
        peer.serve(move |ty, _| {
            let reply = match ty {
                FrameType::Ping => pong(),
                FrameType::Pub => {
                    next += 1;
                    pub_ack(next - 1)
                }
                FrameType::Ack => (FrameType::AckStatus, vec![1]),
                FrameType::Flow => flow_end(),
                other => panic!("unexpected request {other:?}"),
            };
            vec![consumed(900), txn_check(b"t"), reply]
        });
    })
}

#[test]
fn a_notice_is_never_taken_for_a_reply() {
    let mut client = connect(chatty_broker());
    client.ping().unwrap();
    assert_eq!(client.produce(&message(b"m")).unwrap(), 0);
    let acks = client.produce_window(&[message(b"m"), message(b"n")]);
    let offsets: Vec<u64> = acks.unwrap().iter().map(|ack| ack.offset).collect();
    assert_eq!(offsets, [1, 2]);
    assert_eq!(client.ack_many(&[(0, 1), (1, 1)]).unwrap(), [true, true]);
    let streamed = client.produce_stream([message(b"m"), message(b"n")], 2);
    assert_eq!(streamed.unwrap().last_offset, Some(4));
    let mut producer = client.pipelined_producer();
    producer.produce(&message(b"m")).unwrap();
    assert_eq!(producer.finish().unwrap().last_offset, Some(5));
    // The notices do not use up the fetch's credit either.
    assert!(client.fetch(1).unwrap().messages.is_empty());
    client.ping().unwrap();
}

#[test]
fn a_confirmation_that_arrived_earlier_is_still_found() {
    let addr = broker(|peer| {
        peer.serve(|ty, _| match ty {
            FrameType::Ping => vec![consumed(7), pong()],
            // A retry of an earlier message: the broker answers with that message's offset.
            FrameType::Pub => vec![(FrameType::PubAckDuplicate, pub_ack(7).1)],
            other => panic!("unexpected request {other:?}"),
        });
    });
    let mut client = connect(addr);
    client.ping().unwrap();
    let confirmation = client.produce_confirmed(&message(b"retry"), Duration::ZERO);
    assert_eq!(confirmation.unwrap().outcome, ConfirmOutcome::Consumed);
}

#[test]
fn waiting_for_a_confirmation_leaves_no_reply_behind() {
    // The broker confirms on the given ping, always right after the Pong, as the real one does.
    for confirm_on in 1..=3 {
        let addr = broker(move |peer| {
            let (mut pings, mut next) = (0, 7);
            peer.serve(move |ty, _| match ty {
                FrameType::Ping => {
                    pings += 1;
                    if pings == confirm_on {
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
        });
        let mut client = connect(addr);
        let confirmation = client
            .produce_confirmed(&message(b"m"), Duration::from_secs(5))
            .unwrap();
        assert_eq!(confirmation.offset, 7);
        assert_eq!(confirmation.outcome, ConfirmOutcome::Consumed);
        assert_eq!(client.produce(&message(b"next")).unwrap(), 8);
    }
}

#[test]
fn a_confirmation_wait_outlasts_a_slow_broker_but_not_its_deadline() {
    let addr = broker(|mut peer| {
        peer.recv().unwrap();
        peer.send(&[pub_ack(7)]);
        // Longer than the client's read timeout, well within its deadline.
        peer.recv().unwrap();
        std::thread::sleep(Duration::from_millis(250));
        peer.send(&[pong(), consumed(7)]);
        peer.recv().unwrap();
        peer.send(&[pub_ack(8)]);
        // From here on, silent.
        while peer.recv().is_some() {}
    });
    let mut client = connect(addr);
    let slow = client.produce_confirmed(&message(b"m"), Duration::from_secs(5));
    assert_eq!(slow.unwrap().outcome, ConfirmOutcome::Consumed);

    // The message is stored, so the caller must learn that, not get an error it would retry on.
    let silent = client
        .produce_confirmed(&message(b"n"), Duration::from_millis(50))
        .unwrap();
    assert_eq!(silent.offset, 8);
    assert_eq!(silent.outcome, ConfirmOutcome::LocalTimeout);
    assert!(client.is_closed(), "the broker still owes a Pong");
}

#[test]
fn the_transaction_listener_leaves_no_reply_behind() {
    let addr = broker(|peer| {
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
                vec![(FrameType::Ok, Vec::new())]
            }
            FrameType::Pub => vec![pub_ack(7)],
            other => panic!("unexpected request {other:?}"),
        });
    });
    let mut client = connect(addr);
    let mut asked = Vec::new();
    let answered = client.run_transaction_listener(
        |id| {
            asked.push(id.to_vec());
            TxnDecision::Commit
        },
        Duration::from_millis(50),
    );
    assert_eq!(answered.unwrap(), 2);
    assert_eq!(asked, [b"one", b"two"]);
    assert_eq!(client.produce(&message(b"m")).unwrap(), 7);
}

#[test]
fn a_transaction_check_met_by_another_request_is_answered_later() {
    let addr = broker(|peer| {
        let mut pings = 0;
        peer.serve(move |ty, _| match ty {
            FrameType::Ping => {
                pings += 1;
                if pings == 1 {
                    vec![txn_check(b"kept"), txn_check(b"committed"), pong()]
                } else {
                    vec![pong()]
                }
            }
            FrameType::TxnCommit => vec![pub_ack(7)],
            FrameType::TxnCheckResult => vec![(FrameType::Ok, Vec::new())],
            other => panic!("unexpected request {other:?}"),
        });
    });
    let mut client = connect(addr);
    client.ping().unwrap();
    // Resolved by the producer itself, so there is nothing left to ask.
    assert_eq!(client.commit(&TxnId::new(*b"committed")).unwrap(), 7);
    let mut asked = Vec::new();
    let answered = client.run_transaction_listener(
        |id| {
            asked.push(id.to_vec());
            TxnDecision::Rollback
        },
        Duration::ZERO,
    );
    assert_eq!(answered.unwrap(), 1);
    assert_eq!(asked, [b"kept"]);
}

#[test]
fn dropping_a_streaming_consumer_leaves_the_client_in_step() {
    // Serves two records per window from an endless stream, so there is always a read-ahead in flight.
    let addr = broker(|peer| {
        peer.serve(|ty, body| match ty {
            FrameType::StreamFetch => {
                let start = decode_stream_fetch(body).unwrap().start_offset;
                let deliver = |offset| {
                    let mut body = Vec::new();
                    encode_deliver(
                        &DeliverBody {
                            offset,
                            generation: 0,
                            flags: 0,
                            timestamp_ms: 0,
                            key: b"",
                            headers: b"",
                            payload: b"m",
                        },
                        &mut body,
                    )
                    .unwrap();
                    (FrameType::Deliver, body)
                };
                vec![deliver(start), deliver(start + 1), flow_end()]
            }
            FrameType::Ping => vec![pong()],
            other => panic!("unexpected request {other:?}"),
        });
    });
    let mut client = connect(addr);
    let config = StreamConsumerConfig {
        max_records: 2,
        ..StreamConsumerConfig::default()
    };
    let first_offset = |client: &mut Client| {
        let batch = client.streaming_consumer_with("g", &config).next_batch();
        batch.unwrap().messages[0].offset
    };
    assert_eq!(first_offset(&mut client), 0);
    client.ping().unwrap();
    // A new consumer must not be handed the old one's read-ahead either.
    assert_eq!(first_offset(&mut client), 0);
    assert_eq!(first_offset(&mut client), 0);
    assert!(!client.is_closed());
}
