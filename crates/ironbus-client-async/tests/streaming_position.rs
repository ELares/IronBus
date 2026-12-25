// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a streaming consumer reads next, and what it has committed.
//!
//! The async twin of the sync client's test of the same name: against a scripted broker, so that a test
//! can leave holes in the log, refuse a commit, and see when each commit is sent.

mod scripted;

use ironbus_client_async::{
    AsyncClient, ClientConfig, ClientError, Fetch, Gap, Message, StreamBatch, StreamConsumerConfig,
    Truncation,
};
use ironbus_core::types::RecordFlags;
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_stream_commit, decode_stream_fetch, encode_gap_marker, GapMarkerBody,
};
use scripted::{broker, deliver, deliver_with, flow_end};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::time::Duration;
use tokio::time::timeout;

type Frame = (FrameType, Vec<u8>);

/// Serves what `read` returns for the start of a fetch and its size, refusing the commits that `refuse`
/// picks. Returns its address and every commit it receives.
fn serving(
    mut read: impl FnMut(u64, usize) -> Vec<Frame> + Send + 'static,
    mut refuse: impl FnMut(u64) -> bool + Send + 'static,
) -> (SocketAddr, mpsc::Receiver<u64>) {
    let (seen, commits) = mpsc::channel();
    let addr = broker(move |peer| {
        peer.serve(|ty, body| match ty {
            FrameType::StreamFetch => {
                let req = decode_stream_fetch(body).unwrap();
                let mut frames = read(req.start_offset, req.max_records as usize);
                frames.push(flow_end());
                frames
            }
            FrameType::StreamCommit => {
                let up_to = decode_stream_commit(body).unwrap().up_to;
                let _ = seen.send(up_to);
                if refuse(up_to) {
                    vec![(FrameType::Err, b"refused".to_vec())]
                } else {
                    vec![(FrameType::Ok, Vec::new())]
                }
            }
            other => panic!("unexpected request {other:?}"),
        });
    });
    (addr, commits)
}

/// Serves a log with one message at each of `offsets`.
fn log(
    offsets: &'static [u64],
    refuse: impl FnMut(u64) -> bool + Send + 'static,
) -> (SocketAddr, mpsc::Receiver<u64>) {
    let read = move |start, max| {
        let present = offsets.iter().filter(|offset| **offset >= start);
        present.take(max).map(|offset| deliver(*offset)).collect()
    };
    serving(read, refuse)
}

fn never(_: u64) -> bool {
    false
}

async fn connect(addr: SocketAddr) -> AsyncClient {
    let config = ClientConfig {
        understands_streaming: true,
        ..ClientConfig::default()
    };
    AsyncClient::connect_with(addr, &config).await.unwrap()
}

/// Windows of two messages, committed one by one.
fn config(read_ahead: bool) -> StreamConsumerConfig {
    StreamConsumerConfig {
        max_records: 2,
        commit_every_batches: 1,
        read_ahead,
        ..StreamConsumerConfig::default()
    }
}

fn offsets(batch: &StreamBatch) -> Vec<u64> {
    batch.messages.iter().map(|m| m.offset).collect()
}

#[tokio::test]
async fn a_batch_is_committed_only_once_the_caller_asks_for_the_next() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], never);
        let mut client = connect(addr).await;
        let mut consumer = client.streaming_consumer_with("g", &config(read_ahead));

        // The caller is still processing this batch, so a crash now has to bring it back.
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        assert_eq!(consumer.committed_offset(), 0);
        assert_eq!(commits.try_iter().count(), 0);

        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(consumer.committed_offset(), 2);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2]);

        // Nothing new: the caller has caught up.
        assert!(consumer.next_batch().await.unwrap().is_empty());
        assert_eq!(consumer.committed_offset(), 4);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [4]);
    }
}

#[tokio::test]
async fn a_hole_in_the_log_does_not_repeat_messages() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 5, 6, 20, 21], never);
        let mut client = connect(addr).await;
        let mut consumer = client.streaming_consumer_with("g", &config(read_ahead));
        for expected in [&[0, 5][..], &[6, 20], &[21], &[]] {
            assert_eq!(offsets(&consumer.next_batch().await.unwrap()), expected);
        }
        assert_eq!(consumer.next_offset(), 22);
        assert_eq!(consumer.finish().await.unwrap(), 22);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [6, 21, 22]);
    }
}

/// The notice that the messages from `from` up to `to` are gone.
fn gap(from: u64, to: u64) -> Frame {
    let gap = GapMarkerBody {
        from,
        to,
        bytes_skipped: 0,
        reason: 1,
    };
    let mut body = Vec::new();
    encode_gap_marker(&gap, &mut body);
    (FrameType::GapMarker, body)
}

#[tokio::test]
async fn a_window_without_messages_is_not_the_end_of_the_stream() {
    for read_ahead in [false, true] {
        // A notice about lost messages can fill a window.
        let read = |start, _| match start {
            0 | 50 => vec![deliver(start)],
            1..=49 => vec![gap(start, 50)],
            51..=59 => vec![gap(start, 60)],
            _ => Vec::new(),
        };
        let (addr, _commits) = serving(read, never);
        let mut client = connect(addr).await;
        let mut consumer = client.streaming_consumer_with("g", &config(read_ahead));
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0]);
        let batch = consumer.next_batch().await.unwrap();
        assert_eq!(offsets(&batch), [50]);
        assert_eq!((batch.gaps[0].from, batch.gaps[0].to), (1, 50));
        // Here it does end, and the caller still hears about the loss.
        let batch = consumer.next_batch().await.unwrap();
        assert!(batch.is_empty());
        assert_eq!((batch.gaps[0].from, batch.gaps[0].to), (51, 60));
        assert_eq!(consumer.next_offset(), 60);
    }
}

#[tokio::test]
async fn a_refused_commit_is_reported_once_and_loses_no_batch() {
    for read_ahead in [false, true] {
        // Retention has passed offset 2, so a commit below 3 is refused for good.
        let (addr, commits) = log(&[0, 1, 2, 3, 4, 5], |up_to| up_to < 3);
        let mut client = connect(addr).await;
        let mut consumer = client.streaming_consumer_with("g", &config(read_ahead));
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);

        let refused = consumer.next_batch().await;
        assert!(
            matches!(refused, Err(ClientError::Server(_))),
            "{refused:?}"
        );
        assert_eq!(
            (consumer.committed_offset(), consumer.next_offset()),
            (0, 2)
        );

        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [4, 5]);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2, 4]);
    }
}

#[tokio::test]
async fn a_refused_commit_at_the_end_does_not_hide_later_messages() {
    let mut fetches = 0;
    let read = move |start, _| {
        fetches += 1;
        // The third message arrives after the consumer has reached the end once.
        match start {
            0 => vec![deliver(0), deliver(1)],
            2 if fetches > 2 => vec![deliver(2)],
            _ => Vec::new(),
        }
    };
    let (addr, _commits) = serving(read, |_| true);
    let mut client = connect(addr).await;
    let mut consumer = client.streaming_consumer_with("g", &config(false));
    assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
    assert!(consumer.next_batch().await.is_err());
    assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2]);
}

#[tokio::test]
async fn a_batch_is_committed_even_if_the_next_one_cannot_be_read() {
    for read_ahead in [false, true] {
        let read = |start, _| match start {
            0 => vec![deliver(0), deliver(1)],
            _ => vec![deliver_with(
                2,
                RecordFlags::COMPRESSED.bits(),
                b"",
                b"\xffgarbled",
            )],
        };
        let (addr, commits) = serving(read, never);
        let mut client = connect(addr).await;
        let mut consumer = client.streaming_consumer_with("g", &config(read_ahead));
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        let unreadable = consumer.next_batch().await;
        assert!(
            matches!(unreadable, Err(ClientError::Decompress { .. })),
            "{unreadable:?}"
        );
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2]);
        assert_eq!(consumer.committed_offset(), 2);
    }
}

#[tokio::test]
async fn committing_now_covers_the_batch_in_hand_and_keeps_the_next_one() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], never);
        let mut client = connect(addr).await;
        let config = StreamConsumerConfig {
            commit_every_batches: 100,
            ..config(read_ahead)
        };
        let mut consumer = client.streaming_consumer_with("g", &config);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        consumer.commit_now().await.unwrap();
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2]);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(consumer.committed_offset(), 2);
    }
}

#[test]
fn the_next_offset_is_behind_everything_the_window_covers() {
    let fetch = |messages: &[u64], gap_to: Option<u64>, trimmed_to: Option<u64>| Fetch {
        messages: messages
            .iter()
            .map(|&offset| Message {
                offset,
                generation: 0,
                flags: 0,
                timestamp_ms: 0,
                key: Vec::new(),
                headers: Vec::new(),
                payload: Vec::new(),
            })
            .collect(),
        gaps: gap_to
            .map(|to| Gap {
                from: 0,
                to,
                bytes_skipped: 0,
                reason: 1,
            })
            .into_iter()
            .collect(),
        truncations: trimmed_to
            .map(|earliest_retained| Truncation {
                earliest_retained,
                skipped: 1,
            })
            .into_iter()
            .collect(),
        ..Fetch::default()
    };
    for (window, next) in [
        (fetch(&[], None, None), 10),
        (fetch(&[10, 14], None, None), 15),
        (fetch(&[14], Some(12), None), 15),
        (fetch(&[10], Some(20), None), 20),
        (fetch(&[], None, Some(30)), 30),
        (fetch(&[3], Some(5), Some(4)), 10),
    ] {
        assert_eq!(window.next_offset(10), next, "{window:?}");
    }
}

#[tokio::test]
async fn a_cancelled_call_does_not_move_the_position() {
    // Answers fetches, but never a commit.
    let addr = broker(|peer| {
        peer.serve(|ty, body| match ty {
            FrameType::StreamFetch => {
                let start = decode_stream_fetch(body).unwrap().start_offset;
                vec![deliver(start), deliver(start + 1), flow_end()]
            }
            _ => Vec::new(),
        });
    });
    let mut client = connect(addr).await;
    let mut consumer = client.streaming_consumer_with("g", &config(true));
    assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
    let cancelled = timeout(Duration::from_millis(50), consumer.next_batch()).await;
    assert!(cancelled.is_err(), "the commit was answered: {cancelled:?}");
    assert_eq!(
        (consumer.committed_offset(), consumer.next_offset()),
        (0, 2)
    );
    assert!(matches!(
        consumer.next_batch().await,
        Err(ClientError::Closed)
    ));
}
