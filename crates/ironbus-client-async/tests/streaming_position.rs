// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a streaming consumer reads next, and what it has committed.
//!
//! The async twin of the sync client's test of the same name: against a scripted broker, so that a test
//! can leave holes in the log, refuse a commit, and see when each commit is sent.

mod scripted;

use ironbus_client_async::{
    AsyncClient, ClientConfig, ClientError, StreamBatch, StreamConsumerConfig,
};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_stream_commit, decode_stream_fetch, encode_gap_marker, GapMarkerBody,
};
use scripted::{broker, deliver, flow_end};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::time::Duration;
use tokio::time::timeout;

/// Serves a log with one message at each of `offsets`, refusing the first `refusals` commits. Returns
/// its address and every commit it receives.
fn log(offsets: &'static [u64], mut refusals: u32) -> (SocketAddr, mpsc::Receiver<u64>) {
    let (seen, commits) = mpsc::channel();
    let addr = broker(move |peer| {
        peer.serve(|ty, body| match ty {
            FrameType::StreamFetch => {
                let req = decode_stream_fetch(body).unwrap();
                let present = offsets.iter().filter(|offset| **offset >= req.start_offset);
                let mut frames: Vec<_> = present
                    .take(req.max_records as usize)
                    .map(|offset| deliver(*offset))
                    .collect();
                frames.push(flow_end());
                frames
            }
            FrameType::StreamCommit => {
                let _ = seen.send(decode_stream_commit(body).unwrap().up_to);
                if refusals > 0 {
                    refusals -= 1;
                    return vec![(FrameType::Err, b"refused".to_vec())];
                }
                vec![(FrameType::Ok, Vec::new())]
            }
            other => panic!("unexpected request {other:?}"),
        });
    });
    (addr, commits)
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
        let (addr, commits) = log(&[0, 1, 2, 3], 0);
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
        let (addr, commits) = log(&[0, 5, 6, 20, 21], 0);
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

#[tokio::test]
async fn a_reported_gap_moves_the_position_past_it() {
    let addr = broker(|peer| {
        peer.serve(|ty, body| {
            assert_eq!(ty, FrameType::StreamFetch);
            let start = decode_stream_fetch(body).unwrap().start_offset;
            if start >= 50 {
                return vec![deliver(start), flow_end()];
            }
            let mut gap = Vec::new();
            encode_gap_marker(
                &GapMarkerBody {
                    from: start,
                    to: 50,
                    bytes_skipped: 0,
                    reason: 1,
                },
                &mut gap,
            );
            vec![(FrameType::GapMarker, gap), flow_end()]
        });
    });
    let mut client = connect(addr).await;
    let mut consumer = client.streaming_consumer_with("g", &config(false));
    let batch = consumer.next_batch().await.unwrap();
    assert!(batch.is_empty());
    assert_eq!(batch.gaps[0].to, 50);
    assert_eq!(consumer.next_offset(), 50);
}

#[tokio::test]
async fn a_refused_commit_loses_no_batch() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], 1);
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
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2, 2]);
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
