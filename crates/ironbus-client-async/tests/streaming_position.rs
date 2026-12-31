// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a streaming consumer reads next, and what it has committed.
//!
//! The async twin of the sync client's test of the same name: against a scripted broker, so that a test
//! can leave holes in the log, refuse a commit, and see when each commit is sent.

mod scripted;

use ironbus_client_async::{
    AsyncClient, AsyncStreamingConsumer, ClientConfig, ClientError, Fetch, Gap, Message,
    StreamBatch, StreamConsumerConfig, StreamStart, Truncation,
};
use ironbus_core::types::RecordFlags;
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_stream_commit, decode_stream_fetch, decode_sub_to, encode_gap_marker,
    encode_stream_info_response, GapMarkerBody, StreamFetchBody, StreamInfoResponseBody,
};
use scripted::{broker, deliver, deliver_with, flow_end, ok, pong, start_at};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::time::Duration;
use tokio::time::timeout;

type Frame = (FrameType, Vec<u8>);

/// What [`serving`] says about the end of its stream.
const END: u64 = 30;

/// Serves what `read` returns for the start of a fetch and its size, refusing the commits that `refuse`
/// picks. The group has not committed anything before. Returns its address and every commit it receives.
fn serving(
    mut read: impl FnMut(u64, usize) -> Vec<Frame> + Send + 'static,
    mut refuse: impl FnMut(u64) -> bool + Send + 'static,
) -> (SocketAddr, mpsc::Receiver<u64>) {
    let (seen, commits) = mpsc::channel();
    let addr = broker(move |peer| {
        peer.serve(|ty, body| match ty {
            FrameType::SubTo => vec![ok()],
            FrameType::StreamFetch => {
                let req = decode_stream_fetch(body).unwrap();
                if req.from_position {
                    return vec![start_at(0)];
                }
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
            FrameType::StreamInfo => {
                let info = StreamInfoResponseBody {
                    exists: true,
                    head: END,
                    earliest: 0,
                    partitions: 1,
                    has_priorities: false,
                    history: None,
                };
                let mut body = Vec::new();
                encode_stream_info_response(&info, &mut body);
                vec![(FrameType::StreamInfo, body)]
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

/// Windows of two messages, committed one by one.
fn config(read_ahead: bool) -> StreamConsumerConfig {
    StreamConsumerConfig {
        max_records: 2,
        commit_every_batches: 1,
        read_ahead,
        ..StreamConsumerConfig::default()
    }
}

async fn consumer_of<'a>(
    client: &'a mut AsyncClient,
    config: &StreamConsumerConfig,
) -> AsyncStreamingConsumer<'a> {
    client
        .streaming_consumer_with("", "g", config)
        .await
        .unwrap()
}

fn offsets(batch: &StreamBatch) -> Vec<u64> {
    batch.messages.iter().map(|m| m.offset).collect()
}

#[tokio::test]
async fn a_batch_is_committed_only_once_the_caller_asks_for_the_next() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], never);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;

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
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
        for expected in [&[0, 5][..], &[6, 20], &[21], &[]] {
            assert_eq!(offsets(&consumer.next_batch().await.unwrap()), expected);
        }
        assert_eq!(consumer.next_offset(), 22);
        assert_eq!(consumer.finish().await.unwrap(), 22);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [6, 21, 22]);
    }
}

#[tokio::test]
async fn a_consumer_can_ask_how_far_behind_it_is() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], never);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
        assert_eq!(consumer.lag().await.unwrap(), END);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        // The next batch can be on its way already. It is not lost, and nothing is committed because of the question.
        for _ in 0..2 {
            assert_eq!(consumer.lag().await.unwrap(), END - 2);
        }
        assert_eq!(commits.try_iter().count(), 0);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(consumer.lag().await.unwrap(), END - 4);

        // For example, if the stream was removed and made again.
        consumer.seek(END + 5).await.unwrap();
        assert_eq!(consumer.lag().await.unwrap(), 0);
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
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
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
        // The broker refuses a commit below 3 for good.
        let (addr, commits) = log(&[0, 1, 2, 3, 4, 5], |up_to| up_to < 3);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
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
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let mut consumer = consumer_of(&mut client, &config(false)).await;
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
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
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

/// A consumer gets the messages in front of one that it cannot read, then an error, and can go on after it.
#[tokio::test]
async fn a_consumer_can_go_on_after_a_message_that_it_cannot_read() {
    for read_ahead in [false, true] {
        let read = |start: u64, max| {
            let garbled = deliver_with(1, RecordFlags::COMPRESSED.bits(), b"", b"\xffgarbled");
            let log = [deliver(0), garbled, deliver(2), deliver(3)];
            let start = usize::try_from(start).unwrap();
            log.into_iter().skip(start).take(max).collect()
        };
        let (addr, commits) = serving(read, never);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0]);
        // It is on its way already if the consumer reads ahead, but it does not stop this.
        consumer.commit_now().await.unwrap();
        assert_eq!(consumer.committed_offset(), 1);
        for _ in 0..2 {
            let unreadable = consumer.next_batch().await;
            assert!(
                matches!(unreadable, Err(ClientError::Decompress { offset: 1, .. })),
                "{unreadable:?}"
            );
        }
        consumer.seek(2).await.unwrap();
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(consumer.finish().await.unwrap(), 4);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [1, 4]);
    }
}

/// A consumer can go back, too. What it has committed stays committed.
#[tokio::test]
async fn a_consumer_can_read_messages_again() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], never);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let mut consumer = consumer_of(&mut client, &config(read_ahead)).await;
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        consumer.seek(0).await.unwrap();
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        assert_eq!(consumer.committed_offset(), 2);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(consumer.finish().await.unwrap(), 4);
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2, 4]);
    }
}

#[tokio::test]
async fn committing_now_covers_the_batch_in_hand_and_keeps_the_next_one() {
    for read_ahead in [false, true] {
        let (addr, commits) = log(&[0, 1, 2, 3], never);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let config = StreamConsumerConfig {
            commit_every_batches: 100,
            ..config(read_ahead)
        };
        let mut consumer = consumer_of(&mut client, &config).await;
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [0, 1]);
        consumer.commit_now().await.unwrap();
        assert_eq!(commits.try_iter().collect::<Vec<_>>(), [2]);
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [2, 3]);
        assert_eq!(consumer.committed_offset(), 2);
    }
}

/// A client that hears nothing for so long gives up, and closes its connection.
#[tokio::test]
async fn a_consumer_does_not_wait_longer_than_its_client() {
    for (wait_ms, expected) in [(1000, 1000), (3001, 3000), (60_000, 3000)] {
        let (asked, waits) = mpsc::channel();
        let addr = broker(move |mut peer| {
            peer.start_streaming(0);
            peer.serve(move |_, body| {
                let fetch = decode_stream_fetch(body).unwrap();
                asked.send(fetch.expires_ms).unwrap();
                vec![flow_end()]
            });
        });
        let limits = ClientConfig {
            read_timeout: Some(Duration::from_secs(4)),
            ..ClientConfig::default()
        };
        let mut client = AsyncClient::connect_with(addr, &limits).await.unwrap();
        let config = StreamConsumerConfig {
            wait: Duration::from_millis(wait_ms),
            ..config(false)
        };
        let mut consumer = consumer_of(&mut client, &config).await;
        assert!(consumer.next_batch().await.unwrap().is_empty());
        assert_eq!(waits.recv().unwrap(), expected);
    }
}

#[test]
fn the_next_offset_is_behind_everything_the_window_covers() {
    let fetch = |messages: &[u64], gap_to: Option<u64>, trimmed_to: Option<u64>| Fetch {
        messages: messages
            .iter()
            .map(|&offset| Message {
                offset,
                ..Message::default()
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
    let addr = broker(|mut peer| {
        peer.start_streaming(0);
        peer.serve(|ty, body| match ty {
            FrameType::StreamFetch => {
                let start = decode_stream_fetch(body).unwrap().start_offset;
                vec![deliver(start), deliver(start + 1), flow_end()]
            }
            _ => Vec::new(),
        });
    });
    let mut client = AsyncClient::connect(addr).await.unwrap();
    let mut consumer = consumer_of(&mut client, &config(true)).await;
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

/// What a consumer asks for.
#[derive(Debug, PartialEq, Eq)]
enum Ask {
    /// The messages from this offset on. The broker may wait so many milliseconds for the first one.
    Fetch(u64, u64),
    Commit(u64),
}

/// Serves a log whose fifth message comes while the consumer waits for it. After that, no more come. Returns its address, and all
/// that the consumer asks for.
fn log_that_grows() -> (SocketAddr, mpsc::Receiver<Ask>) {
    let (tell, asked) = mpsc::channel();
    let addr = broker(move |peer| {
        let mut count = 4;
        peer.serve(|ty, body| match ty {
            FrameType::SubTo => vec![ok()],
            FrameType::StreamFetch => {
                let fetch = decode_stream_fetch(body).unwrap();
                if fetch.from_position {
                    assert_eq!(fetch.expires_ms, 0);
                    return vec![start_at(0)];
                }
                let start = fetch.start_offset;
                let _ = tell.send(Ask::Fetch(start, fetch.expires_ms));
                if fetch.expires_ms > 0 && start == 4 {
                    count = 5;
                }
                let messages = (start..count).take(fetch.max_records as usize);
                messages.map(deliver).chain([flow_end()]).collect()
            }
            FrameType::StreamCommit => {
                let up_to = decode_stream_commit(body).unwrap().up_to;
                let _ = tell.send(Ask::Commit(up_to));
                vec![ok()]
            }
            other => panic!("unexpected request {other:?}"),
        });
    });
    (addr, asked)
}

/// While the broker waits for messages, it cannot do anything else for this client. So the consumer commits first what it is done
/// with, and what it reads ahead does not wait.
#[tokio::test]
async fn a_consumer_only_waits_when_all_is_done() {
    use Ask::{Commit, Fetch};
    for read_ahead in [false, true] {
        let (addr, asked) = log_that_grows();
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let config = StreamConsumerConfig {
            wait: Duration::from_millis(1500),
            ..config(read_ahead)
        };
        let mut consumer = consumer_of(&mut client, &config).await;
        let mut asks = Vec::new();
        for (expected, asks_for) in [
            (&[0, 1][..], &[Fetch(0, 1500)][..]),
            (&[2, 3], &[Fetch(2, 0), Commit(2)]),
            (&[4], &[Fetch(4, 0), Commit(4), Fetch(4, 1500)]),
            (&[], &[Fetch(5, 0), Commit(5), Fetch(5, 1500)]),
            // There is nothing to commit any more.
            (&[], &[Fetch(5, 1500)]),
        ] {
            assert_eq!(offsets(&consumer.next_batch().await.unwrap()), expected);
            // If it reads ahead, it has asked for the next batch before this one was returned.
            asks.extend(asked.try_iter());
            let next = asks_for.len().min(asks.len());
            let now: Vec<_> = asks.drain(..next).collect();
            assert_eq!(now, asks_for, "{read_ahead}, {expected:?}");
        }
        assert_eq!(consumer.finish().await.unwrap(), 5);
        assert_eq!(asked.try_iter().count() + asks.len(), 0);
    }
}

/// What a consumer asks before its first batch, and where it starts then.
#[tokio::test]
async fn a_consumer_starts_where_its_settings_say() {
    let nothing = StreamFetchBody::default();
    let position = StreamFetchBody {
        from_position: true,
        ..nothing
    };
    let time = |start_time_ms| StreamFetchBody {
        start_time_ms: Some(start_time_ms),
        ..nothing
    };
    for (start, asked, expected) in [
        (StreamStart::GroupPosition, Some(position), 7),
        (StreamStart::Offset(3), None, 3),
        (StreamStart::Offset(0), None, 0),
        (StreamStart::Time(5), Some(time(5)), 7),
        // On the wire, 0 stands for no time.
        (StreamStart::Time(0), Some(time(1)), 7),
    ] {
        let (tell, heard) = mpsc::channel();
        let addr = broker(move |mut peer| {
            let (ty, body) = peer.recv().unwrap();
            assert_eq!(ty, FrameType::SubTo);
            let to = decode_sub_to(&body).unwrap();
            assert_eq!((to.stream_id, to.group), (&b"orders"[..], &b"reports"[..]));
            assert!(to.streaming && !to.ephemeral && to.partition.is_none());
            peer.send(&[ok()]);
            peer.serve(|ty, body| match ty {
                FrameType::StreamFetch => {
                    let fetch = decode_stream_fetch(body).unwrap();
                    let _ = tell.send(fetch);
                    if fetch.max_records == 0 {
                        return vec![start_at(7)];
                    }
                    vec![deliver(fetch.start_offset), flow_end()]
                }
                other => panic!("unexpected request {other:?}"),
            });
        });
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let config = StreamConsumerConfig {
            start,
            ..config(false)
        };
        let consumer = client.streaming_consumer_with("orders", "reports", &config);
        let mut consumer = consumer.await.unwrap();
        let at = (consumer.committed_offset(), consumer.next_offset());
        assert_eq!(at, (expected, expected), "{start:?}");
        assert_eq!(heard.try_iter().next(), asked, "{start:?}");
        assert_eq!(offsets(&consumer.next_batch().await.unwrap()), [expected]);
    }
}

/// A broker of version 0.1.0 does not know that the consumer wants to go on where its group has got to. It must not start
/// somewhere else without a word.
#[tokio::test]
async fn a_broker_that_does_not_say_where_it_starts_gets_no_consumer() {
    for start in [StreamStart::GroupPosition, StreamStart::Time(5)] {
        let addr = broker(|peer| {
            peer.serve(|ty, _| match ty {
                FrameType::SubTo => vec![ok()],
                FrameType::StreamFetch => vec![flow_end()],
                FrameType::Ping => vec![pong()],
                other => panic!("unexpected request {other:?}"),
            });
        });
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let config = StreamConsumerConfig {
            start,
            ..config(false)
        };
        let refused = client.streaming_consumer_with("", "g", &config).await;
        let refused = refused.err().unwrap();
        assert!(
            matches!(refused, ClientError::CapabilityNotNegotiated(_)),
            "{refused:?}"
        );
        client.ping().await.unwrap();
    }
}
