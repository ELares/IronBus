// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the numbers in the metrics that are about the messages of all streams together.

use super::consumer::Fs;
use super::*;
use crate::flusher::Synced;

fn start(storage_mode: StorageMode) -> TestEngine<Fs> {
    let config = EngineConfig {
        storage_mode,
        compression: Codec::Lz4,
        ..config(10, 5)
    };
    Engine::open(Fs::new(), Arc::new(ManualClock::new()), config).unwrap()
}

/// How many syncs and commits were measured, and how long they took.
fn measured(e: &TestEngine<Fs>) -> [(u64, u64); 2] {
    let registry = e.registry();
    let histograms = [registry.fsync_duration(), registry.produce_ack_latency()];
    histograms.map(|histogram| (histogram.count(), histogram.sum_nanos()))
}

/// A message counts with what its producer has sent, although the broker compresses it. This is the same for every kind of stream.
#[test]
fn each_message_counts() {
    for kind in kinds::<Fs>() {
        let mut e = start(kind.storage_mode);
        (kind.declare)(&mut e).unwrap();
        let message = Append {
            headers: b"some headers",
            ..part_keyed(b"key", &[7; 1000])
        };
        for count in 1..4 {
            e.produce_in_stream(kind.stream, &message).unwrap();
            let Counters {
                produced,
                produced_bytes,
                ..
            } = e.counters();
            assert_eq!((produced, produced_bytes), (count, count * 1015));
            assert_eq!(measured(&e), [(count, 0); 2], "{}", kind.name);
            let stored = e.stored_size().bytes;
            assert_eq!(stored, kind.log(&e).durable_record_bytes());
            assert!((1..count * 1000).contains(&stored), "{}", kind.name);
        }
        // Those that are only the parts of other streams, or empty, count, too.
        let others = match kind.name {
            "default" => 0,
            "named" | "shared" => 1,
            _ => 2,
        };
        let segments = kind.log(&e).stored_size().segments + others;
        assert_eq!(e.stored_size().segments, segments, "{}", kind.name);
    }
}

/// Each file that a commit has synced counts once, and so does the commit. Its producers have also waited for the actor.
#[test]
fn the_syncs_for_named_streams_are_measured() {
    let mut e = start(StorageMode::PerStreamLogs);
    let mut commit = |results: Vec<std::io::Result<()>>| {
        for stream in ["a", "b", "c"].iter().take(results.len()) {
            let to = Destination {
                stream,
                ..Destination::default()
            };
            e.append_to_named(&to, &append_at(b"x"), None).unwrap();
        }
        let (commit, files) = e.begin_named_commit();
        assert_eq!(files.len(), results.len());
        e.log.clock_clone().advance_millis(50);
        let synced = Synced {
            // The first two were synced at the same time.
            rounds: results.len().div_ceil(2) as u64,
            nanos: 40_000_000 * u64::from(!results.is_empty()),
            results,
        };
        e.complete_named_commit(commit, synced);
        measured(&e)
    };
    assert_eq!(commit(vec![]), [(0, 0); 2]);
    let all = commit(vec![Ok(()), Ok(()), Ok(())]);
    assert_eq!(all, [(3, 60_000_000), (1, 50_000_000)]);
    // Nobody gets an answer because of a sync that has failed.
    let failure = || Err(std::io::Error::other("the disk has failed"));
    let one = commit(vec![Ok(()), failure()]);
    assert_eq!(one, [(4, 100_000_000), (2, 100_000_000)]);
    assert_eq!(commit(vec![failure()]), one);
}

/// The broker closes streams that nobody uses. Their messages are still on the disk.
#[test]
fn the_messages_of_closed_streams_count() {
    let mut e = start(StorageMode::PerStreamLogs);
    for stream in ["", "a", "b"] {
        try_publish_to(&mut e, stream, b"", b"message").unwrap();
    }
    let size = e.stored_size();
    assert_eq!(size.bytes, 3 * e.durable_record_bytes());
    assert_eq!(size.segments, 3);
    e.evict_named_stream(&sid("a")).unwrap();
    assert!(!e.streams.is_open(&sid("a")));
    assert_eq!(e.stored_size(), size);
    try_publish_to(&mut e, "a", b"", b"message").unwrap();
    assert_eq!(e.stored_size().bytes, 4 * e.durable_record_bytes());
}
