// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the memory that an engine keeps.

use super::*;
use crate::registry::tests::bytes_kept;

/// How much memory the write buffer of a log keeps at most. The tests allow one more, because the threads that open logs
/// change what is counted here a little.
const BUFFER: usize = 64 << 10;

/// A log that has got a long message does not keep the memory that it took to write it. The same goes for the log of
/// its dead letters.
#[cfg(unix)]
#[test]
fn a_long_message_does_not_keep_its_memory() {
    use ironbus_storage::fs::StdFs;
    for kind in kinds::<StdFs>() {
        let kept = |len: usize| {
            let dir = tempfile::tempdir().unwrap();
            let payload = vec![1; len];
            let (e, kept) = bytes_kept(|| {
                let config = EngineConfig {
                    storage_mode: kind.storage_mode,
                    ..config(10, 1)
                };
                let fs = StdFs::new(dir.path().to_path_buf());
                let mut e = Engine::open(fs, Arc::new(ManualClock::new()), config).unwrap();
                (kind.declare)(&mut e).unwrap();
                try_publish_to(&mut e, kind.stream, b"key", &payload).unwrap();
                // Nobody confirms it.
                for now in [0, 1_000] {
                    (kind.poll)(&mut e, "g", now).unwrap();
                }
                e
            });
            assert_eq!(e.counters().dead_lettered, 1, "{}", kind.name);
            kept
        };
        // The first long one leaves a buffer that all logs share.
        let [short, _, long] = [1, 1 << 20, 1 << 20].map(kept);
        let limit = short + 3 * BUFFER;
        assert!(long < limit, "{}: {short}, then {long}", kind.name);
    }
}

/// Neither does a message that is refused, because the disk is full.
#[test]
fn a_refused_message_does_not_keep_its_memory() {
    for kind in kinds() {
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            ..config(10, 5)
        };
        let kept = |is_refused: bool| {
            let payload = vec![1; 1 << 20];
            let (disk, open) = limited_disk(InMemoryFs::new(), config.clone());
            let (_e, kept) = bytes_kept(|| {
                let mut e = open();
                (kind.declare)(&mut e).unwrap();
                kind.publish(&mut e, 0).unwrap();
                disk.set_free(100_000);
                if is_refused {
                    let refused = try_publish_to(&mut e, kind.stream, b"key", &payload);
                    assert!(refused.is_err_and(|e| e.is_at_capacity()), "{}", kind.name);
                }
                e
            });
            kept
        };
        // The first refused one leaves a buffer that all logs share.
        let [before, _, after] = [false, true, true].map(kept);
        let limit = before + 2 * BUFFER;
        assert!(after < limit, "{}: {before}, then {after}", kind.name);
    }
}
