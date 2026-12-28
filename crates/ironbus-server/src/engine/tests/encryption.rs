// SPDX-License-Identifier: MIT OR Apache-2.0
//! With encryption at rest (#780), a broker does the same as without.

use super::consumer::{Fs, CONSUMER, GROUP};
use super::*;
use ironbus_storage::crypto::AeadKey;

/// Starts a broker that encrypts what it stores on `disk`.
pub(super) fn start(disk: &Fs, config: &EngineConfig) -> TestEngine<Fs> {
    let clock = Arc::new(ManualClock::new());
    let at_rest = AtRestCrypto::with_key(7, AeadKey::from_bytes([3; 32]));
    Engine::open_with_at_rest(disk.clone(), clock, config.clone(), at_rest).unwrap()
}

/// The subject is encrypted, too, but not forgotten.
#[test]
fn a_filter_finds_encrypted_messages() {
    for stream in ["", "orders"] {
        let disk = Fs::new();
        for (round, only) in [(0, "a.*"), (1, "b.*")] {
            let mut e = start(&disk, &config(10, 5));
            for (payload, subject) in [(b"1", "a.x"), (b"2", "b.x"), (b"3", "a.y"), (b"4", "b.y")] {
                let subject = subject.as_bytes();
                e.produce_in_stream_with_subject(stream, &append_at(payload), subject)
                    .unwrap();
            }
            let to = Subscription {
                filter: Some(only),
                ..Subscription::to(stream, only)
            };
            e.subscribe(&to, CONSUMER).unwrap();
            let mut found = Vec::new();
            // The engine also says when it has skipped a message.
            for _ in 0..12 {
                if let Poll::Message(delivery) = e.poll_in_stream(stream, only, 0).unwrap() {
                    found.extend_from_slice(&delivery.record.payload);
                }
            }
            let expected = if round == 0 {
                b"13".to_vec()
            } else {
                b"2424".to_vec()
            };
            assert_eq!(found, expected, "{stream:?} {only}");
            assert!(matches!(
                e.poll_in_stream(stream, GROUP, 0),
                Ok(Poll::Message(_))
            ));
        }
        let dir = match StreamId::named(stream) {
            Ok(id) => (disk.subdir("streams").unwrap())
                .subdir(&stream_subdir_name(id.name()))
                .unwrap(),
            Err(_) => disk,
        };
        let segment = dir.open(&segment_file_name(0)).unwrap().snapshot();
        assert!(!segment.windows(3).any(|part| part == b"a.x"), "{stream:?}");
    }
}
