// SPDX-License-Identifier: MIT OR Apache-2.0
//! With encryption at rest (#780), a broker does the same as without.

use super::consumer::{with_targets, Fs, CONSUMER, GROUP};
use super::*;
use ironbus_proto::message::AckOp;
use ironbus_storage::crypto::AeadKey;
use ironbus_storage::naming::parse_segment_file_name;
use ironbus_storage::offline::find_logs;

/// What nobody may find in the files.
const SECRET: &[u8] = b"a secret message";

fn key() -> AtRestCrypto {
    AtRestCrypto::with_key(7, AeadKey::from_bytes([3; 32]))
}

fn open(
    disk: &Fs,
    config: &EngineConfig,
    at_rest: AtRestCrypto,
) -> Result<TestEngine<Fs>, EngineError> {
    let clock = Arc::new(ManualClock::new());
    Engine::open_with_at_rest(disk.clone(), clock, config.clone(), at_rest)
}

/// Starts a broker that encrypts what it stores on `disk`.
pub(super) fn start(disk: &Fs, config: &EngineConfig) -> TestEngine<Fs> {
    open(disk, config, key()).unwrap()
}

/// The settings for a stream of this kind, with two places for dead letters.
fn config_of(kind: &Kind<Fs>) -> EngineConfig {
    EngineConfig {
        storage_mode: kind.storage_mode,
        ..with_targets(config(10, 5))
    }
}

fn secret_message() -> Append<'static> {
    Append {
        headers: SECRET,
        ..part_keyed(b"key", SECRET)
    }
}

/// Gets the next message and rejects it, so that there are two dead letters of it.
fn reject_one(kind: &Kind<Fs>, e: &mut TestEngine<Fs>) {
    let got = message((kind.poll)(e, GROUP, 0).unwrap());
    assert_eq!(got.record.headers, SECRET, "{}", kind.name);
    assert_eq!(got.record.payload, SECRET, "{}", kind.name);
    let group = kind.group(GROUP);
    let settled = e.settle(&group, CONSUMER, &got.token, AckOp::Term, 0);
    assert_eq!(settled.unwrap(), Settled::Done, "{}", kind.name);
    assert_eq!(e.dead_letters.count(), 2, "{}", kind.name);
}

/// Lets a broker store all that it can: a message in the stream, two dead letters, and the message of a transaction that is
/// still open.
fn store_everything(kind: &Kind<Fs>, at_rest: AtRestCrypto) -> Fs {
    let disk = Fs::new();
    let mut e = open(&disk, &config_of(kind), at_rest).unwrap();
    (kind.declare)(&mut e).unwrap();
    let sent = secret_message();
    e.produce_in_stream(kind.stream, &sent).unwrap();
    reject_one(kind, &mut e);
    e.txn_prepare(b"open", kind.stream, &sent, b"").unwrap();
    disk
}

/// In how many files in `dir` and below it one can read [`SECRET`].
fn leaks(dir: &Fs) -> usize {
    let files = dir.list().unwrap().into_iter();
    let is_readable = |name: &String| {
        let bytes = dir.open(name).unwrap().snapshot();
        bytes.windows(SECRET.len()).any(|part| part == SECRET)
    };
    let below = dir.list_subdirs().unwrap().into_iter();
    let below = below.map(|name| leaks(&dir.subdir(&name).unwrap()));
    files.filter(is_readable).count() + below.sum::<usize>()
}

#[test]
fn everything_is_encrypted() {
    for kind in kinds() {
        let name = kind.name;
        assert_eq!(leaks(&store_everything(&kind, AtRestCrypto::default())), 4);
        let disk = store_everything(&kind, key());
        assert_eq!(leaks(&disk), 0, "{name}");

        // The next start can read all of it. The position of the group was not saved, so it gets the rejected message again.
        // That one has its dead letters already.
        let mut e = start(&disk, &config_of(&kind));
        reject_one(&kind, &mut e);
        e.txn_commit(b"open").unwrap();
        let got = message((kind.poll)(&mut e, GROUP, 0).unwrap()).record;
        assert_eq!((&got.headers[..], &got.payload[..]), (SECRET, SECRET));
        drop(e);
        assert_eq!(leaks(&disk), 0, "{name}");
    }
}

/// So a broker with a key does not go on with messages that are not encrypted, wherever they are.
#[test]
fn one_log_without_encryption_is_enough_to_refuse_the_start() {
    for kind in kinds() {
        let store = || store_everything(&kind, AtRestCrypto::default());
        let logs = |disk: &Fs| find_logs(disk.clone()).unwrap();
        let paths: Vec<String> = logs(&store()).into_iter().map(|(path, _)| path).collect();
        assert!(paths.len() >= 4, "{}: {paths:?}", kind.name);
        for plain in &paths {
            let disk = store();
            for (_, dir) in logs(&disk).iter().filter(|(path, _)| path != plain) {
                for file in dir.list().unwrap() {
                    if parse_segment_file_name(&file).is_some() {
                        dir.remove(&file).unwrap();
                    }
                }
            }
            let context = format!("{}, {plain:?}", kind.name);
            match open(&disk, &config_of(&kind), key()) {
                Err(EngineError::Storage(StorageError::PlaintextSegmentWithKey { .. })) => {}
                Err(error) => panic!("{context}: {error}"),
                Ok(_) => panic!("{context}: the broker has started"),
            }
        }
    }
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
