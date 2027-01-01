// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the limits of a tenant. The stream of [`kinds`] is the default stream of the tenant `s`.

use super::*;
use crate::tenant::{owner_of, TenantId, TenantQuotas};
use ironbus_core::format::XXH3_PAYLOAD_THRESHOLD;
use ironbus_storage::sim::seeds;

type Fs = InMemoryFs;

const SEGMENT_HEADER: u64 = ironbus_core::format::SEGMENT_HEADER_LEN as u64;

/// The kinds of streams that a tenant can have.
fn tenant_kinds() -> impl Iterator<Item = Kind<Fs>> {
    kinds().into_iter().filter(|kind| !kind.stream.is_empty())
}

fn config_of(kind: &Kind<Fs>) -> EngineConfig {
    EngineConfig {
        storage_mode: kind.storage_mode,
        ..config(100, 5)
    }
}

fn max_streams(max: u64) -> TenantQuotas {
    TenantQuotas {
        max_streams: Some(max),
        ..TenantQuotas::default()
    }
}

fn max_bytes(max: u64) -> TenantQuotas {
    TenantQuotas {
        max_storage_bytes: Some(max),
        ..TenantQuotas::default()
    }
}

/// Sets the limits of the tenant `s`.
fn limit<F: Filesystem>(e: &mut TestEngine<F>, quotas: TenantQuotas) {
    e.set_tenant_quotas(&HashMap::from([(TenantId::parse("s").unwrap(), quotas)]));
}

/// Starts an engine in which the tenant `s` has limits.
fn start(
    fs: &Fs,
    config: &EngineConfig,
    quotas: TenantQuotas,
) -> (TestEngine<Fs>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new());
    let mut e = Engine::open(fs.clone(), Arc::clone(&clock), config.clone()).unwrap();
    limit(&mut e, quotas);
    (e, clock)
}

/// How many bytes a message of `kind` takes up.
fn size_of_one(kind: &Kind<Fs>) -> u64 {
    let (mut e, _) = start(&Fs::new(), &config_of(kind), TenantQuotas::default());
    (kind.declare)(&mut e).unwrap();
    kind.publish(&mut e, 0).unwrap();
    kind.log(&e).durable_record_bytes()
}

/// Whether the message went through. If not, it must be because of the limit.
fn is_accepted<T: std::fmt::Debug>(published: Result<T, EngineError>) -> bool {
    match published {
        Ok(_) => true,
        Err(EngineError::TenantStorageFull) => false,
        Err(error) => panic!("{error}"),
    }
}

/// How many bytes the messages of the tenant `s` take up.
fn stored(e: &TestEngine<Fs>) -> u64 {
    let ids = e.known_named_streams.iter();
    let named = ids.filter(|id| owner_of(id.name()) == "s");
    let named = named.map(|id| match &e.shared_wal {
        Some(wal) => wal.stored_bytes(id),
        None => e.streams.stored_bytes(id),
    });
    let partitioned = e.partitioned.iter();
    let partitioned = partitioned.filter(|(id, _)| owner_of(id.name()) == "s");
    let partitions = partitioned.map(|(_, stream)| -> u64 {
        let logs = (0..stream.count().get()).map(PartitionIndex::new);
        logs.map(|idx| stream.partition(idx).unwrap().durable_record_bytes())
            .sum()
    });
    named.chain(partitions).sum()
}

#[test]
fn a_message_counts_with_its_size_in_the_log() {
    for kind in tenant_kinds() {
        let (e, _) = start(&Fs::new(), &config_of(&kind), TenantQuotas::default());
        check_sizes(e, &kind);
        #[cfg(feature = "encryption")]
        check_sizes(encryption::start(&Fs::new(), &config_of(&kind)), &kind);
    }
}

fn check_sizes(mut e: TestEngine<Fs>, kind: &Kind<Fs>) {
    (kind.declare)(&mut e).unwrap();
    let (key, headers) = (b"key", b"headers");
    // From here on, a record has one more checksum. If it is encrypted, there are 84 bytes around it, and it is the body of
    // another one, for which the same holds.
    let long = usize::try_from(XXH3_PAYLOAD_THRESHOLD).unwrap() - key.len() - headers.len();
    for (len, subject) in [
        (0, ""),
        (1, ""),
        (long - 85, ""),
        (long - 84, ""),
        (long - 1, ""),
        (long, ""),
        (long + 10, ""),
        (5, "s.news"),
    ] {
        // The shared log refuses a subject, and a partitioned stream does not store it.
        let subject = match kind.name {
            "named" => subject.as_bytes(),
            _ => b"",
        };
        let payload = vec![0xab; len];
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key,
            headers,
            payload: &payload,
        };
        let before = kind.log(&e).durable_record_bytes();
        let expected = e.stored_len(&sid("s"), &message, subject);
        e.produce_in_stream_with_subject("s", &message, subject)
            .unwrap();
        let after = kind.log(&e).durable_record_bytes();
        assert_eq!(after - before, expected, "{}: {len} {subject:?}", kind.name);
    }
}

/// This is the same after a restart, and whatever is to happen when a log is full.
#[test]
fn a_tenant_stores_as_much_as_it_may_and_no_more() {
    for kind in tenant_kinds() {
        let one = size_of_one(&kind);
        for (max, fits) in [
            (0, 0),
            (one - 1, 0),
            (one, 1),
            (4 * one - 1, 3),
            (4 * one, 4),
        ] {
            for disk_full_policy in [DiskFullPolicy::DropNew, DiskFullPolicy::DropOldest] {
                let fs = Fs::new();
                let config = EngineConfig {
                    disk_full_policy,
                    ..config_of(&kind)
                };
                let (mut e, _) = start(&fs, &config, max_bytes(max));
                (kind.declare)(&mut e).unwrap();
                for number in 0..fits {
                    kind.publish(&mut e, number).unwrap();
                }
                assert!(!is_accepted(kind.publish(&mut e, 9)), "{} {max}", kind.name);
                assert_eq!(e.counters().produce_rejected, 0, "{}", kind.name);
                drop(e);
                let (mut e, _) = start(&fs, &config, max_bytes(max));
                (kind.declare)(&mut e).unwrap();
                assert!(!is_accepted(kind.publish(&mut e, 9)), "{} {max}", kind.name);
                kind.reads(&mut e, "g", 0..fits);
                drop(e);
                let (mut e, _) = start(&fs, &config, max_bytes(max + one));
                assert!(is_accepted(kind.publish(&mut e, fits)), "{}", kind.name);
                assert!(!is_accepted(kind.publish(&mut e, 9)), "{} {max}", kind.name);
            }
        }
    }
}

/// A producer that has got no answer for a message sends it again, maybe when the tenant is at its limit. As the message is
/// there, this takes no space.
#[test]
fn a_repeated_message_does_not_count() {
    let kind = tenant_kinds().find(|kind| kind.name == "named").unwrap();
    let (mut e, _) = start(&Fs::new(), &config_of(&kind), TenantQuotas::default());
    let send = |e: &mut TestEngine<Fs>, seq| {
        let number = DedupRequest {
            producer_id: b"p",
            epoch: 0,
            msg_id: b"",
            seq: Some(seq),
            after: None,
        };
        let to = Destination {
            stream: "s",
            ..Destination::default()
        };
        e.publish(&to, &append_at(b"payload"), Some(number))
    };
    send(&mut e, 0).unwrap();
    let one = stored(&e);
    // The number belongs to the message, and it counts.
    assert_eq!(one, kind.log(&e).durable_record_bytes());
    limit(&mut e, max_bytes(2 * one));
    send(&mut e, 1).unwrap();
    for seq in [0, 1] {
        let again = send(&mut e, seq).unwrap();
        assert_eq!(again, AppendOutcome::Duplicate(Offset::new(1)));
    }
    assert!(!is_accepted(send(&mut e, 2)));
    assert_eq!(stored(&e), 2 * one);
    // It can come again when there is space.
    limit(&mut e, max_bytes(3 * one));
    let third = send(&mut e, 2).unwrap();
    assert_eq!(third, AppendOutcome::Appended(Offset::new(2)));
}

#[test]
fn a_tenant_at_its_limit_does_not_affect_others() {
    for kind in tenant_kinds() {
        let (mut e, _) = start(&Fs::new(), &config_of(&kind), max_bytes(0));
        (kind.declare)(&mut e).unwrap();
        assert!(!is_accepted(kind.publish(&mut e, 0)), "{}", kind.name);
        // A refused message creates no stream.
        assert!(!is_accepted(try_publish_to(&mut e, "s/new", b"", b"x")));
        assert!(!e.stream_exists("s/new"), "{}", kind.name);
        for stream in ["", "t", "t/s", "sx", "s.x"] {
            publish_to(&mut e, stream, b"");
        }
    }
}

/// What all consumers have read makes room when the tenant needs it, if retention does not keep it.
#[test]
fn messages_that_were_read_make_room() {
    let none = config(100, 5);
    let messages = |max_messages| EngineConfig {
        max_messages,
        ..none.clone()
    };
    let age = |max_age_ms| EngineConfig {
        max_age_ms,
        ..none.clone()
    };
    let size = |max_retained_bytes| EngineConfig {
        max_retained_bytes,
        ..none.clone()
    };
    for kind in tenant_kinds() {
        let one = size_of_one(&kind);
        let is_shared = kind.name == "shared";
        for (retention, bounds, makes_room) in [
            ("none", none.clone(), false),
            ("3 messages", messages(3), true),
            ("4 messages", messages(4), false),
            ("2 seconds", age(2000), true),
            ("1 hour", age(3_600_000), false),
            ("3 messages by size", size(3 * one), true),
            // The bound is for one log, and a tenant can have many. In a shared log, others have a say, too.
            ("much more than the limit", size(1 << 30), !is_shared),
        ] {
            let about = format!("{}, {retention}", kind.name);
            let config = EngineConfig {
                storage_mode: kind.storage_mode,
                ..bounds
            };
            let (mut e, clock) = start(&Fs::new(), &config, max_bytes(4 * one));
            (kind.declare)(&mut e).unwrap();
            for number in 0..4 {
                kind.publish(&mut e, number).unwrap();
            }
            for number in 0..3 {
                assert_eq!(kind.read(&mut e, "g"), Some(number), "{about}");
            }
            clock.advance_millis(10_000);
            assert!(
                !is_accepted(kind.publish(&mut e, 4)),
                "{about}: one is unread"
            );
            assert_eq!(kind.read(&mut e, "g"), Some(3), "{about}");
            clock.advance_millis(999);
            assert!(!is_accepted(kind.publish(&mut e, 4)), "{about}: too early");
            clock.advance_millis(1);
            assert_eq!(is_accepted(kind.publish(&mut e, 4)), makes_room, "{about}");
            if makes_room {
                kind.reads(&mut e, "g", 4..5);
                assert_eq!(stored(&e), one, "{about}");
            } else {
                kind.reads(&mut e, "new", 0..4);
            }
        }
    }
}

/// Only as much is deleted as necessary, from the stream with the most messages.
#[test]
fn the_largest_stream_makes_room() {
    const COUNT: u32 = 8;
    let one = one_record_bytes();
    let config = EngineConfig {
        // Each segment has two messages.
        log: LogConfig::new(SEGMENT_HEADER + 2 * one).unwrap(),
        max_retained_bytes: 1 << 30,
        ..config(100, 5)
    };
    let (mut e, clock) = start(&Fs::new(), &config, max_bytes(u64::from(COUNT + 2) * one));
    let earliest = |e: &TestEngine<Fs>| {
        let first = |name| e.streams.get(&sid(name)).unwrap().earliest_offset().get();
        [first("s/a"), first("s/b")]
    };
    for _ in 0..COUNT {
        publish_to(&mut e, "s/b", b"");
    }
    for _ in 0..2 {
        publish_to(&mut e, "s/a", b"");
    }
    for expected in [
        // The first one makes room for two.
        [0, 2],
        [0, 2],
        [0, 4],
        [0, 4],
        // Now it is the other one.
        [2, 4],
    ] {
        clock.advance_millis(1000);
        publish_to(&mut e, "s/a", b"");
        assert_eq!(earliest(&e), expected);
        assert!(stored(&e) <= u64::from(COUNT + 2) * one);
    }
}

/// If only one message were deleted for each new one, every message would have to look for space.
#[test]
fn some_space_is_left_after_a_look() {
    const COUNT: u64 = 256;
    let one = one_record_bytes();
    let config = EngineConfig {
        max_retained_bytes: 1 << 30,
        max_streams: 0,
        ..config(100, 5)
    };
    let (mut e, _) = start(&Fs::new(), &config, max_bytes(COUNT * one));
    for number in 0..COUNT {
        publish_to(&mut e, &format!("s/{number}"), b"");
    }
    assert_eq!(stored(&e), COUNT * one);
    publish_to(&mut e, "s/new", b"");
    assert_eq!(stored(&e), (COUNT - COUNT / 64) * one);
}

/// Otherwise, nothing could be deleted as long as a consumer still needs one message of the last segment.
#[test]
fn no_segment_has_more_than_a_quarter_of_the_limit() {
    let large = |segment| EngineConfig {
        log: LogConfig::new(segment).unwrap(),
        max_open_streams: 1,
        ..config(100, 5)
    };
    for kind in tenant_kinds().filter(|kind| kind.name != "shared") {
        for (max, segment, expected) in [
            (1 << 20, 64 << 20, 1 << 18),
            (1 << 20, 1 << 17, 1 << 17),
            // Smaller ones would be mostly overhead.
            (100, 1 << 17, 4096),
        ] {
            let segment_bytes = |e: &TestEngine<Fs>| kind.log(e).config().max_segment_bytes;
            let (fs, config) = (Fs::new(), large(segment));
            let (mut e, _) = start(&fs, &config, max_bytes(max));
            (kind.declare)(&mut e).unwrap();
            assert_eq!(segment_bytes(&e), expected, "{}: new", kind.name);
            if kind.name == "named" {
                publish_to(&mut e, "other", b"");
                assert!(!e.is_named_stream_resident("s"));
                e.declare_stream("s").unwrap();
                assert_eq!(segment_bytes(&e), expected, "opened again");
            }
            drop(e);
            let (e, _) = start(&fs, &config, max_bytes(max));
            assert_eq!(segment_bytes(&e), expected, "{}: restart", kind.name);
            drop(e);
            let (e, _) = start(&fs, &config, max_streams(1));
            assert_eq!(segment_bytes(&e), segment, "{}: no limit", kind.name);
        }
    }
}

/// What is in a closed stream counts, too. It can only be deleted when the stream is used again.
#[test]
fn closed_streams_count() {
    let one = one_record_bytes();
    let config = EngineConfig {
        max_open_streams: 1,
        max_retained_bytes: 1 << 30,
        ..config(100, 5)
    };
    let fs = Fs::new();
    let (mut e, _) = start(&fs, &config, max_bytes(4 * one));
    let try_publish =
        |e: &mut TestEngine<Fs>, stream| is_accepted(try_publish_to(e, stream, b"", &[0xab; 16]));
    for stream in ["s/a", "s/a", "s/b", "s/b"] {
        publish_to(&mut e, stream, b"");
    }
    // In the open stream, a consumer still needs a message.
    let first = message(e.poll_in_stream("s/b", "g", 0).unwrap());
    e.ack_in_stream("s/b", "g", &first.token);
    e.save_group(&GroupRef::of_stream("s/b", "g")).unwrap();
    assert!(!e.is_named_stream_resident("s/a"));
    assert!(!try_publish(&mut e, "s/b"));
    drop(e);
    let (mut e, clock) = start(&fs, &config, max_bytes(4 * one));
    assert!(e.is_named_stream_resident("s/b"));
    assert_eq!(stored(&e), 4 * one);
    assert!(!try_publish(&mut e, "s/b"));
    clock.advance_millis(1000);
    // This opens the other stream, and nobody needs what is in there.
    assert!(try_publish(&mut e, "s/a"));
    assert_eq!(stored(&e), 3 * one);

    // Now `s/b` is closed, with two messages. Nothing in `s/a` is deleted if that would not be enough.
    assert!(!e.is_named_stream_resident("s/b"));
    clock.advance_millis(1000);
    let too_large = vec![0xab; 16 + usize::try_from(2 * one).unwrap()];
    assert!(!is_accepted(try_publish_to(&mut e, "s/a", b"", &too_large)));
    assert_eq!(stored(&e), 3 * one);
}

#[test]
fn a_tenant_has_as_many_streams_as_it_may() {
    type Create = fn(&mut TestEngine<Fs>, &str) -> Result<(), EngineError>;

    let publish: Create = |e, name| try_publish_to(e, name, b"", b"x").map(drop);
    let declare: Create = |e, name| e.declare_stream(name).map(drop);
    let bind: Create = |e, name| e.bind_subject(name, "s.*").map(drop);
    let partitions: Create = |e, name| e.declare_partitioned_stream(name, 2).map(drop);
    let lanes: Create = |e, name| e.declare_priority_stream(name, 3).map(drop);
    let is_refused = |created: Result<(), EngineError>| match created {
        Ok(()) => false,
        Err(EngineError::TooManyTenantStreams) => true,
        Err(error) => panic!("{error}"),
    };
    for storage_mode in [StorageMode::PerStreamLogs, StorageMode::SharedWal] {
        let is_shared = storage_mode == StorageMode::SharedWal;
        let config = EngineConfig {
            storage_mode,
            // Closed streams count, too.
            max_open_streams: 1,
            ..config(100, 5)
        };
        let ways = [
            ("publish", publish, 1),
            ("declare", declare, 1),
            ("bind", bind, 1),
            ("partitions", partitions, 2),
            ("lanes", lanes, 3),
        ];
        for (way, create, logs) in ways {
            if is_shared && logs > 1 {
                continue;
            }
            let fs = Fs::new();
            let (mut e, _) = start(&fs, &config, max_streams(1 + logs));
            for name in ["s", "s/a", "t", "t/a", "sx", ""] {
                declare(&mut e, name).unwrap();
            }
            assert!(is_refused(create(&mut e, "s/b")), "{way}: one too many");
            assert!(!e.stream_exists("s/b"), "{way}");
            create(&mut e, "t/b").unwrap();
            limit(&mut e, max_streams(2 + logs));
            create(&mut e, "s/b").unwrap();
            for name in ["s", "s/a", "s/b"] {
                publish(&mut e, name).unwrap();
            }
            for _ in 0..2 {
                assert!(is_refused(publish(&mut e, "s/c")), "{way}: full");
                assert!(is_refused(declare(&mut e, "s/c")), "{way}: full");
                assert!(is_refused(bind(&mut e, "s/c")), "{way}: full");
                assert!(!e.stream_exists("s/c"), "{way}");
                if !is_shared {
                    assert!(is_refused(partitions(&mut e, "s/c")), "{way}: full");
                    assert!(is_refused(lanes(&mut e, "s/c")), "{way}: full");
                }
                publish(&mut e, "s/a").unwrap();
                publish(&mut e, "t/c").unwrap();
                drop(e);
                // This is the same after a restart.
                e = start(&fs, &config, max_streams(2 + logs)).0;
            }
        }
    }
}

/// As with the limit of the broker, a stream counts even if it is not available because of damage.
#[test]
fn an_unavailable_stream_counts() {
    let fs = Fs::new();
    let (mut e, _) = start(&fs, &config(100, 5), max_streams(2));
    publish_to(&mut e, "s/a", b"");
    drop(e);
    let dir = fs.subdir(STREAMS_SUBDIR).unwrap();
    let dir = dir.subdir(&stream_subdir_name("s/a")).unwrap();
    let segment = dir.open(&segment_file_name(0)).unwrap();
    segment.write_all_at(&[b'?'; 80], 0).unwrap();
    let (mut e, _) = start(&fs, &config(100, 5), max_streams(2));
    assert_eq!(e.unavailable_streams(), 1);
    publish_to(&mut e, "s/b", b"");
    let third = try_publish_to(&mut e, "s/c", b"", b"");
    assert!(matches!(third, Err(EngineError::TooManyTenantStreams)));
}

/// There is always room for the message of an open transaction, so that it can be committed. If it is rolled back, another one
/// gets the room.
#[test]
fn messages_of_open_transactions_count() {
    for kind in tenant_kinds() {
        let (fs, config) = (Fs::new(), config_of(&kind));
        let half = txn_half(&[0xab; 16]);
        let (mut e, _) = start(&fs, &config, TenantQuotas::default());
        (kind.declare)(&mut e).unwrap();
        let one = e.committed_len(&[0], "s", &half);
        let max = 10 * one;
        limit(&mut e, max_bytes(max));
        // Those of others have no limit, and do not count here.
        for stream in ["", "t"] {
            e.txn_prepare(stream.as_bytes(), stream, &half, b"g")
                .unwrap();
        }
        for id in 0..10 {
            e.txn_prepare(&[id], "s", &half, b"g").unwrap();
        }
        for _ in 0..2 {
            assert!(!is_accepted(e.txn_prepare(&[10], "s", &half, b"g")));
            assert!(!is_accepted(try_publish_to(&mut e, "s", b"key", b"")));
            // A producer that has got no answer can do the same again.
            e.txn_prepare(&[9], "s", &half, b"g").unwrap();
            drop(e);
            e = start(&fs, &config, max_bytes(max)).0;
        }
        for id in 0..9 {
            e.txn_commit(&[id]).unwrap();
        }
        if kind.name == "named" {
            // The others do not say in their streams which transaction a message is from, so there is some room now.
            assert!(!is_accepted(e.txn_prepare(&[10], "s", &half, b"g")));
        }
        e.txn_rollback(&[9]).unwrap();
        e.txn_prepare(&[10], "s", &half, b"g").unwrap();
        e.txn_commit(&[10]).unwrap();
        let stored = stored(&e);
        assert!(stored <= max && stored > max / 2, "{}: {stored}", kind.name);
    }
}

/// A transaction for a stream that the tenant may not have is refused at once, and can be repeated later.
#[test]
fn a_transaction_needs_a_stream() {
    let half = txn_half(b"x");
    let (mut e, _) = start(&Fs::new(), &config(100, 5), max_streams(1));
    e.declare_stream("s").unwrap();
    let prepared = e.txn_prepare(b"a", "s/new", &half, b"g");
    assert!(matches!(prepared, Err(EngineError::TooManyTenantStreams)));
    assert_eq!(e.open_transactions(), 0);
    e.txn_prepare(b"b", "s", &half, b"g").unwrap();
    limit(&mut e, max_streams(2));
    e.txn_prepare(b"a", "s/new", &half, b"g").unwrap();
    e.txn_commit(b"a").unwrap();
    assert!(e.stream_exists("s/new"));
    // A stream with partitions exists, too.
    limit(&mut e, max_streams(4));
    e.declare_partitioned_stream("s/parts", 2).unwrap();
    e.txn_prepare(b"c", "s/parts", &half, b"g").unwrap();

    // The same goes for the limit of the broker.
    let mut e = open(config_with_max_streams(1));
    e.declare_stream("t").unwrap();
    let prepared = e.txn_prepare(b"a", "t/new", &half, b"g");
    assert!(matches!(prepared, Err(EngineError::TooManyStreams { .. })));
    for stream in ["", "t"] {
        e.txn_prepare(stream.as_bytes(), stream, &half, b"g")
            .unwrap();
    }
    assert_eq!(e.open_transactions(), 2);
}

/// Only what is stored counts, and not what the broker had to refuse for another reason.
#[test]
fn a_message_that_is_not_stored_does_not_count() {
    let one = one_record_bytes();
    let (fs, disk) = LimitedFs::new(Fs::new(), PLENTY);
    let clock = Arc::new(ManualClock::new());
    let mut e = Engine::open(fs, clock, config(100, 5)).unwrap();
    limit(&mut e, max_bytes(2000 * one));
    e.declare_stream("s").unwrap();
    let publish =
        |e: &mut TestEngine<LimitedFs<Fs>>| try_publish_to(e, "s", b"", &[0xab; 16]).is_ok();
    disk.set_free(0);
    let mut accepted = (0..2000).filter(|_| publish(&mut e)).count();
    // There can be some space left in the segment.
    assert!(accepted < 1500, "{accepted}");
    disk.set_free(PLENTY);
    accepted += (0..3000).filter(|_| publish(&mut e)).count();
    assert_eq!(accepted, 2000);
}

/// Nothing is deleted from the dead letters, so they count until the next start.
#[test]
fn dead_letters_count() {
    for kind in tenant_kinds() {
        let one = size_of_one(&kind);
        let config = EngineConfig {
            max_messages: 1,
            storage_mode: kind.storage_mode,
            ..config(100, 1)
        };
        let (mut e, clock) = start(&Fs::new(), &config, max_bytes(10 * one));
        (kind.declare)(&mut e).unwrap();
        kind.publish(&mut e, 0).unwrap();
        let _ = message((kind.poll)(&mut e, "g", 0).unwrap());
        let poll = (kind.poll)(&mut e, "g", 1000).unwrap();
        assert!(matches!(poll, Poll::Parked { .. }), "{poll:?}");
        let sink = e.dead_letters.get(&kind.log_id(), DLQ_SUBDIR).unwrap();
        let dead = sink.log().durable_record_bytes();
        assert!(dead > one, "{}", kind.name);
        assert_eq!(e.tenant_limits["s"].side_bytes, dead);
        // As many as fit next to it. All of them are read, and still there is only space for so many.
        let expected = (10 * one - dead) / one;
        for round in 0..2 {
            let accepted = (1..100).take_while(|&n| is_accepted(kind.publish(&mut e, n)));
            let accepted = accepted.count() as u64;
            assert_eq!(accepted, expected - (1 - round), "{} {round}", kind.name);
            while kind.read(&mut e, "g").is_some() {}
            clock.advance_millis(1000);
        }
    }
}

/// The group of another tenant does not keep messages from being deleted.
#[test]
fn an_importer_does_not_hold_the_messages_of_the_exporter() {
    for kind in tenant_kinds() {
        let one = size_of_one(&kind);
        for (sharing, group, is_held) in [
            (true, "t/g", false),
            (true, "s/", true),
            (true, "g", true),
            // Without tenants that share something, this is a name like any other.
            (false, "t/g", true),
        ] {
            let about = format!("{} {sharing} {group}", kind.name);
            let config = EngineConfig {
                // One message in each segment.
                log: LogConfig::new(SEGMENT_HEADER + one.max(120)).unwrap(),
                max_messages: 2,
                ..config_of(&kind)
            };
            let (mut e, _) = start(&Fs::new(), &config, TenantQuotas::default());
            e.set_cross_tenant_sharing_active(sharing);
            (kind.declare)(&mut e).unwrap();
            kind.publish(&mut e, 0).unwrap();
            let _ = message((kind.poll)(&mut e, group, 0).unwrap());
            for number in 1..20 {
                kind.publish(&mut e, number).unwrap();
            }
            let earliest = kind.log(&e).earliest_offset().get();
            assert_eq!(earliest == 0, is_held, "{about}: {earliest}");
        }
    }
}

/// Whoever reads the stream of another tenant leaves at least half of the groups to that one.
#[test]
fn guests_have_at_most_half_of_the_groups() {
    for kind in tenant_kinds() {
        let start = |max_groups, sharing| {
            let config = EngineConfig {
                max_groups,
                ..config_of(&kind)
            };
            let (mut e, _) = start(&Fs::new(), &config, TenantQuotas::default());
            e.set_cross_tenant_sharing_active(sharing);
            (kind.declare)(&mut e).unwrap();
            e
        };
        let mut e = start(5, true);
        let mut read = |group: &str| (kind.poll)(&mut e, group, 0).map(drop);
        for guest in ["t/a", "u/a"] {
            read(guest).unwrap();
        }
        for guest in ["t/b", "u/b", "v/"] {
            let refused = read(guest);
            assert!(
                matches!(refused, Err(EngineError::TooManyGuestGroups { max: 2 })),
                "{} {guest}: {refused:?}",
                kind.name
            );
        }
        for group in ["s/", "a", "b", "t/a", "u/a"] {
            read(group).unwrap();
        }
        for group in ["c", "t/b"] {
            let refused = read(group);
            assert!(matches!(
                refused,
                Err(EngineError::TooManyGroups { max: 5 })
            ));
        }

        // The guests can have as many if they come last.
        let mut e = start(5, true);
        for group in ["s/", "a", "b", "t/a", "u/a"] {
            (kind.poll)(&mut e, group, 0).unwrap();
        }

        // Without tenants that share something, these are names like any others. The same goes for a broker without a limit.
        for (max, sharing) in [(3, false), (0, true)] {
            let mut e = start(max, sharing);
            for group in ["t/a", "t/b", "t/c"] {
                (kind.poll)(&mut e, group, 0).unwrap();
            }
        }
        // A guest can have the only one, if nobody else has it.
        let mut e = start(1, true);
        (kind.poll)(&mut e, "t/a", 0).unwrap();
    }
}

fn max_bindings(max: u64) -> TenantQuotas {
    TenantQuotas {
        max_bindings: Some(max),
        ..TenantQuotas::default()
    }
}

#[test]
fn a_tenant_has_as_many_bindings_as_it_may() {
    let fs = Fs::new();
    let (mut e, _) = start(&fs, &config(100, 5), max_bindings(3));
    // What others have does not count.
    for (stream, pattern) in [("", "x"), ("t", "t.a"), ("st/a", "st.a"), ("t/s", "t.s")] {
        e.bind_subject(stream, pattern).unwrap();
    }
    let own = [("s", "s.a"), ("s/b", "s.b"), ("s", "s.b")];
    for (stream, pattern) in own {
        e.bind_subject(stream, pattern).unwrap();
    }
    for _ in 0..2 {
        for (stream, pattern) in [("s/new", "s.c"), ("s", "s.c"), ("s/b", "s.a")] {
            let refused = e.bind_subject(stream, pattern);
            assert!(matches!(refused, Err(EngineError::TooManyTenantBindings)));
        }
        assert!(!e.stream_exists("s/new"));
        assert_eq!(e.binding_count(), 7);
        // These are there already.
        for (stream, pattern) in own {
            e.bind_subject(stream, pattern).unwrap();
        }
        drop(e);
        e = start(&fs, &config(100, 5), max_bindings(3)).0;
    }
    e.bind_subject("t/new", "t.new").unwrap();
    e.unbind_subject("s", "s.a").unwrap();
    e.bind_subject("s/new", "s.c").unwrap();
    assert!(e.stream_exists("s/new"));
    assert!(e.bind_subject("s", "s.a").is_err());
}

/// A transaction counts for the tenant that has prepared it, wherever its message goes, until it has ended.
#[test]
fn a_tenant_has_as_many_open_transactions_as_it_may() {
    let quotas = TenantQuotas {
        max_transactions: Some(3),
        ..TenantQuotas::default()
    };
    let half = txn_half(b"x");
    let fs = Fs::new();
    let (mut e, _) = start(&fs, &config(100, 5), quotas);
    let others = ["1", "s", "t/1", "t/s/2", "st/1"];
    for id in others {
        e.txn_prepare(id.as_bytes(), "s", &half, b"g").unwrap();
    }
    // Prepares as many as it can, and returns their ids. What the client has chosen can contain a `/`, too.
    let mut last = 0;
    let mut fill = |e: &mut TestEngine<Fs>| -> Vec<String> {
        let ids = (last..last + 5).map(|number| format!("s/{number}/t"));
        last += 5;
        let prepared = ids.filter(
            |id| match e.txn_prepare(id.as_bytes(), "t/x", &half, b"g") {
                Ok(()) => true,
                Err(EngineError::TooManyTenantTransactions) => false,
                Err(error) => panic!("{id}: {error}"),
            },
        );
        prepared.collect()
    };
    let mut open = fill(&mut e);
    assert_eq!(open.len(), 3);
    // A producer that has got no answer can do the same again.
    e.txn_prepare(open[0].as_bytes(), "t/x", &half, b"g")
        .unwrap();
    assert!(fill(&mut e).is_empty());

    e.txn_commit(open[0].as_bytes()).unwrap();
    e.txn_commit(open[0].as_bytes()).unwrap();
    open.extend(fill(&mut e));
    assert_eq!(open.len(), 4);
    for id in &open[1..3] {
        e.txn_rollback(id.as_bytes()).unwrap();
        e.txn_rollback(id.as_bytes()).unwrap();
    }
    // Those of others change nothing.
    e.txn_commit(b"t/1").unwrap();
    open.extend(fill(&mut e));
    assert_eq!(open.len(), 6);

    drop(e);
    let (mut e, clock) = start(&fs, &config(100, 5), quotas);
    assert!(fill(&mut e).is_empty());
    clock.advance_millis(e.txn_config.timeout_ms);
    assert_eq!(fill(&mut e).len(), 3);
    assert_eq!(e.open_transactions(), 3);
}

#[test]
fn a_tenant_at_its_limit_is_in_the_log() {
    let events = logged(|| {
        let (mut e, clock) = start(&Fs::new(), &config(100, 5), max_bytes(99));
        for _ in 0..5 {
            let _ = try_publish_to(&mut e, "s/a", b"", &[0xab; 16]);
        }
        clock.advance_millis(9_999);
        let _ = try_publish_to(&mut e, "s/a", b"", &[0xab; 16]);
        clock.advance_millis(1);
        let _ = try_publish_to(&mut e, "s", b"", &[0xab; 16]);
    });
    assert_eq!(events.len(), 2, "{events:?}");
    let text = "refusing new messages of a tenant that has reached its limit";
    for (event, stream, held_back) in [(&events[0], "s/a", 0), (&events[1], "s", 4)] {
        for expected in [
            format!(r#""message":"{text}""#),
            r#""tenant":"s""#.to_string(),
            format!(r#""stream":"{stream}""#),
            r#""max_storage_bytes":99"#.to_string(),
            format!(r#""held_back":{held_back}"#),
        ] {
            assert!(event.contains(&expected), "{expected}: {event}");
        }
    }
}

/// Whatever happens in whatever order: a tenant never has more than its limit, and a message is only refused if there
/// is no space for it. What was refused leaves nothing behind.
#[test]
fn a_tenant_never_stores_more_than_its_limit() {
    for kind in tenant_kinds() {
        let (mut accepted, mut refused) = (0, 0);
        for seed in seeds(0..40) {
            let counts = random_requests(&kind, seed);
            accepted += counts.0;
            refused += counts.1;
        }
        println!("{}: {accepted} accepted, {refused} refused", kind.name);
        assert!(accepted > 1000 && refused > 1000, "{accepted} {refused}");
    }
}

fn index(number: u64) -> usize {
    usize::try_from(number).unwrap()
}

/// Returns how many messages were accepted, and how many were refused.
fn random_requests(kind: &Kind<Fs>, seed: u64) -> (u64, u64) {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut random = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let max = 1000 + random(4000);
    let config = EngineConfig {
        log: LogConfig::new(200 + random(400)).unwrap(),
        max_messages: [0, 1, 5][index(random(3))],
        max_retained_bytes: [0, 1000, 1 << 30][index(random(3))],
        max_open_streams: index(random(3)),
        ..config_of(kind)
    };
    let deletes = config.max_messages != 0 || config.max_retained_bytes != 0;
    let fs = Fs::new();
    let (mut e, mut clock) = start(&fs, &config, max_bytes(max));
    let (mut accepted, mut refused) = (0, 0);
    for step in 0..300 {
        let about = format!("{} {seed} {step}", kind.name);
        // The first one is the stream of `kind`.
        let stream = ["s", "s/a", "s/b"][index(random(3))];
        match random(20) {
            0..=13 => {
                (kind.declare)(&mut e).unwrap();
                let payload = vec![0xab; index(random(300))];
                let before = stored(&e);
                let message = Append {
                    timestamp_ms: 0,
                    flags: RecordFlags::EMPTY,
                    key: b"key",
                    headers: b"",
                    payload: &payload,
                };
                let len = e.stored_len(&sid(stream), &message, b"");
                if is_accepted(e.produce_in_stream(stream, &message)) {
                    accepted += 1;
                    assert!(before + len <= max || deletes, "{about}");
                } else {
                    refused += 1;
                    assert!(stored(&e) + len > max, "{about}");
                }
            }
            14..=17 if stream == "s" => {
                (kind.declare)(&mut e).unwrap();
                let polled = (kind.poll)(&mut e, "g", 0).unwrap();
                if let Poll::Message(d) = polled {
                    assert_eq!((kind.ack)(&mut e, "g", &d.token), AckResult::Acked);
                }
            }
            14..=17 => {
                if let Ok(Poll::Message(d)) = e.poll_in_stream(stream, "g", 0) {
                    let acked = e.ack_in_stream(stream, "g", &d.token);
                    assert_eq!(acked, AckResult::Acked, "{about}");
                }
            }
            18 => clock.advance_millis(random(3000)),
            _ => {
                drop(e);
                (e, clock) = start(&fs, &config, max_bytes(max));
            }
        }
        let stored = stored(&e);
        assert!(stored <= max, "{about}: {stored} of {max}");
        let at_most = e.tenant_limits["s"].bytes_at_most;
        assert!(stored <= at_most, "{about}: {stored} and {at_most}");
    }
    (accepted, refused)
}
