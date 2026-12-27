// SPDX-License-Identifier: MIT OR Apache-2.0
//! The number that a producer gives to a message (#638) is only for the broker. In whatever way a log is read, the message
//! is the same one as without a number.

use bytes::Bytes;
use ironbus_core::clock::ManualClock;
use ironbus_core::codec::BodyChecksums;
use ironbus_core::producer_mark::ProducerMark;
use ironbus_core::producer_seq::SeqConfig;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_storage::checkpoint::{
    checkpoint_damaged_total, CheckpointArtifact, ProducerSeqCheckpoint,
};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::producers::Producers;
use ironbus_storage::segment::OwnedRecord;

/// So many bytes of a message need a second checksum. Some messages have as many only with their marks.
const LONG: usize = 64 * 1024;

const PAYLOADS: [usize; 9] = [0, 1, 100, 5_000, LONG - 20, LONG - 1, LONG, 30, 70_000];

/// How many messages there are.
const COUNT: u64 = 60;

/// Every third message has no number.
fn mark(offset: u64) -> Option<ProducerMark<'static>> {
    let mark = ProducerMark {
        producer_id: b"billing",
        epoch: 3,
        seq: offset,
    };
    (offset % 3 != 1).then_some(mark)
}

/// Two logs with the same messages of all kinds. The second one has the numbers.
fn logs<F: Filesystem>(disks: [F; 2]) -> [Log<F, ManualClock>; 2] {
    let mut logs =
        disks.map(|disk| Log::open(disk, ManualClock::new(), LogConfig::default()).unwrap());
    let payload: Vec<u8> = (0..=250).cycle().take(70_000).collect();
    for (offset, len) in (0..COUNT).zip(PAYLOADS.into_iter().cycle()) {
        let message = Append {
            timestamp_ms: offset,
            flags: [RecordFlags::EMPTY, RecordFlags::COMPRESSED][usize::from(offset % 5 == 0)],
            key: [&b""[..], b"key"][usize::from(offset % 2 == 0)],
            headers: [&b""[..], b"hd", &[1; 300]]
                [usize::from(offset % 7 == 0) + usize::from(offset % 4 == 0)],
            payload: &payload[..len],
        };
        let checksums = BodyChecksums::compute(message.key, message.headers, message.payload);
        let headers = mark(offset).map(|mark| mark.behind(message.headers, checksums));
        let numbered = headers.as_ref().map(|headers| Append {
            flags: message.flags.with(RecordFlags::HAS_PRODUCER),
            headers,
            ..message
        });
        for (log, message) in logs.iter_mut().zip([message, numbered.unwrap_or(message)]) {
            let stored = match offset / 9 % 3 {
                0 => log.append(&message),
                1 => log.append_with_subject(&message, b"orders.new"),
                _ => log.append_with_stream_tag(&message, b"orders"),
            };
            assert_eq!(stored.unwrap(), Offset::new(offset));
        }
    }
    for log in &mut logs {
        log.sync().unwrap();
    }
    logs
}

fn windows() -> impl Iterator<Item = (Offset, usize)> {
    let limits = [1, 2, 7, usize::MAX];
    (0..COUNT).flat_map(move |first| limits.map(|max| (Offset::new(first), max)))
}

#[test]
fn a_message_is_read_as_if_it_had_no_number() {
    let logs = logs([InMemoryFs::new(), InMemoryFs::new()]);
    for (first, max) in windows() {
        let [expected, mut records] = logs
            .each_ref()
            .map(|log| log.read_range(first, max, None).unwrap());
        let stored_len: usize = records.iter().map(OwnedRecord::encoded_len).sum();
        for (record, plain) in records.iter_mut().zip(&expected) {
            assert_eq!(record.encoded_len_without_producer(), plain.encoded_len());
            let mark = mark(record.offset.get());
            assert_eq!(ProducerMark::decode(&record.producer), mark);
            record.producer = Bytes::new();
        }
        assert!(records == expected, "{first:?}, {max}");

        let [expected, run] = logs
            .each_ref()
            .map(|log| log.read_range_raw(first, max, None).unwrap().0);
        assert_eq!(run.record_count, expected.record_count);
        assert_eq!(run.bytes.len(), stored_len);
        let mut bytes = b"before".to_vec();
        run.append_without_producers(&mut bytes);
        assert!(bytes[..6] == *b"before", "{first:?}, {max}");
        assert!(bytes[6..] == expected.bytes[..], "{first:?}, {max}");
    }
}

/// The kernel can send a part of a file as it is, so there must be no number in it.
#[cfg(unix)]
#[test]
fn the_kernel_sends_no_number() {
    use ironbus_storage::fs::StdFs;
    let folders = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let logs = logs(folders.each_ref().map(|dir| StdFs::new(dir.path().into())));
    let mut sent = 0;
    for (first, max) in windows() {
        let [plain, numbered] = logs
            .each_ref()
            .map(|log| log.read_range_fd_range(first, max, None).unwrap());
        assert!(plain.0.is_some());
        let end = first.get().saturating_add(max as u64).min(COUNT);
        if (first.get()..end).any(|offset| mark(offset).is_some()) {
            assert!(numbered.0.is_none(), "{first:?}, {max}");
            assert_eq!(numbered.1, Some(first));
        }
        sent += u32::from(numbered.0.is_some());
    }
    // The other messages can still be sent like this.
    assert!(sent > 5, "{sent}");
}

/// This is the only test in this program that counts damage, so nothing else changes the number.
#[test]
fn damage_to_the_file_of_an_older_version_is_counted() {
    for damaged_halves in [1, 2] {
        let disk = InMemoryFs::new();
        let file = disk.create_new("producer-seq.ckpt").unwrap();
        let (mut old, _) = ProducerSeqCheckpoint::open(file.clone()).unwrap();
        // Each goes into its own half of the file.
        old.write(b"one").unwrap();
        old.write(b"two").unwrap();
        for half in 0..damaged_halves {
            // Behind a number of 8 bytes and a length of 2, there are the bytes that were written.
            let payload = half * file.len().unwrap() / 2 + 10;
            file.write_all_at(b"X", payload).unwrap();
        }
        let mut log = Log::open(disk, ManualClock::new(), LogConfig::default()).unwrap();
        let producers = Producers::recover(&mut log, SeqConfig::default(), |_| true).unwrap();
        assert_eq!(producers.count(), 0);
        // The other half is enough.
        let count = checkpoint_damaged_total(CheckpointArtifact::ProducerSeq);
        assert_eq!(count, u64::from(damaged_halves == 2));
    }
}
