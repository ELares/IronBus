// SPDX-License-Identifier: MIT OR Apache-2.0
//! Looks after the file that a log writes to.
//!
//! Somebody can remove, replace or empty it while the broker runs, for example to make room on the disk, by unpacking a backup into the
//! data directory, or with a tool that takes it for a text log. The operating system allows that, and the broker could go on writing to
//! the file that it has open. But the next start would not find all of its messages, although their producers have heard that they are
//! stored.

use super::Log;
use crate::fs::Filesystem;
use crate::io::RandomAccessFile;
use crate::naming::segment_file_name;
use crate::segment::{SegmentWriter, StorageError};
use ironbus_core::clock::Clock;
use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_core::segment::SegmentHeader;
use std::io::ErrorKind;

const HEADER: usize = SEGMENT_HEADER_LEN;

/// If no messages come, the next look at the file is after this time.
const LOOK_NANOS: u64 = 24 * 60 * 60 * 1_000_000_000;

impl<F: Filesystem, C: Clock> Log<F, C> {
    /// Whether [`Log::look_after_file`] has something to do: messages have come since the last look, or that one was a day ago. Never if
    /// there is no file that somebody else could remove.
    #[must_use]
    pub fn needs_look(&self) -> bool {
        let is_due = self.flushed_offset != self.seen_to || self.now_monotonic() >= self.look_at;
        self.active.is_some() && is_due && self.can_lose_files()
    }

    /// If everything is in memory, nobody else can remove a file. And in a cluster ([`Filesystem::must_be_whole`]), the other brokers
    /// have the messages, too.
    fn can_lose_files(&self) -> bool {
        !self.fs.is_ephemeral() && !self.fs.must_be_whole()
    }

    /// Looks whether the file with the newest messages is still the one that has its name, if it is time for that ([`Log::needs_look`]).
    ///
    /// If not, the log takes no messages until the next start ([`Log::freeze_reason`]), so that nobody hears of another one that it
    /// is stored. Consumers still get those that are in the file, if one of them has read from it before. It stays open until the
    /// broker ends, because an operator may be able to save them.
    pub fn look_after_file(&mut self) {
        if self.needs_look() {
            self.check_file();
        }
    }

    /// The same for a file that is full. After this, the log goes on to the next one, and nobody looks after the old one again.
    pub(super) fn look_after_full_file(&mut self) {
        if self.can_lose_files() {
            self.check_file();
        }
    }

    fn check_file(&mut self) {
        match self.what_happened_to_file() {
            Ok(None) => {
                self.seen_to = self.flushed_offset;
                self.look_at = next_look(&self.clock);
            }
            Ok(Some(what)) => {
                let name = segment_file_name(self.active_id);
                self.lost_file = self.active.as_ref().map(SegmentWriter::shared_file);
                self.stop(format!(
                    "{name} {what} while the broker was writing to it, so the next start will not find all of its messages"
                ));
            }
            // This says nothing about the file. For example, too many files can be open. So the next look comes again.
            Err(_) => {}
        }
    }

    /// Compares the file that has the name with what the log has written: the header, and the end of the newest message. An older copy
    /// does not have the end. One that was emptied can have it, because the broker has written that later, but no header.
    fn what_happened_to_file(&self) -> Result<Option<&'static str>, StorageError> {
        let writer = self.active()?;
        let named = match self.fs.open(&segment_file_name(self.active_id)) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(Some("was removed or renamed"));
            }
            named => named?,
        };
        let (mut header, mut written, mut found) = ([0; HEADER], [0; HEADER], [0; HEADER]);
        // The file always has as many bytes, because it begins with a header.
        let end = writer.end_in_file().saturating_sub(HEADER as u64);
        let read = named
            .read_exact_at(&mut header, 0)
            .and_then(|()| named.read_exact_at(&mut found, end))
            .and_then(|()| writer.shared_file().read_exact_at(&mut written, end));
        let is_same = match read {
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => false,
            read => {
                read?;
                let header = SegmentHeader::decode(&header).ok();
                header.as_ref() == Some(writer.header()) && written == found
            }
        };
        Ok((!is_same).then_some("was replaced or shortened"))
    }
}

/// When a log looks after its file again if no messages come, on the monotonic clock.
pub(super) fn next_look(clock: &impl Clock) -> u64 {
    clock.now_monotonic_nanos().saturating_add(LOOK_NANOS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::{EphemeralFs, InMemoryFs};
    use crate::log::{Append, LogConfig};
    use crate::naming::segment_ids;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::types::{Offset, RecordFlags};

    const FILE: &str = "seg-0000000000000000.log";

    fn open<F: Filesystem>(fs: F, segment_bytes: u64) -> Log<F, ManualClock> {
        let config = LogConfig {
            max_segment_bytes: segment_bytes,
            ..LogConfig::default()
        };
        Log::open(fs, ManualClock::new(), config).unwrap()
    }

    fn append<F: Filesystem>(
        log: &mut Log<F, ManualClock>,
        payload: &str,
    ) -> Result<(), StorageError> {
        let message = Append {
            timestamp_ms: 7,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: payload.as_bytes(),
        };
        log.append(&message).map(drop)
    }

    fn publish<F: Filesystem>(
        log: &mut Log<F, ManualClock>,
        payload: &str,
    ) -> Result<(), StorageError> {
        append(log, payload)?;
        log.sync()
    }

    fn payloads<F: Filesystem>(log: &Log<F, ManualClock>) -> Vec<String> {
        let messages = log.read_from(Offset::ZERO, 100).unwrap().into_iter();
        messages
            .map(|message| String::from_utf8(message.payload.to_vec()).unwrap())
            .collect()
    }

    fn content(disk: &InMemoryFs) -> Vec<u8> {
        let file = disk.open(FILE).unwrap();
        let mut content = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
        file.read_exact_at(&mut content, 0).unwrap();
        content
    }

    /// Another file gets the name.
    fn replace(disk: &InMemoryFs, content: &[u8]) {
        disk.remove(FILE).unwrap();
        disk.create_new(FILE)
            .unwrap()
            .write_all_at(content, 0)
            .unwrap();
    }

    /// Whatever has happened to the file: the first look after a new message notices it, and then the log takes no more. A consumer
    /// that has read from the file still gets what is in it.
    #[test]
    fn a_log_whose_file_is_gone_takes_no_messages() {
        type Accident = fn(&InMemoryFs, &[u8]);
        let accidents: [(&str, Accident); 3] = [
            ("was removed or renamed", |disk, _| {
                disk.remove(FILE).unwrap();
            }),
            ("was replaced or shortened", replace),
            ("was replaced or shortened", |disk, old| {
                replace(disk, &old[..HEADER]);
            }),
        ];
        for (what, accident) in accidents {
            let disk = InMemoryFs::new();
            let mut log = open(disk.clone(), 1 << 20);
            publish(&mut log, "one").unwrap();
            log.look_after_file();
            assert_eq!(payloads(&log), ["one"]);
            let mut old = content(&disk);
            old.resize(1 << 20, 0);
            accident(&disk, &old);
            log.look_after_file();
            assert!(log.is_writable(), "nothing is new, so nobody looks: {what}");

            publish(&mut log, "two").unwrap();
            log.look_after_file();
            let reason = log.freeze_reason().unwrap_or_default();
            assert!(reason.starts_with(&format!("{FILE} {what} ")), "{reason}");
            let refused = publish(&mut log, "three");
            assert!(matches!(refused, Err(StorageError::WriterFrozen)));
            assert_eq!(payloads(&log), ["one", "two"], "{what}");
            // The next start finds what is in the file with this name.
            assert!(!log.needs_look());
        }
    }

    /// The broker knows where a log ends, also if it gets no messages for a long time.
    #[test]
    fn a_quiet_log_looks_after_its_file_once_a_day() {
        let disk = InMemoryFs::new();
        let mut log = open(disk.clone(), 1 << 20);
        publish(&mut log, "one").unwrap();
        log.look_after_file();
        for is_gone in [false, true] {
            log.clock.advance_monotonic_nanos(LOOK_NANOS - 1);
            assert!(!log.needs_look());
            if is_gone {
                disk.remove(FILE).unwrap();
            }
            log.clock.advance_monotonic_nanos(1);
            assert!(log.needs_look());
            log.look_after_file();
            assert!(!log.needs_look());
            assert_eq!(log.is_writable(), !is_gone);
        }
    }

    /// It is still the same file. The second time, a message comes before the next look, and the broker writes it to the same
    /// place as if nothing had happened.
    #[test]
    fn a_log_whose_file_was_shortened_takes_no_messages() {
        for (length, more) in [
            (70, None),
            (
                0,
                Some("two, with more bytes than a header has. That is enough."),
            ),
        ] {
            let disk = InMemoryFs::new();
            let mut log = open(disk.clone(), 1 << 20);
            publish(&mut log, "one").unwrap();
            disk.open(FILE).unwrap().set_len(length).unwrap();
            more.map(|more| publish(&mut log, more))
                .transpose()
                .unwrap();
            log.look_after_file();
            let reason = log.freeze_reason().unwrap_or_default();
            assert!(reason.contains("was replaced or shortened"), "{reason}");
        }
    }

    /// With much traffic, the file is full before the next look. Then nobody would look after it any more.
    #[test]
    fn a_log_whose_full_file_is_gone_does_not_begin_another_one() {
        let disk = InMemoryFs::new();
        let mut log = open(disk.clone(), 400);
        publish(&mut log, "0").unwrap();
        disk.remove(FILE).unwrap();
        let mut numbers = 1..20;
        let refused = numbers.find_map(|number| publish(&mut log, &format!("{number}")).err());
        assert!(matches!(refused, Some(StorageError::WriterFrozen)));
        assert!(numbers.start > 3, "there was room for more: {numbers:?}");
        let reason = log.freeze_reason().unwrap_or_default();
        assert!(reason.contains("was removed or renamed"), "{reason}");
        assert!(segment_ids(&disk).unwrap().is_empty());
    }

    /// With several segments, after a start, with a message that is not in the file yet, and also if somebody puts a copy in the place of
    /// the file.
    #[test]
    fn a_log_whose_file_is_there_goes_on() {
        let disk = InMemoryFs::new();
        let mut log = open(disk.clone(), 400);
        for number in 0..20 {
            publish(&mut log, &format!("{number}")).unwrap();
            assert!(log.needs_look());
            log.look_after_file();
            assert!(!log.needs_look());
            if number % 7 == 0 {
                drop(log);
                log = open(disk.clone(), 400);
                assert!(!log.needs_look());
            }
        }
        assert!(log.segment_count() > 2);
        assert_eq!(log.freeze_reason(), None);
        assert_eq!(payloads(&log).len(), 20);

        let disk = InMemoryFs::new();
        let mut log = open(disk.clone(), 1 << 20);
        publish(&mut log, "one").unwrap();
        replace(&disk, &content(&disk));
        append(&mut log, "two").unwrap();
        log.look_after_file();
        assert_eq!(log.freeze_reason(), None, "it has all messages");
    }

    /// If the file cannot be opened or read, nobody knows what has happened. So the next look comes again, also without a new message.
    #[test]
    fn a_failed_look_says_nothing() {
        let disk = InMemoryFs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let mut log = open(fs, 1 << 20);
        publish(&mut log, "one").unwrap();
        for failure in 0..4 {
            match failure {
                0 => control.fail_open_on(1),
                read => control.fail_read_on(read),
            }
            log.look_after_file();
            assert!(!control.is_failure_pending(), "{failure}");
            assert!(log.is_writable() && log.needs_look(), "{failure}");
        }
        disk.remove(FILE).unwrap();
        log.look_after_file();
        assert!(!log.is_writable());
    }

    /// In memory, there is no file that somebody else could remove, and in a cluster the other brokers have the messages, too.
    #[test]
    fn nobody_looks_where_it_does_not_matter() {
        let mut log = open(EphemeralFs::new(), 1 << 20);
        publish(&mut log, "one").unwrap();
        assert!(!log.needs_look());

        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let mut log = open(fs, 400);
        control.set_must_be_whole(true);
        let before = control.open_count();
        for number in 0..20 {
            publish(&mut log, &format!("{number}")).unwrap();
            assert!(!log.needs_look());
            log.look_after_file();
        }
        assert!(log.segment_count() > 2);
        assert_eq!(control.open_count(), before);
    }
}
