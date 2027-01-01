// SPDX-License-Identifier: MIT OR Apache-2.0
//! What an operator can do with dead letters while the broker is stopped (#299, #595): find them, read them, put them
//! back into the stream that they come from, and delete them.
//!
//! Each log that consumers read ([`StreamLog`]) has its own dead letters, in a directory next to its messages. That is
//! `dlq/`, or one for each target of a dead-letter exchange (#551).
//!
//! The caller holds the lock of the data directory, except for finding and reading.

use crate::admin::clear_dir;
use crate::checkpoint::Checkpoint;
use crate::dlq::{
    decode_entry, open_dead_letters, read_dead_letters, DeadLetterExchange, DlqEntry,
};
use crate::fs::Filesystem;
use crate::layout::SHARED_WAL_SUBDIR;
use crate::log::{Append, AtRestCrypto, Log, LogConfig};
use crate::naming::{parse_segment_file_name, segment_file_name, segment_ids};
use crate::offline::OfflineReader;
use crate::quarantine::QUARANTINE_SUBDIR;
use crate::segment::StorageError;
use crate::shared_wal::SharedWal;
use crate::stream_logs::StreamLog;
use crate::streamset::StreamId;
use ironbus_core::clock::Clock;
use ironbus_core::types::RecordFlags;
use std::collections::BTreeSet;
use std::{error, fmt, io};

/// Where dead letters are.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DeadLetterPlace {
    log: StreamLog,
    target: String,
}

/// The dead letters in one place, opened to read them.
#[derive(Debug)]
pub struct DeadLetters<F: Filesystem> {
    reader: OfflineReader<F>,
    /// The position after the last one that was put back into its stream.
    redriven_up_to: u64,
}

/// The time that a message gets when it is put back into its stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageTime {
    /// The current one. What limits the age of a message (#549) begins again, so consumers get it.
    Now,
    /// The one that it had. Consumers do not get it if it is too old by now.
    Original,
}

/// What [`DeadLetterPlace::redrive`] has done.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RedriveOutcome {
    /// How many dead letters were put back this time.
    pub redriven: u64,
    /// How many messages the stream got. This is less than `redriven` if several groups have given up the same message.
    pub messages: u64,
    /// How many dead letters there are, without the damaged ones.
    pub dlq_records: u64,
    /// How many were put back earlier.
    pub already_redriven: u64,
    /// How many are damaged and were given up, so that they cannot be put back.
    pub damaged_records: u64,
}

/// Why [`DeadLetterPlace::redrive`] has not put back all dead letters.
#[derive(Debug)]
pub enum RedriveError {
    /// They cannot be read.
    DeadLetters(StorageError),
    /// The stream that they come from cannot be opened, or takes no more messages.
    Stream(StorageError),
}

impl fmt::Display for RedriveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RedriveError::DeadLetters(error) => write!(f, "the dead letters: {error}"),
            RedriveError::Stream(error) => write!(f, "the stream: {error}"),
        }
    }
}

impl error::Error for RedriveError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        let (RedriveError::DeadLetters(error) | RedriveError::Stream(error)) = self;
        Some(error)
    }
}

/// How many dead letters there are in one place, without the damaged ones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeadLetterCount {
    /// All of them.
    pub records: u64,
    /// Those that were not put back into their stream yet.
    pub not_redriven: u64,
}

/// What [`DeadLetterPlace::purge`] has deleted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeadLetterPurge {
    /// How many dead letters there were, without the damaged ones.
    pub dlq_records: u64,
    /// How many of them had not been put back into the stream.
    pub not_redriven: u64,
    /// How many segment files were removed.
    pub segments_removed: u64,
}

impl DeadLetterPlace {
    /// The place for the dead letters from `log`. `target` is a target of the dead-letter exchange, or
    /// [`DLQ_SUBDIR`](crate::dlq::DLQ_SUBDIR) without one. `None` if nothing can have that name
    /// ([`DeadLetterExchange::can_be_target`]).
    #[must_use]
    pub fn new(log: StreamLog, target: &str) -> Option<DeadLetterPlace> {
        DeadLetterExchange::can_be_target(target).then(|| DeadLetterPlace {
            log,
            target: target.to_string(),
        })
    }

    /// All that there are in the data directory, sorted. Creates nothing.
    ///
    /// Any directory next to a log counts if it has segments in it and a name that a target can have.
    ///
    /// # Errors
    /// An IO error from listing a directory.
    pub fn all<F: Filesystem + Clone>(data: &F) -> Result<Vec<DeadLetterPlace>, StorageError> {
        let mut places = Vec::new();
        for log in StreamLog::all(data)? {
            let Some(dir) = log.dir(data)? else {
                continue;
            };
            for target in dir.list_subdirs()? {
                if let Some(place) = DeadLetterPlace::new(log.clone(), &target) {
                    if !segment_ids(&dir.subdir(&target)?)?.is_empty() {
                        places.push(place);
                    }
                }
            }
        }
        Ok(places)
    }

    /// The log that they come from.
    #[must_use]
    pub fn log(&self) -> &StreamLog {
        &self.log
    }

    /// The target of the dead-letter exchange, or [`DLQ_SUBDIR`](crate::dlq::DLQ_SUBDIR).
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }

    /// The path to the directory, relative to the data directory.
    #[must_use]
    pub fn path(&self) -> String {
        match self.log.path() {
            log if log.is_empty() => self.target.clone(),
            log => format!("{log}/{}", self.target),
        }
    }

    /// Opens the dead letters to read them. `None` if there are none. Creates nothing. Counting them takes no key.
    ///
    /// # Errors
    /// As [`OfflineReader::open`].
    pub fn open<F: Filesystem + Clone>(
        &self,
        data: &F,
        at_rest: &AtRestCrypto,
    ) -> Result<Option<DeadLetters<F>>, StorageError> {
        let Some(dir) = self.log.dir(data)? else {
            return Ok(None);
        };
        let Some(reader) = open_dead_letters(&dir, &self.target)? else {
            return Ok(None);
        };
        let note = self.note_name();
        let position = if dir.exists(&note)? {
            let (_, note) = Checkpoint::open(dir.open(&note)?)?;
            // If the note is damaged, everything is put back again.
            let position = note.into_option();
            let position = position.as_deref().and_then(<[u8]>::first_chunk);
            position.map_or(0, |bytes| u64::from_le_bytes(*bytes))
        } else {
            0
        };
        // If that is after the end, somebody has removed the files since. None of the new ones was put back.
        let is_valid = position <= reader.durable_head().get();
        Ok(Some(DeadLetters {
            reader: reader.with_at_rest(at_rest.clone()),
            redriven_up_to: if is_valid { position } else { 0 },
        }))
    }

    /// Puts the dead letters back into the stream that they come from, and remembers how far it has got. So doing it
    /// again only puts back what has been added since. The dead letters stay as they are.
    ///
    /// Each group of the stream gets the messages, also those that had no problem with them. So if several groups have
    /// given up the same message, the stream gets it once, even if one of them did so after it was put back.
    ///
    /// The messages are on the disk before it is noted that they are. After a crash in between, doing it again puts them
    /// back a second time, but none is lost.
    ///
    /// # Errors
    /// A [`RedriveError`]. The messages that were written before that are not put back again.
    pub fn redrive<F: Filesystem + Clone, C: Clock + Clone>(
        &self,
        data: &F,
        at_rest: &AtRestCrypto,
        clock: &C,
        config: LogConfig,
        time: MessageTime,
    ) -> Result<RedriveOutcome, RedriveError> {
        let mut outcome = RedriveOutcome::default();
        let letters = self.open(data, at_rest);
        let Some(letters) = letters.map_err(RedriveError::DeadLetters)? else {
            return Ok(outcome);
        };
        // This goes on after damaged dead letters, so somebody must have given them up.
        let refused = letters.reader.refuse_new_damage();
        refused.map_err(RedriveError::DeadLetters)?;
        outcome.damaged_records = letters.reader.damaged_records();
        let start = letters.redriven_up_to;
        let mut end = start;
        let mut opened = None;
        let mut seen = BTreeSet::new();
        let mut failure = None;
        for letter in letters.read() {
            let letter = match letter {
                Ok(letter) => letter,
                Err(error) => {
                    failure = Some(RedriveError::DeadLetters(error));
                    break;
                }
            };
            outcome.dlq_records += 1;
            let is_new = seen.insert(letter.message_id());
            if letters.is_redriven(&letter) {
                outcome.already_redriven += 1;
                continue;
            }
            if is_new {
                let (stream, _) = match &mut opened {
                    Some(opened) => opened,
                    none => {
                        let opened = self.open_stream(data, at_rest, clock, config, start);
                        none.insert(opened.map_err(RedriveError::Stream)?)
                    }
                };
                let time = match time {
                    MessageTime::Now => clock.now_unix_millis(),
                    MessageTime::Original => letter.timestamp_ms,
                };
                if let Err(error) = stream.append(&letter, time) {
                    failure = Some(RedriveError::Stream(error));
                    break;
                }
                outcome.messages += 1;
            }
            outcome.redriven += 1;
            end = letter.dlq_offset.get() + 1;
        }
        if end > start {
            let note = match opened {
                Some((stream, note)) => stream.sync().map(|()| note),
                // All of these messages were put back before.
                None => self.open_note(data),
            };
            let noted = note.and_then(|mut note| note.write(&end.to_le_bytes()));
            noted.map_err(RedriveError::Stream)?;
        }
        failure.map_or(Ok(outcome), Err)
    }

    /// Opens the stream to put dead letters back, and the file to note it. Those before `redriven_up_to` were put back
    /// already.
    fn open_stream<F: Filesystem + Clone, C: Clock + Clone>(
        &self,
        data: &F,
        at_rest: &AtRestCrypto,
        clock: &C,
        config: LogConfig,
        redriven_up_to: u64,
    ) -> Result<Opened<F, C>, StorageError> {
        let stream = Destination::open(&self.log, data, at_rest, clock, config)?;
        // Without a note, the messages would go back again the next time. So this finds out if it cannot be written, for
        // example because there is no space for it.
        let mut note = self.open_note(data)?;
        note.write(&redriven_up_to.to_le_bytes())?;
        Ok((stream, note))
    }

    /// Deletes the dead letters, also if they are too damaged to be read, or if this is not their key.
    ///
    /// If this is interrupted, there can be some left. They then count as not put back yet.
    ///
    /// # Errors
    /// A storage error if a file cannot be deleted. It has the kind [`io::ErrorKind::InvalidInput`] if there is
    /// something else than dead letters in the directory. Then nothing is deleted. With encrypted records, only the key can
    /// tell.
    pub fn purge<F: Filesystem + Clone>(
        &self,
        data: &F,
        at_rest: &AtRestCrypto,
    ) -> Result<DeadLetterPurge, StorageError> {
        let mut outcome = DeadLetterPurge::default();
        let Some(dir) = self.log.dir(data)? else {
            return Ok(outcome);
        };
        if !dir.subdir_exists(&self.target)? {
            return Ok(outcome);
        }
        let files = dir.subdir(&self.target)?;
        let segments = segment_ids(&files)?;
        if segments.is_empty() {
            return Ok(outcome);
        }
        let foreign = || {
            let text = "there is something else than dead letters in this directory";
            io::Error::new(io::ErrorKind::InvalidInput, text)
        };
        // For example, this is somebody's backup.
        if files
            .list_subdirs()?
            .iter()
            .any(|name| name != QUARANTINE_SUBDIR)
        {
            return Err(foreign().into());
        }
        if let Ok(Some(letters)) = self.open(data, at_rest) {
            let count = letters.count_records();
            outcome.dlq_records = count.records;
            outcome.not_redriven = count.not_redriven;
            let segments = segments.iter().map(|&id| letters.reader.read_segment(id));
            for record in segments.filter_map(Result::ok).flatten() {
                decode_entry(&record).ok_or_else(foreign)?;
            }
        }
        // The new ones get the same positions again, so without this they would count as put back.
        if dir.exists(&self.note_name())? {
            dir.remove(&self.note_name())?;
            dir.sync_dir()?;
        }
        clear_dir(&files, &|name| parse_segment_file_name(name).is_some())?;
        for id in segments {
            files.remove(&segment_file_name(id))?;
            // Whatever happens, there is no gap in what is left. The broker would not start with one.
            files.sync_dir()?;
            outcome.segments_removed += 1;
        }
        // After a power loss it can be there again, but there is nothing in it.
        dir.remove_subdir(&self.target)?;
        Ok(outcome)
    }

    /// The name of the file next to the dead letters that says how far they were put back into the stream.
    fn note_name(&self) -> String {
        format!("{}-redrive.ckpt", self.target)
    }

    /// Opens that file to write it. If there is none, it is created.
    fn open_note<F: Filesystem + Clone>(
        &self,
        data: &F,
    ) -> Result<Checkpoint<F::File>, StorageError> {
        let absent = || io::Error::from(io::ErrorKind::NotFound);
        let dir = self.log.dir(data)?.ok_or_else(absent)?;
        let name = self.note_name();
        let file = if dir.exists(&name)? {
            dir.open(&name)?
        } else {
            let file = dir.create_new(&name)?;
            dir.sync_dir()?;
            file
        };
        Ok(Checkpoint::open(file)?.0)
    }
}

impl<F: Filesystem> DeadLetters<F> {
    /// Reads them in the order in which they were written ([`read_dead_letters`]).
    pub fn read(&self) -> impl Iterator<Item = Result<DlqEntry, StorageError>> + '_ {
        read_dead_letters(&self.reader)
    }

    /// Whether `letter` was put back into its stream.
    #[must_use]
    pub fn is_redriven(&self, letter: &DlqEntry) -> bool {
        letter.dlq_offset.get() < self.redriven_up_to
    }

    /// How many there are. This takes no key: if they are encrypted, all records count, because only the key would tell whether
    /// something else is among them.
    ///
    /// # Errors
    /// An IO error, or a decode error of a segment.
    pub fn count(&self) -> Result<DeadLetterCount, StorageError> {
        let mut count = DeadLetterCount::default();
        for letter in self.read() {
            match letter {
                Ok(letter) => {
                    count.records += 1;
                    count.not_redriven += u64::from(!self.is_redriven(&letter));
                }
                // Then the whole log is encrypted.
                Err(StorageError::EncryptedSegmentNoKey { .. }) => return Ok(self.count_records()),
                Err(error) => return Err(error),
            }
        }
        Ok(count)
    }

    /// Counts all records as dead letters. Their log is never compacted, so each has an offset of its own.
    fn count_records(&self) -> DeadLetterCount {
        DeadLetterCount {
            records: self.reader.intact_records(),
            not_redriven: self.records_not_redriven(),
        }
    }

    fn records_not_redriven(&self) -> u64 {
        let start = self.reader.earliest_retained().get();
        let start = start.max(self.redriven_up_to);
        let damaged = self.reader.damaged();
        let damaged = damaged.map(|(range, _)| range.to.saturating_sub(range.from.max(start)));
        let all = self.reader.durable_head().get().saturating_sub(start);
        all.saturating_sub(damaged.sum())
    }

    /// Their log. It also knows what is damaged in it.
    #[must_use]
    pub fn log(&self) -> &OfflineReader<F> {
        &self.reader
    }
}

/// A stream to put dead letters back into, and the file that says how far this has got.
type Opened<F, C> = (Destination<F, C>, Checkpoint<<F as Filesystem>::File>);

/// The log that dead letters are put back into.
enum Destination<F: Filesystem, C: Clock> {
    Own(Log<F, C>),
    /// That of all named streams (#597).
    Shared(SharedWal<F, C>, StreamId),
}

impl<F: Filesystem + Clone, C: Clock + Clone> Destination<F, C> {
    fn open(
        log: &StreamLog,
        data: &F,
        at_rest: &AtRestCrypto,
        clock: &C,
        config: LogConfig,
    ) -> Result<Destination<F, C>, StorageError> {
        let absent = || io::Error::new(io::ErrorKind::NotFound, "the stream does not exist");
        let (clock, at_rest) = (clock.clone(), at_rest.clone());
        match log {
            StreamLog::Named(stream) if data.subdir_exists(SHARED_WAL_SUBDIR)? => {
                let id = StreamId::named(stream).map_err(|_| absent())?;
                let (mut shared, _) = SharedWal::open_with_at_rest(data, clock, config, at_rest)?;
                shared.declare(&id).map_err(|_| absent())?;
                Ok(Destination::Shared(shared, id))
            }
            log => {
                let dir = log.dir(data)?.ok_or_else(absent)?;
                let log = Log::open_with_at_rest(dir, clock, config, at_rest)?;
                Ok(Destination::Own(log))
            }
        }
    }

    fn append(&mut self, letter: &DlqEntry, timestamp_ms: u64) -> Result<(), StorageError> {
        // The payload is as it was in the stream, so it can be compressed. The log finds out the other flags.
        let compressed = letter.original_flags.bits() & RecordFlags::COMPRESSED.bits();
        let message = Append {
            timestamp_ms,
            flags: RecordFlags::from_bits(compressed),
            key: &letter.key,
            headers: &letter.headers,
            payload: &letter.payload,
        };
        match self {
            Destination::Own(log) => {
                log.append_with_subject(&message, &letter.subject)?;
            }
            // A stream in the shared log has no subjects.
            Destination::Shared(shared, id) => {
                shared.append_to(id, &message)?;
            }
        }
        Ok(())
    }

    fn sync(self) -> Result<(), StorageError> {
        match self {
            Destination::Own(mut log) => log.sync(),
            Destination::Shared(mut shared, _) => shared.sync().map(|_| ()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dlq::{DlqSink, DLQ_SUBDIR};
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::io::{RandomAccessFile as _, Reservation};
    use crate::limited::LimitedFs;
    use crate::log::{AtRestCrypto, DamagedSegments};
    use crate::segment::OwnedRecord;
    use bytes::Bytes;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::types::{Offset, Seq};

    const NOW: u64 = 50_000;

    /// A stream with one message, and where its dead letters are.
    #[derive(Debug)]
    struct Rig<F> {
        data: F,
        place: DeadLetterPlace,
        is_shared: bool,
    }

    const KINDS: usize = 5;

    /// One of the kinds of logs that there are. In the last one, all named streams share a log.
    fn rig<F: Filesystem + Clone>(kind: usize, data: F) -> Rig<F> {
        let jobs = "jobs".to_string();
        let log = match kind {
            0 => StreamLog::Default,
            2 => StreamLog::Partition(jobs, 1),
            3 => StreamLog::Level(jobs, 2),
            _ => StreamLog::Named(jobs),
        };
        let rig = Rig {
            data,
            place: DeadLetterPlace {
                log,
                target: DLQ_SUBDIR.to_string(),
            },
            is_shared: kind == KINDS - 1,
        };
        let first = rig.message(0);
        let first = Append {
            timestamp_ms: first.timestamp_ms,
            flags: first.flags,
            key: &first.key,
            headers: &first.headers,
            payload: &first.payload,
        };
        if rig.is_shared {
            let mut shared = rig.shared();
            shared.append_to(&rig.id(), &first).unwrap();
            shared.sync().unwrap();
        }
        let dir = rig.place.log.create_dir(&rig.data);
        if !rig.is_shared {
            let mut log = Log::open(dir, ManualClock::new(), LogConfig::default()).unwrap();
            log.append(&first).unwrap();
            log.sync().unwrap();
        }
        rig
    }

    /// One of each kind.
    fn rigs<F: Filesystem + Clone>(data: impl Fn() -> F) -> Vec<Rig<F>> {
        (0..KINDS).map(|kind| rig(kind, data())).collect()
    }

    impl<F: Filesystem + Clone> Rig<F> {
        fn message(&self, offset: u64) -> OwnedRecord {
            // A stream in the shared log has none.
            let (flags, subject) = if self.is_shared {
                (RecordFlags::EMPTY, String::new())
            } else {
                (RecordFlags::HAS_SUBJECT, format!("jobs.{offset}"))
            };
            OwnedRecord {
                offset: Offset::new(offset),
                seq: Seq::new(offset),
                timestamp_ms: 1000 + offset,
                flags,
                key: Bytes::from(format!("key-{offset}")),
                headers: Bytes::from(format!("headers-{offset}")),
                payload: Bytes::from(format!("payload-{offset}")),
                name: Bytes::from(subject),
                producer: Bytes::new(),
            }
        }

        /// `group` has given up `message`.
        fn bury(&self, group: &str, message: &OwnedRecord) {
            let dir = self.place.log.create_dir(&self.data);
            let config = LogConfig::default();
            let mut sink = DlqSink::open_at(
                &dir,
                &self.place.target,
                ManualClock::new(),
                config,
                AtRestCrypto::default(),
            )
            .unwrap();
            sink.append_poison(group, message, 6).unwrap();
        }

        fn redrive(&self, time: MessageTime) -> Result<RedriveOutcome, RedriveError> {
            self.redrive_with(LogConfig::default(), time)
        }

        fn redrive_with(
            &self,
            config: LogConfig,
            time: MessageTime,
        ) -> Result<RedriveOutcome, RedriveError> {
            let clock = ManualClock::at_unix_millis(NOW);
            self.place
                .redrive(&self.data, &AtRestCrypto::default(), &clock, config, time)
        }

        /// How many dead letters are put back now, and how many were before.
        fn redrives(&self) -> (u64, u64) {
            let outcome = self.redrive(MessageTime::Now).unwrap();
            (outcome.redriven, outcome.already_redriven)
        }

        fn dead_letters(&self) -> usize {
            let letters = self
                .place
                .open(&self.data, &AtRestCrypto::default())
                .unwrap();
            letters.map_or(0, |letters| letters.read().count())
        }

        fn id(&self) -> StreamId {
            StreamId::named(self.place.log.stream()).unwrap()
        }

        fn shared(&self) -> SharedWal<F, ManualClock> {
            let config = LogConfig::default();
            let (mut shared, _) = SharedWal::open(&self.data, ManualClock::new(), config).unwrap();
            shared.declare(&self.id()).unwrap();
            shared
        }

        /// The messages that the stream has got after its first one.
        fn added(&self) -> Vec<OwnedRecord> {
            let messages = if self.is_shared {
                self.shared().read_stream(&self.id(), 0, 100).unwrap()
            } else {
                let dir = self.place.log.dir(&self.data).unwrap().unwrap();
                let log = Log::open(dir, ManualClock::new(), LogConfig::default()).unwrap();
                log.read_from(Offset::ZERO, 100).unwrap()
            };
            messages.into_iter().skip(1).collect()
        }

        fn added_offsets(&self) -> Vec<u64> {
            let messages = self.added().into_iter();
            messages
                .map(|message| message.timestamp_ms - 1000)
                .collect()
        }
    }

    /// All dead letters are found, whatever stream and target they belong to, and nothing else is.
    #[test]
    fn all_dead_letters_are_found() {
        let data = InMemoryFs::new();
        assert!(DeadLetterPlace::all(&data).unwrap().is_empty());
        let mut expected = Vec::new();
        for mut rig in rigs(|| data.clone()).into_iter().take(4) {
            let dir = rig.place.log.create_dir(&data);
            dir.subdir("empty").unwrap().create_new("file").unwrap();
            let other = dir.subdir("quarantine").unwrap();
            other.create_new(&segment_file_name(0)).unwrap();
            for target in ["audit", DLQ_SUBDIR] {
                rig.place.target = target.to_string();
                rig.bury("workers", &rig.message(3));
                expected.push(rig.place.clone());
            }
        }
        assert!(expected.windows(2).all(|two| two[0] < two[1]));
        assert_eq!(DeadLetterPlace::all(&data).unwrap(), expected);
    }

    /// Dead letters go back into the stream that they come from, each message once, and with everything that it had.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn dead_letters_go_back_into_their_stream() {
        for time in [MessageTime::Now, MessageTime::Original] {
            for rig in rigs(InMemoryFs::new) {
                let context = format!("{rig:?}, {time:?}");
                let other_target = Rig {
                    data: rig.data.clone(),
                    place: DeadLetterPlace {
                        log: rig.place.log.clone(),
                        target: "audit".to_string(),
                    },
                    is_shared: rig.is_shared,
                };
                other_target.bury("a", &rig.message(9));
                let messages = [3, 4, 5].map(|offset| rig.message(offset));
                rig.bury("a", &messages[0]);
                rig.bury("b", &messages[0]);
                rig.bury("a", &messages[1]);
                let expected = RedriveOutcome {
                    redriven: 3,
                    messages: 2,
                    dlq_records: 3,
                    already_redriven: 0,
                    damaged_records: 0,
                };
                assert_eq!(rig.redrive(time).unwrap(), expected, "{context}");
                assert_eq!(rig.added().len(), 2, "{context}");

                let expected = RedriveOutcome {
                    redriven: 0,
                    messages: 0,
                    already_redriven: 3,
                    ..expected
                };
                assert_eq!(rig.redrive(time).unwrap(), expected, "{context}");
                assert_eq!(rig.added().len(), 2, "{context}");

                // The other group gives up a message that was put back already. It will get that one, too.
                rig.bury("b", &messages[1]);
                let expected = RedriveOutcome {
                    redriven: 1,
                    dlq_records: 4,
                    ..expected
                };
                assert_eq!(rig.redrive(time).unwrap(), expected, "{context}");
                rig.bury("b", &messages[2]);
                let expected = RedriveOutcome {
                    messages: 1,
                    dlq_records: 5,
                    already_redriven: 4,
                    ..expected
                };
                assert_eq!(rig.redrive(time).unwrap(), expected, "{context}");
                assert_eq!(rig.dead_letters(), 5, "{context}");

                let added = rig.added();
                assert_eq!(added.len(), messages.len(), "{context}");
                for (found, message) in added.iter().zip(&messages) {
                    let time = match time {
                        MessageTime::Now => NOW,
                        MessageTime::Original => message.timestamp_ms,
                    };
                    assert_eq!(found.timestamp_ms, time, "{context}");
                    let parts = |m: &OwnedRecord| {
                        [&m.key[..], &m.headers, &m.payload, m.subject()].map(<[u8]>::to_vec)
                    };
                    assert_eq!(parts(found), parts(message), "{context}");
                }
                assert_eq!(other_target.redrives(), (1, 0), "{context}");
            }
        }
    }

    /// After a loss, a message can have the offset of another one, and two messages can have the same content.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_message_is_known_by_its_offset_and_its_content() {
        for rig in rigs(InMemoryFs::new) {
            let first = rig.message(3);
            let same_offset = OwnedRecord {
                offset: first.offset,
                ..rig.message(4)
            };
            let same_content = OwnedRecord {
                offset: Offset::new(5),
                ..first.clone()
            };
            let messages = [first, same_offset, same_content];
            for message in &messages {
                rig.bury("a", message);
                rig.bury("b", message);
            }
            let outcome = rig.redrive(MessageTime::Now).unwrap();
            assert_eq!((outcome.redriven, outcome.messages), (6, 3), "{rig:?}");
            let payloads = rig.added().into_iter().map(|message| message.payload);
            assert!(payloads.eq(messages.map(|message| message.payload)));
        }
    }

    /// Damage can cost a shared log all messages of a stream, so that it does not know the stream any more. Its dead
    /// letters are somewhere else.
    #[test]
    fn dead_letters_go_back_into_a_shared_log_that_has_lost_their_stream() {
        let rig = Rig {
            data: InMemoryFs::new(),
            ..rig(KINDS - 1, InMemoryFs::new())
        };
        assert!(rig.is_shared);
        let config = LogConfig::default();
        let (shared, _) = SharedWal::open(&rig.data, ManualClock::new(), config).unwrap();
        assert!(shared.stream_ids().is_empty());
        drop(shared);
        let message = rig.message(3);
        rig.bury("workers", &message);
        assert_eq!(rig.redrives(), (1, 0));
        let messages = rig.shared().read_stream(&rig.id(), 0, 100).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].payload, message.payload);
    }

    /// The payload of a dead letter is as it was in the stream. If it is compressed, a consumer has to know that.
    #[test]
    fn a_compressed_message_comes_back_as_such() {
        for rig in rigs(InMemoryFs::new) {
            let mut message = rig.message(3);
            message.flags = RecordFlags::COMPRESSED.with(RecordFlags::HAS_KEY);
            rig.bury("a", &message);
            rig.bury("a", &rig.message(4));
            assert_eq!(rig.redrives(), (2, 0));
            let added = rig.added();
            assert_eq!(added[0].payload, message.payload);
            let is_compressed =
                |message: &OwnedRecord| message.flags.contains(RecordFlags::COMPRESSED);
            assert!(is_compressed(&added[0]) && !is_compressed(&added[1]));
        }
    }

    /// Where there are no dead letters, nothing happens, and nothing is created.
    #[test]
    fn without_dead_letters_nothing_happens() {
        let data = InMemoryFs::new();
        for mut rig in rigs(InMemoryFs::new) {
            let dir = rig.place.log.create_dir(&rig.data);
            assert_eq!(
                rig.redrive(MessageTime::Now).unwrap(),
                RedriveOutcome::default()
            );
            assert_eq!(
                rig.place
                    .purge(&rig.data, &AtRestCrypto::default())
                    .unwrap(),
                DeadLetterPurge::default()
            );
            assert!(!dir.subdir_exists(DLQ_SUBDIR).unwrap());
            assert!(!dir.exists("dlq-redrive.ckpt").unwrap());
            // Now the same where there is no stream either.
            rig.data = data.clone();
            assert_eq!(
                rig.redrive(MessageTime::Now).unwrap(),
                RedriveOutcome::default()
            );
            assert_eq!(
                rig.place
                    .purge(&rig.data, &AtRestCrypto::default())
                    .unwrap(),
                DeadLetterPurge::default()
            );
        }
        assert!(data.list().unwrap().is_empty() && data.list_subdirs().unwrap().is_empty());
    }

    /// Damaged dead letters are only skipped once somebody has given them up. The others keep their positions, so each
    /// one is put back once.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn putting_back_goes_on_after_a_damaged_dead_letter() {
        let config = LogConfig {
            max_segment_bytes: 500,
            ..LogConfig::default()
        };
        for rig in rigs(InMemoryFs::new) {
            let dir = rig.place.log.create_dir(&rig.data);
            let bury = |config, offsets: std::ops::Range<u64>| {
                let mut sink = DlqSink::open_at(
                    &dir,
                    DLQ_SUBDIR,
                    ManualClock::new(),
                    config,
                    AtRestCrypto::default(),
                )
                .unwrap();
                for offset in offsets {
                    sink.append_poison("a", &rig.message(offset), 6).unwrap();
                }
                assert!(sink.log().segment_count() > 1);
            };
            bury(config, 1..9);
            assert_eq!(rig.redrives(), (8, 0));

            let file = dir.subdir(DLQ_SUBDIR).unwrap();
            let file = file.open(&segment_file_name(0)).unwrap();
            file.write_all_at(&[0xff], 64 + 40).unwrap();
            let error = rig.redrive(MessageTime::Now).unwrap_err();
            let is_damage = matches!(error, RedriveError::DeadLetters(StorageError::Damaged(_)));
            assert!(is_damage, "{error}");
            bury(config.with_damaged_segments(DamagedSegments::Accept), 9..11);
            let expected = RedriveOutcome {
                redriven: 2,
                messages: 2,
                dlq_records: 9,
                already_redriven: 7,
                damaged_records: 1,
            };
            assert_eq!(rig.redrive(MessageTime::Now).unwrap(), expected);
            let payloads = rig.added().into_iter().map(|message| message.payload);
            assert!(payloads.eq((1..11).map(|offset| rig.message(offset).payload)));
        }
    }

    /// If the stream takes only some of the messages, these are not put back again later.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn messages_that_do_not_fit_are_put_back_later() {
        for rig in rigs(InMemoryFs::new) {
            for offset in 1..7 {
                rig.bury("a", &rig.message(offset));
            }
            let full = LogConfig {
                max_total_bytes: 400,
                ..LogConfig::default()
            };
            let error = rig.redrive_with(full, MessageTime::Original).unwrap_err();
            let is_full = matches!(&error, RedriveError::Stream(error) if error.is_at_capacity());
            assert!(is_full, "{error}");
            let before = rig.added_offsets().len() as u64;
            assert!((1..6).contains(&before), "{before}");
            let outcome = rig.redrive(MessageTime::Original).unwrap();
            assert_eq!(outcome.already_redriven, before);
            assert_eq!(rig.added_offsets(), [1, 2, 3, 4, 5, 6]);
        }
    }

    /// However full the disk is, no message goes back a second time because there was no space to note the first one.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn no_message_goes_back_twice_because_the_disk_is_full() {
        for kind in 0..KINDS {
            // Not more than needed, because a log takes some of it in advance. A shared log has a file of 120 KB.
            let plenty = if kind == KINDS - 1 { 125_000 } else { 2000 };
            for reservation in [Reservation::Kept, Reservation::Unsure, Reservation::Nothing] {
                let mut results = BTreeSet::new();
                for free in (0..500).step_by(9) {
                    let (fs, disk) = LimitedFs::new(InMemoryFs::new(), plenty);
                    disk.set_reservation(reservation);
                    let rig = rig(kind, fs);
                    let mut sink = small_sink(&rig).unwrap();
                    for offset in 1..5 {
                        // A message can need less space than the note.
                        let message = OwnedRecord {
                            key: Bytes::new(),
                            headers: Bytes::new(),
                            payload: Bytes::new(),
                            name: Bytes::new(),
                            ..rig.message(offset)
                        };
                        sink.append_poison("a", &message, 6).unwrap();
                    }
                    drop(sink);
                    // This opens the stream, which gives the space back that was reserved for later messages.
                    assert!(rig.added().is_empty());
                    disk.set_free(free);
                    let result = rig.redrive(MessageTime::Original);
                    disk.set_free(plenty);
                    let first = rig.added_offsets();
                    rig.redrive(MessageTime::Original).unwrap();
                    let context = format!("{rig:?}, {reservation:?}, {free} bytes: {first:?}");
                    assert_eq!(rig.added_offsets(), [1, 2, 3, 4], "{context}");
                    if result.is_ok() {
                        assert_eq!(first.len(), 4, "{context}");
                    }
                    results.insert((first.len(), result.is_ok()));
                }
                // The test has seen a disk with space for some of the messages, and for none and all.
                assert!(results.len() > 3, "{results:?}");
                assert!(results.contains(&(0, false)) && results.contains(&(4, true)));
            }
        }
    }

    /// The newest file of the stream still has space that was reserved for messages. So they could go back, but there
    /// would be no note of that. (The disk says that it has space, as one does if only a quota is used up.)
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn no_message_goes_back_without_space_for_the_note() {
        for kind in 0..KINDS {
            let plenty = 1 << 20;
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), plenty);
            let rig = rig(kind, fs);
            rig.bury("a", &rig.message(1));
            // An earlier attempt has not got further than this.
            let dir = rig.place.log.dir(&rig.data).unwrap().unwrap();
            dir.create_new(&rig.place.note_name()).unwrap();
            disk.set_can_shorten(false);
            disk.set_claimed(Some(plenty));
            disk.set_free(0);
            rig.redrive(MessageTime::Original).unwrap_err();
            disk.set_free(plenty);
            assert!(rig.added().is_empty(), "{:?}", rig.place);
            rig.redrive(MessageTime::Original).unwrap();
            assert_eq!(rig.added_offsets(), [1], "{:?}", rig.place);
        }
    }

    /// Whatever cannot be read, this says so, and nothing is left out.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_dead_letter_that_cannot_be_read_is_not_left_out() {
        let config = LogConfig {
            max_segment_bytes: 200,
            ..LogConfig::default()
        };
        for kind in 0..KINDS {
            let mut failed = 0;
            for read in 1..1000 {
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                let rig = rig(kind, fs.clone());
                let dir = rig.place.log.create_dir(&fs);
                let mut sink = DlqSink::open_at(
                    &dir,
                    DLQ_SUBDIR,
                    ManualClock::new(),
                    config,
                    AtRestCrypto::default(),
                )
                .unwrap();
                for offset in 1..7 {
                    sink.append_poison("a", &rig.message(offset), 6).unwrap();
                }
                assert!(sink.log().segment_count() > 2);
                drop(sink);

                control.fail_read_on(read);
                let result = rig.redrive(MessageTime::Original);
                let is_over = control.is_failure_pending();
                control.fail_read_on(0);
                if result.is_ok() {
                    assert_eq!(
                        rig.added_offsets(),
                        [1, 2, 3, 4, 5, 6],
                        "kind {kind}, read {read}"
                    );
                }
                if is_over {
                    result.unwrap();
                    break;
                }
                failed += u32::from(result.is_err());
                rig.redrive(MessageTime::Original).unwrap();
                assert_eq!(
                    rig.added_offsets(),
                    [1, 2, 3, 4, 5, 6],
                    "kind {kind}, read {read}"
                );
            }
            assert!((10..999).contains(&failed), "{failed}");
        }
    }

    /// Whatever step a power loss interrupts, each message is in the stream when it is done again, and at most twice. One
    /// that was put back before is not put back again.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn no_message_is_lost_if_putting_back_is_interrupted() {
        for (kind, written) in (0..KINDS).flat_map(|kind| [(kind, 0), (kind, u64::MAX)]) {
            let mut interrupted = 0;
            for step in 0..100 {
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                let rig = rig(kind, fs.clone());
                rig.bury("a", &rig.message(1));
                rig.redrive(MessageTime::Original).unwrap();
                for offset in 2..5 {
                    rig.bury("a", &rig.message(offset));
                }
                control.stop_after(control.change_count() + step);
                let is_done = rig.redrive(MessageTime::Original).is_ok();
                fs.inner().simulate_power_loss_with(written);
                let rig = Rig {
                    data: fs.inner().clone(),
                    place: rig.place,
                    is_shared: rig.is_shared,
                };
                rig.redrive(MessageTime::Original).unwrap();
                let added = rig.added_offsets();
                let context = format!("{:?}, step {step}, {written}: {added:?}", rig.place);
                let once = added == [1, 2, 3, 4];
                assert!(once || added == [1, 2, 3, 4, 2, 3, 4], "{context}");
                assert_eq!(rig.redrives(), (0, 4), "{context}");
                if is_done {
                    assert!(once, "{context}");
                    break;
                }
                interrupted += 1;
            }
            assert!((5..100).contains(&interrupted), "{interrupted}");
        }
    }

    /// Deleted dead letters are gone, and those that come later are not taken for ones that were put back.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn deleted_dead_letters_are_gone() {
        for rig in rigs(InMemoryFs::new) {
            for offset in 1..4 {
                rig.bury("a", &rig.message(offset));
            }
            assert_eq!(rig.redrives(), (3, 0));
            rig.bury("a", &rig.message(4));
            // Recovery has copied something damaged there.
            let files = rig.place.log.create_dir(&rig.data);
            let files = files.subdir(DLQ_SUBDIR).unwrap();
            let copies = files.subdir(QUARANTINE_SUBDIR).unwrap();
            copies.create_new("copy").unwrap();
            let expected = DeadLetterPurge {
                dlq_records: 4,
                not_redriven: 1,
                segments_removed: 1,
            };
            assert_eq!(
                rig.place
                    .purge(&rig.data, &AtRestCrypto::default())
                    .unwrap(),
                expected
            );
            assert_eq!(rig.dead_letters(), 0);
            assert!(DeadLetterPlace::all(&rig.data).unwrap().is_empty());
            assert!(!copies.exists("copy").unwrap());
            assert_eq!(rig.added().len(), 3, "{rig:?}");

            for offset in 5..10 {
                rig.bury("a", &rig.message(offset));
            }
            assert_eq!(rig.redrives(), (5, 0));
            assert_eq!(rig.added().len(), 8);
        }
    }

    /// A directory is only deleted if it has the name of a target, and nothing but dead letters in it.
    #[test]
    fn nothing_but_dead_letters_is_deleted() {
        for name in ["streams", "PStreams", "x.ckpt", "LOCK", "..", "a/b", ""] {
            assert!(
                DeadLetterPlace::new(StreamLog::Default, name).is_none(),
                "{name}"
            );
        }
        for rig in rigs(InMemoryFs::new) {
            let other = DeadLetterPlace::new(rig.place.log.clone(), "copy").unwrap();
            let dir = rig.place.log.create_dir(&rig.data).subdir("copy").unwrap();
            dir.create_new("notes").unwrap();
            assert_eq!(
                other.purge(&rig.data, &AtRestCrypto::default()).unwrap(),
                DeadLetterPurge::default()
            );
            assert!(dir.exists("notes").unwrap());

            let mut log = Log::open(dir.clone(), ManualClock::new(), LogConfig::default()).unwrap();
            let message = Append {
                timestamp_ms: 1,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"headers",
                payload: b"payload",
            };
            log.append(&message).unwrap();
            log.sync().unwrap();
            drop(log);
            let refuses = || {
                let before = dir.list().unwrap();
                let error = other
                    .purge(&rig.data, &AtRestCrypto::default())
                    .unwrap_err();
                let is_refused = matches!(&error, StorageError::Io(e) if e.kind() == io::ErrorKind::InvalidInput);
                assert!(is_refused, "{error}");
                assert_eq!(dir.list().unwrap(), before);
            };
            refuses();
            // A copy of a data directory is recognised even if nobody can read it any more.
            let file = dir.open(&segment_file_name(0)).unwrap();
            file.write_all_at(&[b'?'; 100], 0).unwrap();
            let streams = dir.subdir("streams").unwrap();
            streams.create_new("file").unwrap();
            refuses();
            streams.remove("file").unwrap();
            dir.remove_subdir("streams").unwrap();
            other.purge(&rig.data, &AtRestCrypto::default()).unwrap();
            // Not even the directory is left.
            assert_eq!(dir.list().unwrap_err().kind(), io::ErrorKind::NotFound);
        }
    }

    /// The dead letters of a rig, with at most two in a segment.
    fn small_sink<F: Filesystem + Clone>(
        rig: &Rig<F>,
    ) -> Result<DlqSink<F, ManualClock>, StorageError> {
        let config = LogConfig {
            max_segment_bytes: 200,
            ..LogConfig::default()
        };
        let dir = rig.place.log.create_dir(&rig.data);
        DlqSink::open_at(
            &dir,
            DLQ_SUBDIR,
            ManualClock::new(),
            config,
            AtRestCrypto::default(),
        )
    }

    /// A rig with six dead letters that were put back. If they are damaged, the broker cannot open them any more.
    fn six_put_back<F: Filesystem + Clone>(data: F, is_damaged: bool) -> Rig<F> {
        let rig = rig(1, data);
        let mut sink = small_sink(&rig).unwrap();
        for offset in 1..7 {
            sink.append_poison("a", &rig.message(offset), 6).unwrap();
        }
        assert!(sink.log().segment_count() > 2);
        drop(sink);
        assert_eq!(rig.redrives(), (6, 0));
        if is_damaged {
            let dir = rig.place.log.create_dir(&rig.data);
            let files = dir.subdir(DLQ_SUBDIR).unwrap();
            for id in segment_ids(&files).unwrap() {
                let file = files.open(&segment_file_name(id)).unwrap();
                file.write_all_at(&[b'?'; 100], 0).unwrap();
            }
            assert!(small_sink(&rig).is_err());
        }
        rig
    }

    /// Deletes the dead letters of such a rig, but the power is lost after `changes` changes to the disk. Which of those
    /// without a sync it has written say the bits of `written`. Returns whether the purge was over before.
    fn interrupted_purge(is_damaged: bool, changes: u64, written: u64) -> bool {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let rig = six_put_back(fs.clone(), is_damaged);
        control.stop_after(control.change_count() + changes);
        let purged = rig.place.purge(&fs, &AtRestCrypto::default());
        let context = format!("{changes} changes, {written:b} written");
        fs.inner().simulate_power_loss_with(written);
        let rig = Rig {
            data: fs.inner().clone(),
            place: rig.place,
            is_shared: rig.is_shared,
        };
        if let Ok(purged) = &purged {
            let letters = if is_damaged { 0 } else { 6 };
            assert_eq!((purged.dlq_records, purged.not_redriven), (letters, 0));
            assert!(purged.segments_removed > 2);
            assert_eq!(rig.dead_letters(), 0, "{context}");
        }
        match small_sink(&rig) {
            Ok(mut sink) => {
                for offset in 7..14 {
                    sink.append_poison("a", &rig.message(offset), 6).unwrap();
                }
                drop(sink);
                let (redriven, already) = rig.redrives();
                assert!(redriven >= 7, "{context}: {redriven}, {already}");
            }
            Err(error) => assert!(is_damaged, "{context}: {error}"),
        }
        purged.is_ok()
    }

    /// Dead letters can also be deleted if the broker cannot open them any more. Whatever step a power loss interrupts, and
    /// whatever the disk has written without a sync, the broker can open what is left, unless it was damaged before, and
    /// what it adds does not count as put back.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn deleting_does_not_need_intact_files() {
        for is_damaged in [false, true] {
            let is_over = |changes| {
                let results =
                    (0..16).map(|written| interrupted_purge(is_damaged, changes, written));
                let over = results.filter(|is_over| *is_over).count();
                assert!(over == 0 || over == 16);
                over > 0
            };
            let interrupted = (0..100).take_while(|&changes| !is_over(changes)).count();
            assert!((5..100).contains(&interrupted), "{interrupted}");
        }
    }

    /// If somebody has removed the files by hand, the new dead letters are not taken for those that were put back.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn new_files_do_not_count_as_put_back() {
        for rig in rigs(InMemoryFs::new) {
            for offset in 1..4 {
                rig.bury("a", &rig.message(offset));
            }
            assert_eq!(rig.redrives(), (3, 0));
            let files = rig.place.log.create_dir(&rig.data);
            clear_dir(&files.subdir(DLQ_SUBDIR).unwrap(), &|_| false).unwrap();
            rig.bury("a", &rig.message(4));
            rig.bury("a", &rig.message(5));
            assert_eq!(rig.redrives(), (2, 0));
            assert_eq!(rig.redrives(), (0, 2));
        }
    }
}
