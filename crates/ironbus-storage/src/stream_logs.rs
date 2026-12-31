// SPDX-License-Identifier: MIT OR Apache-2.0
//! Finds the logs that consumers read in a data directory: that of the default stream, of each named stream, and of
//! each partition and priority level. The commands for a stopped broker use this, so that they reach all of them in the
//! same way.
//!
//! Next to the messages, the directory of a log has the positions of its consumer groups, and its dead letters. If all
//! named streams share one log (#597), only the messages are elsewhere.

use crate::fs::Filesystem;
use crate::layout::{
    PARTITIONED_STREAMS_SUBDIR, PRIORITY_STREAMS_SUBDIR, SHARED_WAL_SUBDIR, STREAMS_SUBDIR,
};
use crate::log::AtRestCrypto;
use crate::naming::{
    parse_partition_subdir_name, parse_stream_subdir_name, partition_subdir_name,
    stream_subdir_name,
};
use crate::offline::OfflineReader;
use crate::segment::{OwnedRecord, StorageError};
use crate::shared_wal::{ranges_of_streams, StreamInLog};
use std::collections::BTreeMap;
use std::io;

/// A log that consumers read.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StreamLog {
    /// That of the default stream, in the data directory itself.
    Default,
    /// That of a named stream.
    Named(String),
    /// One partition of a stream.
    Partition(String, u32),
    /// One level of a priority stream.
    Level(String, u32),
}

/// Makes the log of a partition or a priority level from the name of its stream and its number.
type LogOfPart = fn(String, u32) -> StreamLog;

/// Which messages a log has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogRange {
    /// The offset of the oldest one, or of the next one if there is none.
    pub earliest_retained: u64,
    /// The offset that the next one gets.
    pub durable_head: u64,
    /// How many there are, without the damaged ones.
    pub records: u64,
    /// Whether some are damaged, or the log ends in something that is not a message. For a stream in a shared log, that
    /// is about the shared log.
    pub has_loss: bool,
}

/// A log with its messages, or why they cannot be read.
pub type FoundLog = (StreamLog, Result<LogRange, StorageError>);

impl LogRange {
    /// Finds out which messages the log in `dir` has. Changes nothing.
    ///
    /// # Errors
    /// As [`OfflineReader::open`].
    pub fn read<F: Filesystem>(dir: F) -> Result<LogRange, StorageError> {
        OfflineReader::open(dir).map(|reader| LogRange::from(&reader))
    }
}

/// The messages of a stream, or of a partition or priority level ([`StreamLog::messages`]).
#[derive(Debug)]
pub struct Messages<F: Filesystem> {
    reader: OfflineReader<F>,
    /// Which ones they are, if this is a log that all named streams share.
    shared: Option<StreamInLog>,
}

impl<F: Filesystem> Messages<F> {
    /// All of them, from the oldest to the newest one. They are read one segment at a time. Those that are damaged are left out.
    ///
    /// # Errors
    /// The same as [`OfflineReader::read_segment`]. That is the end, because in a log that all named streams share, nobody knows
    /// which offsets the messages behind it have.
    pub fn iter(&self) -> impl Iterator<Item = Result<OwnedRecord, StorageError>> + '_ {
        let mut segments = self.reader.segment_ids().iter();
        let mut records = Vec::new().into_iter();
        let mut shared = self.shared.clone();
        std::iter::from_fn(move || loop {
            for record in records.by_ref() {
                let message = match &mut shared {
                    Some(stream) => stream.take(record),
                    None => Some(record),
                };
                if message.is_some() {
                    return message.map(Ok);
                }
            }
            match self.reader.read_segment(*segments.next()?) {
                Ok(next) => records = next.into_iter(),
                Err(error) => {
                    segments = [].iter();
                    return Some(Err(error));
                }
            }
        })
    }

    /// The log, which says what is damaged. If all named streams share it, the offsets there are not those in the stream.
    #[must_use]
    pub fn log(&self) -> &OfflineReader<F> {
        &self.reader
    }
}

impl<F: Filesystem> From<&OfflineReader<F>> for LogRange {
    fn from(reader: &OfflineReader<F>) -> LogRange {
        LogRange {
            earliest_retained: reader.earliest_retained().get(),
            durable_head: reader.durable_head().get(),
            records: reader.intact_records(),
            has_loss: reader.damaged_records() > 0 || !reader.loss_report().is_empty(),
        }
    }
}

impl StreamLog {
    /// All that there are, sorted. Creates nothing. Directories with other names are left out, as the broker does it.
    ///
    /// # Errors
    /// An IO error from listing a directory.
    pub fn all<F: Filesystem>(data: &F) -> io::Result<Vec<StreamLog>> {
        let mut logs = vec![StreamLog::Default];
        for (stream, _) in streams_in(data, STREAMS_SUBDIR)? {
            logs.push(StreamLog::Named(stream));
        }
        let kinds: [(&str, LogOfPart); 2] = [
            (PARTITIONED_STREAMS_SUBDIR, StreamLog::Partition),
            (PRIORITY_STREAMS_SUBDIR, StreamLog::Level),
        ];
        for (parent, log) in kinds {
            for (stream, dir) in streams_in(data, parent)? {
                let parts = dir.list_subdirs()?;
                let parts = parts
                    .iter()
                    .filter_map(|dir| parse_partition_subdir_name(dir));
                logs.extend(parts.map(|part| log(stream.clone(), part)));
            }
        }
        // They are sorted, because the directories are listed that way, and their names sort like those of the streams.
        Ok(logs)
    }

    /// The named streams that share one log, each with its messages. `None` if they do not. Creates nothing.
    ///
    /// The broker knows a stream by its messages, or by its directory if it has none. If the messages are encrypted, it takes
    /// the key to know which stream they belong to.
    ///
    /// # Errors
    /// An IO error, or if the broker would not open the shared log with this `at_rest` either.
    pub fn in_shared_log<F: Filesystem>(
        data: &F,
        at_rest: &AtRestCrypto,
    ) -> Result<Option<BTreeMap<StreamLog, LogRange>>, StorageError> {
        if !data.subdir_exists(SHARED_WAL_SUBDIR)? {
            return Ok(None);
        }
        let mut ranges = ranges_of_streams(data, at_rest)?;
        for (stream, _) in streams_in(data, STREAMS_SUBDIR)? {
            ranges.entry(stream).or_default();
        }
        let ranges = ranges.into_iter();
        let ranges = ranges.map(|(stream, range)| (StreamLog::Named(stream), range));
        Ok(Some(ranges.collect()))
    }

    /// The logs of `stream`, or only the one with the number `part`, each with its messages. Without `stream`, all that
    /// there are, in the order of [`StreamLog::all`]. Creates nothing.
    ///
    /// Unlike that, this also finds a stream that is only in a shared log. Only that takes the key, if there is one.
    ///
    /// # Errors
    /// An IO error from listing a directory, or as [`StreamLog::in_shared_log`]. An error in another log is in the place
    /// of its messages.
    pub fn with_ranges<F: Filesystem + Clone>(
        data: &F,
        at_rest: &AtRestCrypto,
        stream: Option<&str>,
        part: Option<u32>,
    ) -> Result<Vec<FoundLog>, StorageError> {
        let is_meant = |log: &StreamLog| {
            stream.map_or(true, |stream| log.stream() == stream)
                && (part.is_none() || log.part() == part)
        };
        // The default stream has a log of its own in any case.
        let shared = match stream {
            Some("") => None,
            _ => StreamLog::in_shared_log(data, at_rest)?,
        };
        let mut logs = StreamLog::all(data)?;
        logs.retain(|log| shared.is_none() || !matches!(log, StreamLog::Named(_)));
        let mut found = Vec::new();
        for log in logs.into_iter().filter(is_meant) {
            if let Some(dir) = log.dir(data)? {
                found.push((log, LogRange::read(dir)));
            }
        }
        let shared = shared.unwrap_or_default().into_iter();
        let shared = shared.filter(|(log, _)| is_meant(log));
        found.extend(shared.map(|(log, range)| (log, Ok(range))));
        Ok(found)
    }

    /// Its messages, for somebody who only looks at them. Changes nothing. Takes the key if they are encrypted.
    ///
    /// # Errors
    /// [`io::ErrorKind::NotFound`] if it has no directory, or as [`OfflineReader::open`]. If all named streams share one log, as
    /// [`StreamLog::in_shared_log`]. Such a stream does not have to be there. Then there are no messages.
    pub fn messages<F: Filesystem + Clone>(
        &self,
        data: &F,
        at_rest: &AtRestCrypto,
    ) -> Result<Messages<F>, StorageError> {
        if matches!(self, StreamLog::Named(_)) && data.subdir_exists(SHARED_WAL_SUBDIR)? {
            let (reader, stream) = StreamInLog::find(data, at_rest, self.stream())?;
            let shared = Some(stream);
            return Ok(Messages { reader, shared });
        }
        let dir = self.dir(data)?.ok_or(io::ErrorKind::NotFound);
        let dir = dir.map_err(io::Error::from)?;
        let reader = OfflineReader::open(dir)?.with_at_rest(at_rest.clone());
        let shared = None;
        Ok(Messages { reader, shared })
    }

    /// The name of its stream. Empty for the default stream.
    #[must_use]
    pub fn stream(&self) -> &str {
        match self {
            StreamLog::Default => "",
            StreamLog::Named(stream)
            | StreamLog::Partition(stream, _)
            | StreamLog::Level(stream, _) => stream,
        }
    }

    /// The number of the partition or of the priority level.
    #[must_use]
    pub fn part(&self) -> Option<u32> {
        match self {
            StreamLog::Default | StreamLog::Named(_) => None,
            StreamLog::Partition(_, part) | StreamLog::Level(_, part) => Some(*part),
        }
    }

    /// Its directory, or `None` if there is none. Creates nothing.
    ///
    /// # Errors
    /// An IO error from looking for a directory.
    pub fn dir<F: Filesystem + Clone>(&self, data: &F) -> io::Result<Option<F>> {
        let mut dir = data.clone();
        for name in self.path().split('/').filter(|name| !name.is_empty()) {
            if !dir.subdir_exists(name)? {
                return Ok(None);
            }
            dir = dir.subdir(name)?;
        }
        Ok(Some(dir))
    }

    /// The path to its directory, relative to the data directory. Empty for the default stream.
    #[must_use]
    pub fn path(&self) -> String {
        let parent = match self {
            StreamLog::Default => return String::new(),
            StreamLog::Named(_) => STREAMS_SUBDIR,
            StreamLog::Partition(..) => PARTITIONED_STREAMS_SUBDIR,
            StreamLog::Level(..) => PRIORITY_STREAMS_SUBDIR,
        };
        let stream = stream_subdir_name(self.stream());
        match self.part() {
            Some(part) => format!("{parent}/{stream}/{}", partition_subdir_name(part)),
            None => format!("{parent}/{stream}"),
        }
    }

    /// Its directory, which is created if there is none.
    pub(crate) fn dir_or_create<F: Filesystem + Clone>(&self, data: &F) -> io::Result<F> {
        create_dir(data, &self.path())
    }

    /// Deletes its directory, which must be there and be empty, and also that of its stream if this was the last
    /// partition or level.
    pub(crate) fn remove_dir<F: Filesystem + Clone>(&self, data: &F) -> io::Result<()> {
        let path = self.path();
        let mut parents = path.split('/');
        let (Some(kind), Some(stream)) = (parents.next(), parents.next()) else {
            return Ok(());
        };
        let streams = data.subdir(kind)?;
        if let Some(part) = parents.next() {
            let parts = streams.subdir(stream)?;
            parts.remove_subdir(part)?;
            parts.sync_dir()?;
            if !parts.list_subdirs()?.is_empty() {
                return Ok(());
            }
        }
        streams.remove_subdir(stream)?;
        streams.sync_dir()
    }

    #[cfg(test)]
    pub(crate) fn create_dir<F: Filesystem + Clone>(&self, data: &F) -> F {
        self.dir_or_create(data).unwrap()
    }
}

fn create_dir<F: Filesystem + Clone>(data: &F, path: &str) -> io::Result<F> {
    let mut names = path.split('/').filter(|name| !name.is_empty());
    names.try_fold(data.clone(), |dir, name| dir.subdir(name))
}

/// The names of the streams with a directory in `parent`, and these directories.
fn streams_in<F: Filesystem>(data: &F, parent: &str) -> io::Result<Vec<(String, F)>> {
    if !data.subdir_exists(parent)? {
        return Ok(Vec::new());
    }
    let parent = data.subdir(parent)?;
    let mut streams = Vec::new();
    for dir in parent.list_subdirs()? {
        if let Some(stream) = parse_stream_subdir_name(&dir) {
            streams.push((stream, parent.subdir(&dir)?));
        }
    }
    Ok(streams)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::InMemoryFs;
    use crate::io::RandomAccessFile;
    use crate::log::{Append, Log, LogConfig};
    use crate::naming::segment_file_name;
    use crate::shared_wal::SharedWal;
    use crate::streamset::StreamId;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::format::{RECORD_HEADER_LEN, RECORD_TRAILER_LEN, SEGMENT_HEADER_LEN};
    use ironbus_core::types::RecordFlags;

    const RECORD: Append<'static> = Append {
        timestamp_ms: 0,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: b"payload",
    };

    /// The range of a log that has had `records` messages from the start.
    fn first(records: u64) -> LogRange {
        LogRange {
            earliest_retained: 0,
            durable_head: records,
            records,
            has_loss: false,
        }
    }

    /// What is found, without the errors.
    fn found(
        data: &InMemoryFs,
        stream: Option<&str>,
        part: Option<u32>,
    ) -> Vec<(StreamLog, Option<LogRange>)> {
        let found = StreamLog::with_ranges(data, &AtRestCrypto::default(), stream, part).unwrap();
        let found = found.into_iter().map(|(log, range)| (log, range.ok()));
        found.collect()
    }

    /// Every log is found, in the directory that the broker uses, and nothing is created by looking for it.
    #[test]
    fn every_log_of_a_stream_is_found() {
        let data = InMemoryFs::new();
        assert_eq!(StreamLog::all(&data).unwrap(), [StreamLog::Default]);
        assert_eq!(data.list_subdirs().unwrap(), [""; 0]);

        let logs = [
            StreamLog::Default,
            StreamLog::Named("jobs".to_string()),
            StreamLog::Named("orders".to_string()),
            StreamLog::Partition("orders".to_string(), 0),
            StreamLog::Partition("orders".to_string(), 11),
            StreamLog::Level("alarms".to_string(), 2),
        ];
        let paths = [
            "",
            "streams/6a6f6273",
            "streams/6f7264657273",
            "pstreams/6f7264657273/p-00000000",
            "pstreams/6f7264657273/p-0000000b",
            "prstreams/616c61726d73/p-00000002",
        ];
        let others = ["streams/x", "pstreams/6f7264657273/x", "other"];
        for path in paths.iter().chain(&others) {
            let dir = create_dir(&data, path).unwrap();
            dir.create_new("file").unwrap();
        }
        assert_eq!(StreamLog::all(&data).unwrap(), logs);
        for (log, path) in logs.iter().zip(paths) {
            assert_eq!(log.path(), path);
            let dir = log.dir(&data).unwrap().unwrap();
            dir.create_new("found").unwrap();
            let dir = create_dir(&data, path).unwrap();
            assert!(dir.exists("found").unwrap(), "{path}");
        }
        let names: Vec<_> = logs.iter().map(|log| (log.stream(), log.part())).collect();
        let orders = [("orders", None), ("orders", Some(0)), ("orders", Some(11))];
        assert_eq!(names[..2], [("", None), ("jobs", None)]);
        assert_eq!(names[2..5], orders);
        assert_eq!(names[5], ("alarms", Some(2)));

        let absent = [
            StreamLog::Named("alarms".to_string()),
            StreamLog::Partition("jobs".to_string(), 0),
            StreamLog::Partition("orders".to_string(), 1),
            StreamLog::Level("orders".to_string(), 0),
        ];
        for log in absent {
            assert!(log.dir(&data).unwrap().is_none(), "{log:?}");
        }
        assert_eq!(StreamLog::all(&data).unwrap(), logs);
    }

    /// Every log tells which messages it has. One that cannot be read does not keep the others from telling.
    #[test]
    fn every_log_tells_its_messages() {
        let data = InMemoryFs::new();
        let orders = |part| StreamLog::Partition("orders".to_string(), part);
        let logs = [
            StreamLog::Default,
            StreamLog::Named("jobs".to_string()),
            orders(0),
            orders(1),
            StreamLog::Level("alarms".to_string(), 1),
        ];
        let mut expected = Vec::new();
        for (records, log) in (1..).zip(&logs) {
            let (dir, config) = (log.create_dir(&data), LogConfig::default());
            let mut opened = Log::open(dir, ManualClock::new(), config).unwrap();
            for _ in 0..records {
                opened.append(&RECORD).unwrap();
            }
            opened.sync().unwrap();
            expected.push((log.clone(), Some(first(records))));
        }
        assert_eq!(found(&data, None, None), expected);
        assert_eq!(found(&data, Some(""), None), expected[..1]);
        assert_eq!(found(&data, Some("orders"), None), expected[2..4]);
        assert_eq!(found(&data, Some("orders"), Some(1)), expected[3..4]);
        assert_eq!(found(&data, Some("alarms"), None), expected[4..]);
        for (stream, part) in [("orders", 2), ("jobs", 0), ("", 0)] {
            assert_eq!(found(&data, Some(stream), Some(part)), []);
        }
        assert_eq!(found(&data, Some("others"), None), []);

        // The last of its five messages is cut off.
        let dir = logs[4].create_dir(&data);
        let message = RECORD_HEADER_LEN + RECORD.payload.len() + RECORD_TRAILER_LEN;
        let end = SEGMENT_HEADER_LEN + 5 * message;
        let segment = dir.open(&segment_file_name(0)).unwrap();
        segment.set_len(end as u64 - 1).unwrap();
        expected[4].1 = Some(LogRange {
            has_loss: true,
            ..first(4)
        });
        assert_eq!(found(&data, Some("alarms"), None), expected[4..]);

        // The only segment has the name of another one now, so nobody knows what is missing.
        let dir = orders(0).create_dir(&data);
        let segment = dir.open(&segment_file_name(0)).unwrap().snapshot();
        let renamed = dir.create_new(&segment_file_name(1)).unwrap();
        renamed.write_all_at(&segment, 0).unwrap();
        dir.remove(&segment_file_name(0)).unwrap();
        expected[2].1 = None;
        assert_eq!(found(&data, None, None), expected);
        let mut logs =
            StreamLog::with_ranges(&data, &AtRestCrypto::default(), Some("orders"), Some(0))
                .unwrap();
        assert!(logs.remove(0).1.is_err_and(|error| error.is_damage()));
    }

    /// The offsets of all messages with their payloads, and at the end, why the others cannot be read.
    fn read(messages: &Messages<InMemoryFs>) -> (Vec<(u64, u8)>, Option<StorageError>) {
        let mut error = None;
        let mut read = Vec::new();
        for message in messages.iter() {
            assert!(error.is_none());
            match message {
                Ok(message) => read.push((message.offset.get(), message.payload[0])),
                Err(why) => error = Some(why),
            }
        }
        (read, error)
    }

    /// They have the same offsets as for a consumer, also if some before them are deleted or damaged.
    #[test]
    fn every_log_gives_its_messages() {
        let data = InMemoryFs::new();
        let at_rest = AtRestCrypto::default();
        let logs = [
            StreamLog::Default,
            StreamLog::Named("jobs".to_string()),
            StreamLog::Partition("orders".to_string(), 3),
            StreamLog::Level("alarms".to_string(), 1),
        ];
        for (n, log) in (0..).zip(&logs) {
            if *log != StreamLog::Default {
                let error = log.messages(&data, &at_rest).err();
                let is_missing = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
                assert!(matches!(error, Some(StorageError::Io(error)) if is_missing(&error)));
            }
            let (dir, clock) = (log.create_dir(&data), ManualClock::new());
            let config = LogConfig::new(256).unwrap();
            let mut opened = Log::open(dir.clone(), clock, config).unwrap();
            for number in n..n + 20 {
                let payload = &[number];
                opened.append(&Append { payload, ..RECORD }).unwrap();
            }
            opened.sync().unwrap();
            opened.reap_oldest_forced().unwrap().unwrap();
            let count = opened.earliest_offset().get();
            let expected: Vec<_> = (count..20)
                .zip(n + u8::try_from(count).unwrap()..)
                .collect();
            let messages = log.messages(&data, &at_rest).unwrap();
            let (numbers, error) = read(&messages);
            assert_eq!(numbers, expected);
            assert!(error.is_none() && messages.log().segment_ids().len() == 3);

            // The payload of the first one that is left is damaged.
            let file = dir.open(&segment_file_name(1)).unwrap();
            let first = (SEGMENT_HEADER_LEN + RECORD_HEADER_LEN) as u64;
            file.write_all_at(&[0xFF], first).unwrap();
            let messages = log.messages(&data, &at_rest).unwrap();
            assert_eq!(read(&messages).0, expected[1..]);
            assert_eq!(messages.log().damaged_records(), 1);

            // The next segment is deleted while somebody reads.
            dir.remove(&segment_file_name(2)).unwrap();
            let (numbers, error) = read(&messages);
            assert_eq!(numbers, expected[1..=numbers.len()]);
            assert!(!numbers.is_empty() && error.is_some());
        }
    }

    /// Without messages, a stream only has a directory. After a restore, one without groups and dead letters only has
    /// messages, because a backup leaves out empty directories.
    #[test]
    fn the_streams_in_a_shared_log_are_found() {
        let data = InMemoryFs::new();
        assert!(StreamLog::in_shared_log(&data, &AtRestCrypto::default())
            .unwrap()
            .is_none());
        let (clock, config) = (ManualClock::new(), LogConfig::default());
        Log::open(data.clone(), clock.clone(), config).unwrap();
        let (mut shared, _) = SharedWal::open(&data, clock, config).unwrap();
        let named = |stream: &str| StreamLog::Named(stream.to_string());
        for (stream, records) in [("jobs", 2), ("orders", 3)] {
            let id = StreamId::named(stream).unwrap();
            shared.declare(&id).unwrap();
            for _ in 0..records {
                shared.append_to(&id, &RECORD).unwrap();
            }
        }
        shared.sync().unwrap();
        for stream in ["idle", "orders"] {
            let dir = named(stream).create_dir(&data);
            dir.create_new("file").unwrap();
        }
        let expected = [
            (StreamLog::Default, Some(first(0))),
            (named("idle"), Some(first(0))),
            (named("jobs"), Some(first(2))),
            (named("orders"), Some(first(3))),
        ];
        assert_eq!(found(&data, None, None), expected);
        for (log, range) in &expected {
            let expected = [(log.clone(), *range)];
            assert_eq!(found(&data, Some(log.stream()), None), expected);
        }
        assert_eq!(found(&data, Some("others"), None), []);
        assert_eq!(found(&data, Some("orders"), Some(0)), []);
        assert!(named("jobs").dir(&data).unwrap().is_none());

        // The messages of the default stream are not in there.
        let dir = data.subdir(SHARED_WAL_SUBDIR).unwrap();
        let segment = dir.open(&segment_file_name(0)).unwrap();
        segment.write_all_at(&[b'?'; 80], 0).unwrap();
        let unreadable = StreamLog::with_ranges(&data, &AtRestCrypto::default(), None, None);
        assert!(unreadable.is_err_and(|error| error.is_damage()));
        assert_eq!(found(&data, Some(""), None), expected[..1]);
    }
}
