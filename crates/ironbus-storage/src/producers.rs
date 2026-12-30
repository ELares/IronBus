// SPDX-License-Identifier: MIT OR Apache-2.0
//! The producers of a log that number their messages, so that none of these is stored twice, also not after a crash.
//!
//! The last number of each producer is in memory ([`ProducerSeqRegistry`]). In the log, a numbered message says who has
//! published it, and as which of its messages ([`ironbus_core::producer_mark`]), so a start can find out the numbers from
//! there. But that would take long for a long log, and its oldest messages are deleted at some point. So the numbers are also
//! saved from time to time, and a start only looks at the messages behind those that the last save covers. They are saved
//!
//! - when the broker stops,
//! - after some segments,
//! - before messages are deleted that the last save does not cover.
//!
//! If nobody numbers messages, nothing is saved, and a start looks for nothing. If there will be no restart
//! ([`Filesystem::is_ephemeral`]), the numbers are only saved when the log is closed, because the broker can open it again.
//!
//! # The files
//!
//! There are two, `producers-0.ckpt` and `producers-1.ckpt`. They take turns, so if a save is interrupted, the one before it
//! is still there. Only the first save goes into both of them.
//!
//! | Bytes | What |
//! | --- | --- |
//! | 8 | which save it is, beginning with 1. The files with even and with odd ones have the names above |
//! | 4 | how long the next part is |
//! | any number | the numbers of all producers ([`SavedProducers::encode`]) |
//! | 4 | the CRC-32C of everything before it |
//!
//! Numbers are little-endian. A file can have more bytes behind these, from an earlier and longer save.
//!
//! Older versions of the broker had `producer-seq.ckpt` instead, and did not mark the messages. What this file says is taken
//! over, and with the next save it goes away.

use crate::checkpoint::{record_checkpoint_damage, CheckpointArtifact, ProducerSeqCheckpoint};
use crate::compaction::CompactionConfig;
use crate::fs::Filesystem;
use crate::io::RandomAccessFile;
use crate::log::{Housekeeping, Log, RetentionBounds, HOUSEKEEPING_PAUSE_NANOS};
use crate::segment::{StorageError, RECOVERY_WINDOW_BYTES};
use ironbus_core::clock::Clock;
use ironbus_core::crc::crc32c;
use ironbus_core::producer_mark::ProducerMark;
use ironbus_core::producer_seq::{
    decode_seq_snapshot, ProducerSeqRegistry, SeqConfig, SeqDecision,
};
use ironbus_core::producer_state::{SavedProducer, SavedProducers};
use ironbus_core::producer_table::ProducerTable;
use ironbus_core::types::Offset;
use std::io;
use std::ops::Range;

/// The files. Save number `n` goes into file `n % 2`.
const FILES: [&str; 2] = ["producers-0.ckpt", "producers-1.ckpt"];

/// The file of older versions.
const OLD_FILE: &str = "producer-seq.ckpt";

/// How many bytes there are in front of the numbers.
const HEAD_LEN: usize = 8 + 4;

/// The producers of a log that number their messages, and what is saved of them.
///
/// A log that keeps track of them has one of these ([`Log::track_producers`]). For a message with a number, the broker asks
/// [`Producers::check`] whether to store it. If so, it appends the message with its mark, and the log does the rest.
#[derive(Debug)]
pub struct Producers {
    registry: ProducerSeqRegistry,
    /// Goes up whenever a producer does something. So the registry knows who has been silent for the longest time.
    now: u64,
    /// Which save the last one was, or 0 if there was none. Then no message in the log has a number.
    saves: u64,
    /// The last save has the numbers of all messages before this offset.
    covered: Offset,
    /// How many bytes the last save has.
    saved_len: usize,
    /// Whether a start would find wrong numbers if a message with a number was stored before the next save.
    must_save: bool,
    /// Whether a crash can still take away the files as such.
    must_sync_dir: bool,
    /// The file with the last save if that is from before this start. If the broker was killed right after it had written it,
    /// the system may still have to put it on the disk.
    found: Option<&'static str>,
    has_old_file: bool,
    /// A save that can wait waits until then, because the last one has failed.
    resumes_at: u64,
}

impl Producers {
    /// Finds out the numbers of all producers that have published to this log ([`Log::track_producers`]).
    ///
    /// They are those that the log says. If it has lost the last messages of a producer, the broker expects the numbers of
    /// these again. If it cannot be said whether there were later messages of a producer, because their numbers were not
    /// saved before they were deleted, the producer is not known any more, so it can go on with any number.
    ///
    /// `is_active` says of the id of a producer whether anything can still come from it. The others are left out.
    ///
    /// # Errors
    /// [`StorageError`] if the files or the messages cannot be read. Damage is no error, unless the files must be whole
    /// ([`Filesystem::must_be_whole`]): the broker knows fewer producers then.
    pub(crate) fn recover<F: Filesystem, C: Clock>(
        log: &mut Log<F, C>,
        config: SeqConfig,
        is_active: impl Fn(&[u8]) -> bool,
    ) -> Result<Producers, StorageError> {
        let mut producers = Producers {
            registry: ProducerSeqRegistry::new(config),
            now: 0,
            saves: 0,
            covered: Offset::ZERO,
            saved_len: 0,
            must_save: true,
            must_sync_dir: true,
            found: None,
            has_old_file: false,
            resumes_at: 0,
        };
        let (saved, is_damaged) = read_files(log.filesystem())?;
        // With a save that can be used, nothing is lost: the messages say the rest.
        let is_usable =
            matches!(&saved, Content::Save(save) if log.is_whole_from(save.state.covered));
        if is_damaged && !is_usable && log.filesystem().must_be_whole() {
            let [first, second] = FILES;
            let location = log.filesystem().location();
            let text = format!("{first} or {second} in {location} is damaged");
            return Err(StorageError::not_whole(log.filesystem(), text));
        }
        let old = read_old_file(log.filesystem())?;
        producers.has_old_file = old.is_some();
        let end = log.flushed_offset();
        // From this offset on, the files say nothing, but the messages do.
        let mut covered = None;
        match saved {
            Content::Nothing if old.is_none() => return Ok(producers),
            Content::Nothing => {}
            Content::Save(save) if is_usable => {
                covered = Some(save.state.covered);
                producers.found = Some(file_of(save.number));
                producers.saves = save.number;
                producers.covered = save.state.covered;
                producers.saved_len = save.len;
                producers.must_save = save.state.covered > end || old.is_some();
                producers.restore(save.state.producers, Offset::ZERO..end, &is_active);
            }
            unusable => {
                let from = newest_messages(log);
                covered = Some(from);
                producers.saves = unusable.number();
                if unusable == Content::Damaged {
                    record_checkpoint_damage(CheckpointArtifact::ProducerSeq);
                }
                tracing::warn!(
                    log = log.filesystem().location(),
                    from = from.get(),
                    is_damaged = unusable == Content::Damaged,
                    "what is saved of the producers cannot be used, so the broker only recognises repeated messages of those \
                     that have published since then"
                );
            }
        }
        let covered_by_old = covered.unwrap_or(Offset::ZERO)..end;
        producers.restore(old.unwrap_or_default(), covered_by_old, &is_active);
        if let Some(covered) = covered {
            producers.read_marks(log, covered, &is_active)?;
        }
        if producers.must_save {
            producers.try_to_save(log);
        }
        Ok(producers)
    }

    /// How many producers are known.
    #[must_use]
    pub fn count(&self) -> usize {
        self.registry.producer_count()
    }

    /// Decides what to do with a message with this mark. `after` is the number of the one before it, if the message says so
    /// ([`ProducerSeqRegistry::check_after`]).
    pub fn check(&mut self, mark: &ProducerMark<'_>, after: Option<u64>) -> SeqDecision {
        let now = self.tick();
        self.registry
            .check_after(mark.producer_id, mark.epoch, mark.seq, after, now)
    }

    /// The epoch of a producer, and where its last message is, if it has one with this epoch.
    #[must_use]
    pub fn last_message_of(&self, producer_id: &[u8]) -> Option<(u64, Offset)> {
        let (epoch, last, offset) = self.registry.high_water(producer_id)?;
        last.map(|_| (epoch, offset))
    }

    /// Makes sure that a start looks for the number of the message that is stored next. This has something to do for the
    /// first message with a number, and if the files do not fit the log.
    ///
    /// # Errors
    /// [`StorageError`] if that is not possible. The message must be refused then.
    pub(crate) fn prepare<F: Filesystem, C: Clock>(
        &mut self,
        log: &mut Log<F, C>,
    ) -> Result<(), StorageError> {
        self.keep_found(log.filesystem());
        if self.must_save {
            self.save(log)
        } else {
            Ok(())
        }
    }

    /// Says that the message with this mark is stored at `offset`.
    pub(crate) fn record(&mut self, mark: &ProducerMark<'_>, offset: Offset) {
        let now = self.tick();
        self.registry
            .record(mark.producer_id, mark.epoch, mark.seq, offset, now);
    }

    /// Forgets a producer from which nothing will come any more.
    pub fn forget(&mut self, producer_id: &[u8]) {
        self.registry.forget(producer_id);
    }

    /// Does the housekeeping of the log ([`Log::housekeep`]), and saves the numbers if that is due.
    ///
    /// No message goes before the broker has at least tried to save its number. But if that fails, the log does not get
    /// longer than it may.
    pub(crate) fn housekeep<F: Filesystem, C: Clock>(
        &mut self,
        log: &mut Log<F, C>,
        bounds: RetentionBounds,
        protect_below_offset: u64,
        compaction: Option<&CompactionConfig>,
    ) -> Housekeeping {
        let all = Offset::new(u64::MAX);
        if self.saves == 0 || log.filesystem().is_ephemeral() {
            return log.housekeep_messages(bounds, protect_below_offset, compaction, all);
        }
        self.keep_found(log.filesystem());
        // This only deletes what is covered. But it can finish a segment that is in the way and has to go, too.
        let covered = self.covered.get();
        let protected = protect_below_offset.min(covered);
        let mut done = log.housekeep_messages(bounds, protected, None, all);
        let is_too_far = log.retention_end(bounds, protect_below_offset) > Some(covered);
        let is_waited_for = self.covered < log.active_start()
            && compaction.is_some_and(|compaction| log.next_pass(compaction, all).is_some());
        if self.must_save || is_too_far || is_waited_for || self.is_due(log) {
            self.try_to_save(log);
        }
        // Compaction may only drop messages whose numbers are saved.
        let more = log.housekeep_messages(bounds, protect_below_offset, compaction, self.covered);
        done.reaped.segments_reaped += more.reaped.segments_reaped;
        done.reaped.bytes_reaped += more.reaped.bytes_reaped;
        done.failed = done.failed.or(more.failed);
        done.is_busy = more.is_busy;
        done
    }

    /// Saves the numbers of the oldest segment if they are not, because it goes now ([`Log::drop_oldest`]).
    pub(crate) fn before_drop<F: Filesystem, C: Clock>(&mut self, log: &mut Log<F, C>) {
        self.keep_found(log.filesystem());
        let is_ephemeral = log.filesystem().is_ephemeral();
        if self.saves > 0 && !is_ephemeral && log.second_start() > self.covered {
            self.try_to_save(log);
        }
    }

    /// Saves what is new since the last save, so that the next start finds everything in the files.
    ///
    /// # Errors
    /// [`StorageError`] if that fails. The next start gets the numbers from the log then.
    pub(crate) fn finish<F: Filesystem, C: Clock>(
        &mut self,
        log: &mut Log<F, C>,
    ) -> Result<(), StorageError> {
        let is_saved = !self.must_save && self.covered >= log.next_offset();
        if self.saves == 0 || is_saved {
            return Ok(());
        }
        self.save(log)
    }

    /// Whether the next start would have to look at much more than what a save takes.
    fn is_due<F: Filesystem, C: Clock>(&self, log: &Log<F, C>) -> bool {
        let saved_len = u64::try_from(self.saved_len).unwrap_or(u64::MAX);
        log.finished_bytes_beyond(self.covered) >= saved_len.saturating_mul(4)
    }

    /// Saves the numbers, unless that has just failed. A failure is no reason to refuse anything: only if the broker crashes
    /// before the next save, it can happen that it does not know some of the producers any more.
    fn try_to_save<F: Filesystem, C: Clock>(&mut self, log: &mut Log<F, C>) {
        let now = log.now_monotonic();
        if now < self.resumes_at {
            return;
        }
        if let Err(e) = self.save(log) {
            self.resumes_at = now.saturating_add(HOUSEKEEPING_PAUSE_NANOS);
            tracing::warn!(
                log = log.filesystem().location(),
                error = %e,
                "the numbers of the producers could not be saved; until that works, a crash can lead to messages that are \
                 stored twice"
            );
        }
    }

    /// Makes sure that a power loss does not take away the save that this start has found. This has to be done before
    ///
    /// - the next message with a number: without any save, a start does not look for it,
    /// - messages are deleted that the save covers, and before it is replaced: their numbers are nowhere else then.
    ///
    /// It is not done at the start itself, because a broker can have many logs.
    fn keep_found<F: Filesystem>(&mut self, fs: &F) {
        if let Some(name) = self.found.take() {
            let synced = fs.open(name).and_then(|file| file.sync_all());
            if synced.and_then(|()| fs.sync_dir()).is_ok() {
                self.must_sync_dir = false;
            } else {
                // It counts as if it was not there. The next one takes its place, and not that of the save before it, which
                // is on the disk.
                self.saves = self.saves.saturating_sub(1);
                self.covered = Offset::ZERO;
                self.must_save = true;
            }
        }
    }

    fn save<F: Filesystem, C: Clock>(&mut self, log: &mut Log<F, C>) -> Result<(), StorageError> {
        self.keep_found(log.filesystem());
        let producers = self.registry.saved();
        let last_offsets = producers.iter().filter_map(|p| p.last).map(|(_, o)| o);
        // If a power loss took a message, but not its number, the producer could not send it again.
        if last_offsets.max() >= Some(log.synced_offset()) {
            log.sync()?;
        }
        let covered = log.synced_offset();
        let bytes = SavedProducers { covered, producers }.encode();
        // If only one file is damaged, that was a crash. This is also true for the first save if it goes into both.
        let files = if self.saves == 0 { FILES.len() } else { 1 };
        for _ in 0..files {
            self.write(log.filesystem(), &bytes)?;
        }
        self.covered = covered;
        self.saved_len = bytes.len();
        self.must_save = false;
        if self.has_old_file {
            // If it is still there after a crash, that does no harm: what it says is older than the save.
            self.has_old_file = log.filesystem().remove(OLD_FILE).is_err();
        }
        Ok(())
    }

    /// Writes the next save into the file whose turn it is.
    fn write<F: Filesystem>(&mut self, fs: &F, producers: &[u8]) -> Result<(), StorageError> {
        let number = self.saves.saturating_add(1);
        let name = file_of(number);
        let file = match fs.open(name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.must_sync_dir = true;
                fs.create_new(name)?
            }
            file => file?,
        };
        file.write_all_at(&encode(number, producers), 0)?;
        file.sync_all()?;
        if self.must_sync_dir {
            fs.sync_dir()?;
            self.must_sync_dir = false;
        }
        self.saves = number;
        Ok(())
    }

    /// Takes the numbers of messages with offsets in `range` from a file.
    fn restore(
        &mut self,
        producers: Vec<SavedProducer>,
        range: Range<Offset>,
        is_active: impl Fn(&[u8]) -> bool,
    ) {
        for producer in producers {
            let is_known = producer
                .last
                .map_or(true, |(_, offset)| range.contains(&offset));
            if is_known && is_active(&producer.producer_id) {
                let now = self.tick();
                self.registry
                    .restore(&producer.producer_id, producer.epoch, producer.last, now);
            }
        }
    }

    /// Takes the numbers of the messages from `next` on from the log.
    fn read_marks<F: Filesystem, C: Clock>(
        &mut self,
        log: &Log<F, C>,
        mut next: Offset,
        is_active: impl Fn(&[u8]) -> bool,
    ) -> Result<(), StorageError> {
        while next < log.flushed_offset() {
            let window = Some(RECOVERY_WINDOW_BYTES);
            let records = match log.read_range(next, usize::MAX, window) {
                Err(StorageError::Damaged(range)) => {
                    next = Offset::new(range.to.max(next.get() + 1));
                    continue;
                }
                records => records?,
            };
            for record in &records {
                let mark = ProducerMark::decode(&record.producer);
                if let Some(mark) = mark.filter(|mark| is_active(mark.producer_id)) {
                    let last = Some((mark.seq, record.offset));
                    let now = self.tick();
                    self.registry
                        .restore(mark.producer_id, mark.epoch, last, now);
                }
            }
            let Some(last) = records.last() else {
                break;
            };
            next = Offset::new(last.offset.get() + 1);
        }
        Ok(())
    }

    fn tick(&mut self) -> u64 {
        self.now += 1;
        self.now
    }
}

impl ProducerTable for Producers {
    fn producer_count(&self) -> usize {
        self.count()
    }

    fn keep_newest(&mut self, count: usize) {
        self.registry.keep_newest(count);
    }
}

/// The file for this save.
fn file_of(number: u64) -> &'static str {
    FILES[usize::from(number % 2 == 1)]
}

/// Where the newest segment with messages begins. If there is nothing that a save covers, this is as far as a start looks back.
fn newest_messages<F: Filesystem, C: Clock>(log: &Log<F, C>) -> Offset {
    match log.flushed_offset().get().checked_sub(1) {
        Some(last) => log.segment_start(Offset::new(last)),
        None => Offset::ZERO,
    }
}

/// A save as it is in a file.
#[derive(Debug, PartialEq, Eq)]
struct Save {
    number: u64,
    state: SavedProducers,
    /// How many bytes `state` has there.
    len: usize,
}

/// What a file has, or both together.
#[derive(Debug, PartialEq, Eq)]
enum Content {
    /// There was no save yet.
    Nothing,
    Save(Save),
    Damaged,
}

impl Content {
    /// Which save the last one was. If that cannot be read any more, only that there was one.
    fn number(&self) -> u64 {
        match self {
            Content::Nothing => 0,
            Content::Save(save) => save.number,
            Content::Damaged => 1,
        }
    }
}

/// The bytes for a save.
fn encode(number: u64, producers: &[u8]) -> Vec<u8> {
    let len = u32::try_from(producers.len()).unwrap_or(u32::MAX);
    let mut bytes = Vec::with_capacity(HEAD_LEN + producers.len() + 4);
    bytes.extend_from_slice(&number.to_le_bytes());
    bytes.extend_from_slice(&len.to_le_bytes());
    bytes.extend_from_slice(producers);
    bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
    bytes
}

/// Reads both files. The later save counts. Also says whether one of them is damaged.
fn read_files<F: Filesystem>(fs: &F) -> Result<(Content, bool), StorageError> {
    let (first, second) = (read_file(fs, FILES[0])?, read_file(fs, FILES[1])?);
    let is_damaged = [&first, &second].contains(&&Content::Damaged);
    let content = match (first, second) {
        (Content::Save(first), Content::Save(second)) => {
            let is_first = first.number > second.number;
            Content::Save(if is_first { first } else { second })
        }
        (Content::Save(save), _) | (_, Content::Save(save)) => Content::Save(save),
        (Content::Damaged, Content::Damaged) => Content::Damaged,
        // The first save was interrupted.
        _ => Content::Nothing,
    };
    Ok((content, is_damaged))
}

/// Reads what [`encode`] has made.
fn read_file<F: Filesystem>(fs: &F, name: &str) -> Result<Content, StorageError> {
    let file = match fs.open(name) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Content::Nothing),
        file => file?,
    };
    let file_len = file.len()?;
    if file_len < HEAD_LEN as u64 {
        return Ok(Content::Nothing);
    }
    let (mut number, mut len) = ([0; 8], [0; 4]);
    file.read_exact_at(&mut number, 0)?;
    file.read_exact_at(&mut len, 8)?;
    let number = u64::from_le_bytes(number);
    if number == 0 {
        return Ok(Content::Nothing);
    }
    // This length is not checked yet. But the file must have that much, so not much memory is taken for nothing.
    let len = u32::from_le_bytes(len);
    let end = HEAD_LEN as u64 + u64::from(len) + 4;
    let (Ok(end), true) = (usize::try_from(end), end <= file_len) else {
        return Ok(Content::Damaged);
    };
    let mut bytes = vec![0; end];
    file.read_exact_at(&mut bytes, 0)?;
    Ok(decode(number, &bytes).map_or(Content::Damaged, Content::Save))
}

/// The save in the bytes that [`encode`] has made, with nothing behind them.
fn decode(number: u64, bytes: &[u8]) -> Option<Save> {
    let (checked, checksum) = bytes.split_last_chunk()?;
    let producers = checked.get(HEAD_LEN..)?;
    if crc32c(checked) != u32::from_le_bytes(*checksum) {
        return None;
    }
    Some(Save {
        number,
        state: SavedProducers::decode(producers).ok()?,
        len: producers.len(),
    })
}

/// Reads the file of older versions, if there is one.
fn read_old_file<F: Filesystem>(fs: &F) -> Result<Option<Vec<SavedProducer>>, StorageError> {
    if !fs.exists(OLD_FILE)? {
        return Ok(None);
    }
    let (_, recovered) = ProducerSeqCheckpoint::open_in(fs, OLD_FILE)?;
    if recovered.is_damaged() {
        record_checkpoint_damage(CheckpointArtifact::ProducerSeq);
        tracing::warn!(
            log = fs.location(),
            "{OLD_FILE} is damaged, so the broker does not know the producers from before the update"
        );
    }
    let producers = decode_seq_snapshot(&recovered.into_option().unwrap_or_default());
    let producers = producers.unwrap_or_default().into_iter();
    let producers = producers.map(|(producer_id, epoch, seq, offset)| SavedProducer {
        producer_id,
        epoch,
        last: Some((seq, offset)),
    });
    Ok(Some(producers.collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::checkpoint_damaged_total;
    use crate::compaction::CompactionMode;
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::log::{track_producers, Append, LogConfig};
    use crate::naming::segment_file_name;
    use crate::sim::SplitMix64;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::codec::BodyChecksums;
    use ironbus_core::producer_seq::encode_seq_snapshot;
    use ironbus_core::types::RecordFlags;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// The epoch of each producer, and the number and the offset of its last message.
    type Numbers = BTreeMap<Vec<u8>, (u64, Option<(u64, Offset)>)>;

    /// Whose message is at which offset, and its epoch and its number.
    type Published = BTreeMap<Offset, (Vec<u8>, u64, u64)>;

    const KEEP_ALL: RetentionBounds = RetentionBounds {
        max_bytes: 0,
        max_age_ms: 0,
        max_messages: 0,
    };

    fn keep(max_bytes: u64) -> RetentionBounds {
        RetentionBounds {
            max_bytes,
            ..KEEP_ALL
        }
    }

    fn config() -> LogConfig {
        LogConfig {
            max_segment_bytes: 400,
            ..LogConfig::default()
        }
    }

    fn mark(producer_id: &str, epoch: u64, seq: u64) -> ProducerMark<'_> {
        ProducerMark {
            producer_id: producer_id.as_bytes(),
            epoch,
            seq,
        }
    }

    fn message<'a>(key: &'a [u8], headers: &'a [u8], payload: &'a [u8]) -> Append<'a> {
        Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key,
            headers,
            payload,
        }
    }

    /// What an engine does with numbered messages.
    struct Broker<F: Filesystem> {
        log: Log<F, Arc<ManualClock>>,
        clock: Arc<ManualClock>,
        published: Published,
    }

    impl<F: Filesystem> Broker<F> {
        fn start(disk: F) -> Broker<F> {
            Broker::start_with(disk, config(), Published::new())
        }

        fn start_with(disk: F, config: LogConfig, mut published: Published) -> Broker<F> {
            let clock = Arc::new(ManualClock::new());
            let mut log = Log::open(disk, Arc::clone(&clock), config).unwrap();
            log.track_producers(SeqConfig::default(), |_| true).unwrap();
            published.split_off(&log.flushed_offset());
            Broker {
                log,
                clock,
                published,
            }
        }

        fn producers(&self) -> &Producers {
            self.log.producers().unwrap()
        }

        fn check(&mut self, mark: &ProducerMark<'_>) -> SeqDecision {
            self.log.producers_mut().unwrap().check(mark, None)
        }

        /// Stores a numbered message.
        fn publish(&mut self, id: &str, epoch: u64, seq: u64) -> Result<Offset, StorageError> {
            self.publish_with(id, epoch, seq, b"", b"payload")
        }

        fn publish_with(
            &mut self,
            id: &str,
            epoch: u64,
            seq: u64,
            key: &[u8],
            payload: &[u8],
        ) -> Result<Offset, StorageError> {
            let mark = mark(id, epoch, seq);
            assert_eq!(self.check(&mark), SeqDecision::Fresh, "{mark:?}");
            let checksums = BodyChecksums::compute(key, b"headers", payload);
            let headers = mark.behind(b"headers", checksums);
            let message = Append {
                flags: RecordFlags::HAS_PRODUCER,
                ..message(key, &headers, payload)
            };
            // It can be in the log after a crash even if this fails.
            let tried = (id.as_bytes().to_vec(), epoch, seq);
            self.published.insert(self.log.next_offset(), tried);
            self.append(&message)
        }

        /// Stores a message without a number.
        fn publish_plain(&mut self, key: &[u8], payload: &[u8]) -> Result<Offset, StorageError> {
            self.published.remove(&self.log.next_offset());
            self.append(&message(key, b"", payload))
        }

        /// Makes room as long as there is none, as with `drop-oldest`.
        fn append(&mut self, message: &Append<'_>) -> Result<Offset, StorageError> {
            loop {
                match self.log.append(message) {
                    Err(e) if e.is_at_capacity() => {
                        self.log.drop_oldest(message)?.ok_or(e)?;
                    }
                    result => return result,
                }
            }
        }

        fn housekeep(&mut self, bounds: RetentionBounds) -> Housekeeping {
            let compaction = CompactionConfig::default();
            self.log.housekeep(bounds, u64::MAX, &compaction)
        }

        /// Whether the housekeeping has compacted anything. As in a broker, that takes many calls.
        fn compact(&mut self) -> bool {
            let segments = self.log.segment_count();
            let compaction = CompactionConfig {
                mode: CompactionMode::InSteps,
                ..CompactionConfig::enabled()
            };
            for _ in 0..50 {
                let done = self.log.housekeep(KEEP_ALL, 0, &compaction);
                assert!(done.failed.is_none());
                if !done.is_busy {
                    return self.log.segment_count() < segments;
                }
            }
            panic!("the compaction does not come to an end");
        }

        /// Fills the newest segment with messages that have this key and no number.
        fn fill_segment(&mut self, key: &[u8]) {
            for _ in 0..20 {
                if self.log.active_segment_at_or_over_cap().unwrap() {
                    return;
                }
                self.publish_plain(key, b"payload").unwrap();
            }
            panic!("the segment does not get full");
        }

        /// Saves so many numbers that the next save takes a while.
        fn save_many(&mut self) {
            for number in 0..30 {
                self.publish(&format!("{number:0>100}"), 1, 0).unwrap();
            }
            self.log.save_producers().unwrap();
        }

        fn numbers(&self) -> Numbers {
            let saved = self.producers().registry.saved().into_iter();
            saved.map(|p| (p.producer_id, (p.epoch, p.last))).collect()
        }

        /// What the messages say that the log has or had.
        fn expected(&self) -> Numbers {
            let published = self.published.iter();
            published
                .map(|(offset, (id, epoch, seq))| (id.clone(), (*epoch, Some((*seq, *offset)))))
                .collect()
        }
    }

    impl Broker<InMemoryFs> {
        /// Ends the process without a warning, and starts it again.
        fn crash(self) -> Broker<InMemoryFs> {
            Broker::start_with(self.log.into_filesystem(), config(), self.published)
        }

        fn restart(mut self) -> Broker<InMemoryFs> {
            self.log.save_producers().unwrap();
            self.crash()
        }
    }

    /// Starts the broker while the disk does not let it save anything.
    fn start_without_a_save(disk: InMemoryFs, published: Published) -> Broker<FaultFs<InMemoryFs>> {
        let (disk, control) = FaultFs::new(disk);
        let clock = Arc::new(ManualClock::new());
        let mut log = Log::open(disk, Arc::clone(&clock), config()).unwrap();
        control.fail_change_on(1);
        log.track_producers(SeqConfig::default(), |_| true).unwrap();
        assert!(!control.is_failure_pending());
        Broker {
            log,
            clock,
            published,
        }
    }

    fn files(disk: &InMemoryFs) -> Vec<String> {
        let mut files = disk.list().unwrap();
        files.retain(|name| name.contains("producer"));
        files
    }

    fn duplicate(offset: Offset) -> SeqDecision {
        SeqDecision::Duplicate { offset }
    }

    #[test]
    fn a_crash_takes_no_number_away() {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("a", 1, 7).unwrap();
        broker.publish_plain(b"", b"from somebody else").unwrap();
        let b = broker.publish("b", 3, 0).unwrap();
        let a = broker.publish("a", 1, 8).unwrap();
        broker.log.sync().unwrap();
        for _ in 0..3 {
            broker = broker.crash();
            assert_eq!(broker.numbers(), broker.expected());
            assert_eq!(broker.producers().count(), 2);
            assert_eq!(broker.check(&mark("a", 1, 8)), duplicate(a));
            assert_eq!(broker.check(&mark("a", 1, 7)), duplicate(a));
            assert_eq!(broker.check(&mark("b", 3, 0)), duplicate(b));
            let expected = SeqDecision::OutOfOrder { expected: 9 };
            assert_eq!(broker.check(&mark("a", 1, 10)), expected);
            let fenced = SeqDecision::Fenced { current_epoch: 3 };
            assert_eq!(broker.check(&mark("b", 2, 9)), fenced);
        }
        broker.publish("a", 1, 9).unwrap();
        broker.publish("b", 3, 1).unwrap();
    }

    #[test]
    fn nothing_is_saved_if_nobody_numbers_messages() {
        let (disk, control) = FaultFs::new(InMemoryFs::new());
        let mut broker = Broker::start(disk);
        for _ in 0..100 {
            broker.publish_plain(b"", &[0; 100]).unwrap();
            broker.housekeep(keep(4_000));
        }
        assert_eq!(broker.producers().count(), 0);
        broker.log.save_producers().unwrap();
        assert_eq!(files(broker.log.filesystem().inner()), [""; 0]);

        let read = control.read_bytes();
        let known = broker.log.track_producers(SeqConfig::default(), |_| true);
        known.unwrap();
        assert_eq!(broker.producers().count(), 0);
        assert_eq!(control.read_bytes(), read);
    }

    /// The numbers of 1 MB of messages are there after a look at a few segments, or at nothing but the files after a stop.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_start_does_not_look_at_the_whole_log() {
        let config = LogConfig {
            max_segment_bytes: 16 * 1024,
            ..LogConfig::default()
        };
        let read_at_start = |disk: InMemoryFs| {
            let (disk, control) = FaultFs::new(disk);
            let mut log = Log::open(disk, ManualClock::new(), config).unwrap();
            let before = control.read_bytes();
            log.track_producers(SeqConfig::default(), |_| true).unwrap();
            assert_eq!(log.producers().unwrap().count(), 3);
            control.read_bytes() - before
        };
        let mut broker = Broker::start_with(InMemoryFs::new(), config, Published::new());
        broker.publish("silent", 1, 1).unwrap();
        for seq in 0..500 {
            broker.publish_with("a", 1, seq, b"", &[1; 1000]).unwrap();
            broker.publish_with("b", 1, seq, b"", &[1; 1000]).unwrap();
            broker.housekeep(KEEP_ALL);
        }
        broker.log.sync().unwrap();
        let segments = 5 * config.max_segment_bytes;
        let disk = broker.log.into_filesystem();
        let after_a_crash = read_at_start(disk.clone());
        assert!(after_a_crash < segments, "{after_a_crash}");
        let mut broker = Broker::start_with(disk, config, Published::new());
        broker.publish("a", 1, 500).unwrap();
        broker.log.save_producers().unwrap();
        let after_a_stop = read_at_start(broker.log.into_filesystem());
        assert!(after_a_stop < 1000, "{after_a_stop}");
    }

    /// Before the messages go, their numbers are saved, whoever deletes them.
    #[test]
    fn deleted_messages_still_count() {
        type Delete = fn(&mut Broker<InMemoryFs>);
        let ways: [(&str, Delete); 2] = [
            ("retention", |broker| {
                let done = broker.housekeep(keep(1));
                assert!(done.failed.is_none());
            }),
            ("drop-oldest", |broker| loop {
                let next = message(b"", b"", b"next");
                if broker.log.drop_oldest(&next).unwrap().is_none() {
                    break;
                }
            }),
        ];
        for (name, delete) in ways {
            let mut broker = Broker::start(InMemoryFs::new());
            broker.save_many();
            for seq in 0..5 {
                broker.publish("silent", 1, seq).unwrap();
            }
            for _ in 0..20 {
                broker.publish_plain(b"", &[0; 100]).unwrap();
            }
            assert!(!broker.producers().is_due(&broker.log));
            delete(&mut broker);
            let silent = *broker.published.last_key_value().unwrap().0;
            assert!(broker.log.earliest_offset() > silent, "{name}");
            let broker = broker.crash();
            assert_eq!(broker.numbers(), broker.expected(), "{name}");
        }
    }

    #[test]
    fn everything_that_is_deleted_counts() {
        for has_failure in [false, true] {
            let (disk, control) = FaultFs::new(InMemoryFs::new());
            let mut broker = Broker::start(disk);
            let has = |log: &Log<_, _>| (log.segment_count(), log.durable_record_bytes());
            for seq in 0..40 {
                broker.publish("a", 1, seq).unwrap();
                if seq == 19 {
                    broker.log.save_producers().unwrap();
                }
            }
            broker.log.sync().unwrap();
            let before = has(&broker.log);
            // The first five segments are covered by the save, so they go first.
            control.fail_remove_on(if has_failure { 6 } else { 0 });
            let done = broker.housekeep(keep(1));
            assert_eq!(done.failed.is_some(), has_failure);
            let after = has(&broker.log);
            let deleted = before.0 - after.0;
            assert_eq!(deleted, if has_failure { 5 } else { 9 });
            assert_eq!(done.reaped.segments_reaped, deleted as u64);
            assert_eq!(done.reaped.bytes_reaped, before.1 - after.1);
        }
    }

    /// The more there is to save, the less often that happens.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn saves_take_a_quarter_of_what_the_messages_take() {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.save_many();
        let (saves, bytes) = (broker.producers().saves, broker.log.durable_record_bytes());
        for seq in 0..400 {
            broker.publish_with("a", 1, seq, b"", &[0; 200]).unwrap();
            broker.log.sync().unwrap();
            broker.housekeep(KEEP_ALL);
        }
        let saves = broker.producers().saves - saves;
        let bytes = broker.log.durable_record_bytes() - bytes;
        let expected = bytes / (4 * broker.producers().saved_len as u64);
        assert!(expected > 5);
        assert!(saves.abs_diff(expected) <= 1, "{saves}, not {expected}");
    }

    #[test]
    fn a_stop_only_saves_what_is_new() {
        let (disk, control) = FaultFs::new(InMemoryFs::new());
        let mut broker = Broker::start(disk);
        broker.publish("a", 1, 0).unwrap();
        broker.log.save_producers().unwrap();
        let changes = control.change_count();
        broker.log.save_producers().unwrap();
        assert_eq!(control.change_count(), changes);
        // A power loss can take the next message, and then another one can get its place.
        broker.publish_plain(b"", b"not synced").unwrap();
        broker.log.save_producers().unwrap();
        assert_eq!(broker.producers().covered, Offset::new(1));
    }

    /// Compaction drops messages, so their numbers are saved before that. If this fails, it only drops those whose numbers were
    /// saved before.
    #[test]
    fn a_compaction_takes_no_number_away() {
        for can_save in [false, true] {
            let inner = InMemoryFs::new();
            let (disk, control) = FaultFs::new(inner.clone());
            let mut broker = Broker::start(disk);
            // With such an id, a save is not due after a single segment.
            let id = "a".repeat(200);
            for seq in 0..4 {
                broker.publish_with(&id, 1, seq, b"key", b"").unwrap();
            }
            broker.log.seal_active_segment().unwrap();
            broker.log.save_producers().unwrap();
            broker.publish_with(&id, 1, 4, b"key", b"").unwrap();
            broker.fill_segment(b"key");
            broker.log.seal_active_segment().unwrap();

            let (saves, messages) = (broker.producers().saves, broker.log.durable_record_count());
            if !can_save {
                control.fail_change_on(1);
            }
            broker.compact();
            assert!(!control.is_failure_pending());
            assert_eq!(broker.producers().saves > saves, can_save);
            let dropped = messages - broker.log.durable_record_count();
            assert_eq!(dropped, if can_save { messages - 1 } else { 3 });
            let broker = Broker::start_with(inner, config(), broker.published);
            assert_eq!(broker.numbers(), broker.expected(), "{can_save}");
        }
    }

    /// If the last save cannot be read, what is left can be from before a compaction. Then it cannot be said any more whether
    /// a producer has published more than that.
    #[test]
    fn nothing_from_before_a_compaction_counts() {
        for damaged in [1, 2] {
            let mut broker = Broker::start(InMemoryFs::new());
            // Without a key, this message stays.
            broker.publish("a", 1, 3).unwrap();
            broker.log.save_producers().unwrap();
            broker.publish_with("a", 1, 4, b"key", b"").unwrap();
            for _ in 0..2 {
                broker.fill_segment(b"key");
                broker.log.seal_active_segment().unwrap();
            }
            broker.log.save_producers().unwrap();
            assert!(broker.compact());
            assert_eq!(broker.log.read_from(Offset::ZERO, 9).unwrap().len(), 2);
            let last = usize::from(broker.producers().saves % 2 == 1);
            for name in [FILES[last], FILES[1 - last]].iter().take(damaged) {
                flip(broker.log.filesystem(), name);
            }
            let mut broker = broker.crash();
            assert_eq!(broker.numbers(), Numbers::new(), "{damaged}");
            broker.publish("a", 1, 5).unwrap();
        }
    }

    /// Publishes numbered messages, and deletes some of them.
    fn run(broker: &mut Broker<FaultFs<InMemoryFs>>) -> Result<(), StorageError> {
        broker.publish_plain(b"", b"without a number")?;
        broker.log.sync()?;
        broker.publish("silent", 1, 0)?;
        for seq in 0..12 {
            broker.publish("a", 1 + seq / 8, seq)?;
            broker.log.sync()?;
            broker.publish_plain(b"", &[0; 150])?;
            broker.publish("b", 1, seq)?;
            broker.log.sync()?;
            let done = broker.housekeep(keep(500 * (seq % 3)));
            done.failed.map_or(Ok(()), |(_, e)| Err(e))?;
        }
        broker.log.save_producers()
    }

    /// The broker is killed after each change to the disk, or it loses power there.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_crash_at_any_moment_takes_no_number_away() {
        let power_losses = [None, Some(0), Some(u64::MAX), Some(0x5555), Some(0xaaaa)];
        for power_loss in power_losses {
            let mut is_done = false;
            for changes in 0..300 {
                let (disk, control) = FaultFs::new(InMemoryFs::new());
                let mut broker = Broker::start(disk);
                control.stop_after(control.change_count() + changes);
                is_done = run(&mut broker).is_ok();
                let disk = broker.log.into_filesystem().into_inner();
                if let Some(written) = power_loss {
                    disk.simulate_power_loss_with(written);
                }
                let broker = Broker::start_with(disk, config(), broker.published);
                let (mut numbers, expected) = (broker.numbers(), broker.expected());
                // The first save comes before the first message, so it can have a producer without one.
                numbers.retain(|_, (_, last)| last.is_some());
                assert_eq!(numbers, expected, "{changes}, {power_loss:?}");
                if is_done {
                    break;
                }
            }
            assert!(is_done);
        }
    }

    /// Several logs are read at the same time, and forget producers at the same time if there are too many.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_start_with_many_logs_does_not_take_over_too_many_producers() {
        let mut logs: Vec<_> = (0..60_u8)
            .map(|log| {
                let mut broker = Broker::start(InMemoryFs::new());
                // Every sixth has only a few.
                for id in 0..if log % 6 == 0 { 3 } else { 40 } {
                    broker.publish(&format!("{id}"), 1, 0).unwrap();
                }
                broker.log.sync().unwrap();
                broker.restart().log
            })
            .collect();
        for limit in [usize::MAX, 1_000, 200, 60, 10] {
            let results = track_producers(
                logs.iter_mut().collect(),
                SeqConfig { max_producers: 30 },
                limit,
                |_| true,
            );
            assert!(results.iter().all(Result::is_ok));
            let counts: Vec<_> = logs
                .iter()
                .map(|log| log.producers().unwrap().count())
                .collect();
            let count: usize = counts.iter().sum();
            assert!(count <= limit.max(60), "{limit}: {count}");
            assert!(
                count >= limit.min(10 * 3 + 50 * 30) * 3 / 4,
                "{limit}: {count}"
            );
            let few = if limit < 200 { 1 } else { 3 };
            for (log, (count, producers)) in counts.iter().zip(&logs).enumerate() {
                let expected = if log % 6 == 0 { few..=3 } else { few..=30 };
                assert!(expected.contains(count), "{limit}: {counts:?}");
                // The last one is always known.
                let last = if log % 6 == 0 { "2" } else { "39" };
                let last = producers
                    .producers()
                    .unwrap()
                    .registry
                    .high_water(last.as_bytes());
                assert!(last.is_some(), "{limit}, {log}");
            }
        }
    }

    /// What a broker does after a start that needs the last save.
    #[derive(Clone, Copy, Debug)]
    enum Next {
        /// It deletes messages because of the retention.
        Reap,
        /// It deletes messages because the log is full.
        Drop,
        /// It replaces the save before the last one.
        Save,
        /// It gets another message.
        Publish,
    }

    impl Next {
        fn run(self, broker: &mut Broker<FaultFs<InMemoryFs>>) -> Result<(), StorageError> {
            match self {
                Next::Reap => {
                    let done = broker.housekeep(keep(1));
                    done.failed.map_or(Ok(()), |(_, e)| Err(e))?;
                }
                Next::Drop => {
                    for _ in 0..9 {
                        broker.publish_plain(b"", &[0; 150])?;
                    }
                }
                Next::Save => broker.log.save_producers()?,
                Next::Publish => {}
            }
            broker.publish("c", 1, 0)?;
            broker.log.sync()?;
            broker.log.save_producers()
        }
    }

    /// Takes the power away. If a save was not on the disk yet, there can be anything in its place then. Returns how many files
    /// this is true for.
    fn lose_power(disk: &InMemoryFs) -> usize {
        let saves = || FILES.map(|name| disk.open(name).ok().map(|file| file.snapshot()));
        let before = saves();
        disk.simulate_power_loss();
        let mut damaged = 0;
        for (name, (before, after)) in FILES.iter().zip(before.iter().zip(saves())) {
            if *before != after {
                if let Ok(file) = disk.open(name) {
                    file.write_all_at(&[0xff; 20], 0).unwrap();
                    damaged += 1;
                }
            }
        }
        damaged
    }

    /// A broker that is killed when it has written its first or its third save, but the disk does not have it yet.
    fn kill_after_a_save(is_first: bool) -> (InMemoryFs, Published) {
        let (disk, control) = FaultFs::new(InMemoryFs::new());
        let mut broker = Broker::start(disk);
        if is_first {
            // The file is new. It is written, but the sync fails, so the message is refused.
            control.fail_change_on(3);
            broker.publish("a", 1, 0).unwrap_err();
        } else {
            broker.publish("a", 1, 0).unwrap();
            for _ in 0..2 {
                broker.fill_segment(b"");
                broker.publish_plain(b"", b"").unwrap();
            }
            broker.log.sync().unwrap();
            control.fail_change_on(2);
            broker.log.save_producers().unwrap_err();
            broker.publish("b", 1, 0).unwrap();
            broker.log.sync().unwrap();
        }
        assert!(!control.is_failure_pending());
        (broker.log.into_filesystem().into_inner(), broker.published)
    }

    /// A broker was killed when it had written a save that the disk did not have yet. So the next one makes sure that the disk
    /// has it, before it deletes messages, writes another save, or stores a message with a number. If that does not work, it
    /// replaces this save, and not the one before it.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_save_that_a_start_has_found_does_not_vanish() {
        for (next, is_first) in [Next::Reap, Next::Drop, Next::Save, Next::Publish]
            .into_iter()
            .flat_map(|next| [(next, false), (next, true)])
        {
            for (sync_fails, stop) in (0..12).flat_map(|stop| [(false, stop), (true, stop)]) {
                let (disk, published) = kill_after_a_save(is_first);
                let (disk, control) = FaultFs::new(disk);
                let config = LogConfig {
                    max_total_bytes: 500,
                    ..config()
                };
                let mut broker = Broker::start_with(disk, config, published);
                assert_eq!(broker.producers().saves, if is_first { 1 } else { 3 });
                if sync_fails {
                    control.fail_change_on(1);
                }
                control.stop_after(control.change_count() + stop);
                let _ = next.run(&mut broker);
                let disk = broker.log.into_filesystem().into_inner();

                lose_power(&disk);
                let broker = Broker::start_with(disk, config, broker.published);
                let (mut numbers, expected) = (broker.numbers(), broker.expected());
                numbers.retain(|_, (_, last)| last.is_some());
                assert_eq!(
                    numbers, expected,
                    "{next:?}, {is_first}, {sync_fails}, {stop}"
                );
            }
        }
    }

    /// If the broker is killed, the system may still have to put on the disk what the next start finds. When the power fails
    /// after that, this is gone, and the disk can have anything in its place.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_power_loss_after_a_restart_takes_no_number_away() {
        let mut damaged = [0; 3];
        for next in [Next::Reap, Next::Drop, Next::Save, Next::Publish] {
            let is_small = matches!(next, Next::Drop);
            let config = LogConfig {
                max_total_bytes: if is_small { 1_200 } else { 0 },
                ..config()
            };
            let mut stops = (0..300).flat_map(|first| (0..12).map(move |second| (first, second)));
            let is_done = stops.any(|(first, second)| {
                let (disk, control) = FaultFs::new(InMemoryFs::new());
                let mut broker = Broker::start_with(disk, config, Published::new());
                control.stop_after(control.change_count() + first);
                let is_done = run(&mut broker).is_ok();
                let disk = broker.log.into_filesystem().into_inner();

                let (disk, control) = FaultFs::new(disk);
                let mut broker = Broker::start_with(disk, config, broker.published);
                control.stop_after(control.change_count() + second);
                let _ = next.run(&mut broker);
                let disk = broker.log.into_filesystem().into_inner();

                damaged[lose_power(&disk)] += 1;
                let broker = Broker::start_with(disk, config, broker.published);
                let (mut numbers, expected) = (broker.numbers(), broker.expected());
                numbers.retain(|_, (_, last)| last.is_some());
                assert_eq!(numbers, expected, "{next:?}, {first}, {second}");
                is_done
            });
            assert!(is_done);
        }
        assert!(damaged[1] > 100, "{damaged:?}");
    }

    /// What a random test has come across at the starts.
    #[derive(Debug, Default)]
    struct Seen {
        /// The broker knew a producer whose last message was deleted, or dropped by a compaction.
        deleted: usize,
        compacted: usize,
        /// The broker knew an epoch whose first message was lost.
        lost_epochs: usize,
        /// The broker did not know a producer any more.
        forgotten: usize,
    }

    /// A broker with a few producers does one thing after the other, stops in any way and starts again. Then it must know
    /// what the messages say that it has or had. With faults of the disk it can also have forgotten some of them.
    fn check_random(seed: u64, has_faults: bool, cases: &mut Seen) {
        let mut rng = SplitMix64::new(seed);
        let mut random = move |below: u64| rng.next_u64() % below;
        let config = LogConfig {
            max_total_bytes: [0, 3_000][usize::from(random(2) == 0)],
            ..config()
        };
        let mut compaction = CompactionConfig::enabled();
        compaction.enabled = random(2) == 0;
        let (mut disk, mut published) = (InMemoryFs::new(), Published::new());
        for start in 0..12 {
            let (faulty, control) = FaultFs::new(disk);
            let mut broker = Broker::start_with(faulty, config, published);
            let (numbers, expected) = (broker.numbers(), broker.expected());
            for (id, expected) in &expected {
                match numbers.get(id) {
                    Some(known) if known == expected => {
                        let (_, offset) = known.1.unwrap();
                        if offset < broker.log.earliest_offset() {
                            cases.deleted += 1;
                        } else if broker.log.read_from(offset, 1).unwrap()[0].offset > offset {
                            cases.compacted += 1;
                        }
                    }
                    // The first message of this epoch was lost after the epoch had been saved.
                    Some((epoch, None)) if *epoch > expected.0 => cases.lost_epochs += 1,
                    None if has_faults => cases.forgotten += 1,
                    known => {
                        panic!("{id:?}: {known:?}, not {expected:?}, seed {seed}, start {start}")
                    }
                }
            }
            let mut known = numbers.iter().filter(|(_, (_, last))| last.is_some());
            assert!(known.all(|(id, _)| expected.contains_key(id)));
            for _ in 0..random(60) {
                if has_faults && random(8) == 0 {
                    control.fail_change_on(1 + random(4));
                }
                let key = [b"", &b"k"[..], b"l"][usize::try_from(random(3)).unwrap()];
                let payload = vec![0; usize::try_from(random(150)).unwrap()];
                let result = match random(16) {
                    0..=6 => {
                        let id = ["a", "b", "c", "d"][usize::try_from(random(4)).unwrap()];
                        let known = broker.numbers().remove(id.as_bytes()).unwrap_or((1, None));
                        let (epoch, seq) = match known {
                            (epoch, Some((seq, offset))) if random(8) > 0 => {
                                let answer = broker.check(&mark(id, epoch, seq));
                                assert_eq!(answer, duplicate(offset));
                                (epoch, seq + 1)
                            }
                            (epoch, _) => (epoch + 1, random(100)),
                        };
                        broker.publish_with(id, epoch, seq, key, &payload).map(drop)
                    }
                    7..=9 => broker.publish_plain(key, &payload).map(drop),
                    10..=11 => broker.log.sync(),
                    12..=13 => {
                        let bounds = keep(random(4) * 1_000);
                        let head = broker.log.next_offset().get();
                        let protected = head - random(head.min(4) + 1);
                        let done = broker.log.housekeep(bounds, protected, &compaction);
                        done.failed.map_or(Ok(()), |(_, e)| Err(e))
                    }
                    14 => {
                        broker.clock.advance_millis(random(20_000));
                        Ok(())
                    }
                    _ => broker.log.save_producers(),
                };
                assert!(has_faults || result.is_ok(), "{result:?}, seed {seed}");
                if !broker.log.is_writable() {
                    break;
                }
            }
            let stop = random(3);
            if stop == 0 {
                let result = broker.log.save_producers();
                assert!(has_faults || result.is_ok(), "{result:?}, seed {seed}");
            }
            disk = broker.log.into_filesystem().into_inner();
            published = broker.published;
            if stop == 1 {
                disk.simulate_power_loss_with(random(u64::MAX));
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn after_a_start_the_numbers_are_those_of_the_messages() {
        let mut seen = Seen::default();
        for seed in 0..300 {
            check_random(seed, false, &mut seen);
            check_random(seed, true, &mut seen);
        }
        assert!(seen.deleted > 1_000 && seen.compacted > 300, "{seen:?}");
        assert!(seen.lost_epochs > 5 && seen.forgotten > 5, "{seen:?}");
    }

    /// If the numbers cannot be saved, the log does not grow for that. After a crash, those whose messages are gone are not
    /// known any more, instead of being expected to go on where the last save has seen them.
    #[test]
    fn a_failed_save_does_not_keep_messages() {
        let (disk, control) = FaultFs::new(InMemoryFs::new());
        let mut broker = Broker::start(disk);
        broker.publish("a", 1, 0).unwrap();
        broker.publish("silent", 1, 0).unwrap();
        for _ in 0..10 {
            broker.publish_plain(b"", &[0; 100]).unwrap();
        }
        broker.log.sync().unwrap();
        control.fail_change_on(1);
        let done = broker.housekeep(keep(1));
        assert!(!control.is_failure_pending());
        assert!(done.failed.is_none());
        assert!(broker.log.earliest_offset() > Offset::new(1));
        // It is not tried again at once.
        let changes = control.change_count();
        broker.housekeep(KEEP_ALL);
        assert_eq!(control.change_count(), changes);
        let a = broker.publish("a", 1, 1).unwrap();
        broker.log.sync().unwrap();

        let disk = broker.log.into_filesystem().into_inner();
        let mut broker = Broker::start_with(disk, config(), broker.published);
        let known = broker.numbers();
        assert_eq!(known, [(b"a".to_vec(), (1, Some((1, a))))].into());
        // They are saved at once, so they are also known after the next crash, when these messages are not the newest ones.
        for _ in 0..10 {
            broker.publish_plain(b"", &[0; 100]).unwrap();
        }
        broker.log.sync().unwrap();
        let mut broker = broker.crash();
        assert_eq!(broker.numbers(), known);
        broker.publish("silent", 1, 7).unwrap();
    }

    /// If the log has lost messages that the last save covers, this save gets wrong as soon as there are others in their place.
    /// So a start saves the numbers anew, and if that fails, the broker tries it until it works.
    #[test]
    fn a_save_that_does_not_fit_the_log_is_replaced() {
        for is_stopped in [false, true] {
            check_wrong_save(is_stopped);
        }
    }

    fn check_wrong_save(is_stopped: bool) {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("a", 1, 0).unwrap();
        broker.log.sync().unwrap();
        let segment = segment_file_name(broker.log.active_segment_id());
        let one_message = broker.log.filesystem().open(&segment).unwrap().snapshot();
        broker.publish("a", 1, 1).unwrap();
        broker.log.save_producers().unwrap();
        assert_eq!(broker.producers().covered, Offset::new(2));

        let disk = broker.log.into_filesystem();
        let file = disk.open(&segment).unwrap();
        file.set_len(one_message.len() as u64).unwrap();
        file.write_all_at(&one_message, 0).unwrap();
        let mut broker = start_without_a_save(disk, Published::new());
        assert_eq!(broker.log.next_offset(), Offset::new(1));
        broker.publish_plain(b"", b"in its place").unwrap();
        broker.log.sync().unwrap();
        if is_stopped {
            broker.log.save_producers().unwrap();
        } else {
            broker
                .clock
                .advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
            broker.housekeep(KEEP_ALL);
        }

        let disk = broker.log.into_filesystem().into_inner();
        let broker = Broker::start_with(disk, config(), broker.published);
        assert_eq!(broker.numbers(), Numbers::new());
    }

    /// The same is true if both files were damaged. Until the numbers are saved, no message goes.
    #[test]
    fn after_damage_the_numbers_are_saved_before_messages_go() {
        let mut broker = Broker::start(InMemoryFs::new());
        let a = broker.publish("a", 1, 3).unwrap();
        broker.log.save_producers().unwrap();
        for name in FILES {
            flip(broker.log.filesystem(), name);
        }
        let mut broker = start_without_a_save(broker.log.into_filesystem(), broker.published);
        assert_eq!(broker.numbers(), broker.expected());
        for _ in 0..10 {
            broker.publish_plain(b"", &[0; 100]).unwrap();
        }
        broker.log.sync().unwrap();
        broker
            .clock
            .advance_monotonic_nanos(HOUSEKEEPING_PAUSE_NANOS);
        broker.housekeep(keep(1));
        assert!(broker.log.earliest_offset() > a);
        let disk = broker.log.into_filesystem().into_inner();
        let broker = Broker::start_with(disk, config(), broker.published);
        assert_eq!(broker.numbers(), broker.expected());
    }

    #[test]
    fn a_start_steps_over_damaged_messages() {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("a", 1, 0).unwrap();
        broker.publish_plain(b"", b"damaged").unwrap();
        broker.publish("b", 1, 0).unwrap();
        broker.log.sync().unwrap();
        let segment = segment_file_name(broker.log.active_segment_id());
        let file = broker.log.filesystem().open(&segment).unwrap();
        let bytes = file.snapshot();
        let place = bytes.windows(7).position(|part| part == b"damaged");
        file.write_all_at(b"D", place.unwrap() as u64).unwrap();
        let known = broker.log.track_producers(SeqConfig::default(), |_| true);
        known.unwrap();
        assert_eq!(broker.numbers(), broker.expected());
        assert_eq!(broker.producers().count(), 2);
    }

    /// Without the files, a start would not look for the number of the message.
    #[test]
    fn the_first_numbered_message_is_refused_if_the_files_cannot_be_made() {
        let with_failure = |change: u64| {
            let (disk, control) = FaultFs::new(InMemoryFs::new());
            let mut broker = Broker::start(disk);
            broker.publish_plain(b"", b"not numbered").unwrap();
            broker.log.sync().unwrap();
            let before = control.change_count();
            control.fail_change_on(change);
            let first = broker.publish("a", 1, 5);
            if control.is_failure_pending() {
                control.disarm_transient_faults();
                first.unwrap();
                return None;
            }
            assert!(first.is_err(), "{change}");
            assert_eq!(broker.log.next_offset(), Offset::new(1), "{change}");
            broker.publish("a", 1, 5).unwrap();
            broker.log.sync().unwrap();
            let disk = broker.log.into_filesystem().into_inner();
            assert_eq!(files(&disk), FILES);
            disk.simulate_power_loss();
            let broker = Broker::start_with(disk, config(), broker.published);
            assert_eq!(broker.numbers(), broker.expected(), "{change}");
            assert_eq!(broker.producers().count(), 1, "{change}");
            Some(control.change_count() - before)
        };
        let failures = (1..50).map_while(with_failure).count();
        assert!((6..49).contains(&failures), "{failures}");
    }

    fn flip(disk: &InMemoryFs, name: &str) {
        let file = disk.open(name).unwrap();
        let mut byte = [0];
        file.read_exact_at(&mut byte, 13).unwrap();
        file.write_all_at(&[byte[0] ^ 1], 13).unwrap();
        file.sync_all().unwrap();
    }

    #[test]
    fn one_of_the_files_is_enough() {
        for name in FILES {
            let mut broker = Broker::start(InMemoryFs::new());
            for seq in 0..10 {
                broker.publish("a", 1, seq).unwrap();
                broker.publish("b", 1, seq).unwrap();
                broker = broker.restart();
            }
            flip(broker.log.filesystem(), name);
            for _ in 0..3 {
                broker = broker.restart();
                assert_eq!(broker.numbers(), broker.expected(), "{name}");
            }
        }
    }

    #[test]
    fn if_both_files_are_damaged_the_newest_messages_count() {
        for has_empty_segment in [false, true] {
            check_newest_messages(has_empty_segment);
        }
    }

    fn check_newest_messages(has_empty_segment: bool) {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("silent", 1, 0).unwrap();
        for _ in 0..10 {
            broker.publish_plain(b"", &[0; 100]).unwrap();
        }
        let a = broker.publish("a", 1, 3).unwrap();
        if has_empty_segment {
            broker.log.seal_active_segment().unwrap();
        }
        broker = broker.restart();
        for name in FILES {
            flip(broker.log.filesystem(), name);
        }
        let before = checkpoint_damaged_total(CheckpointArtifact::ProducerSeq);
        for _ in 0..3 {
            broker = broker.crash();
            assert_eq!(
                broker.numbers(),
                [(b"a".to_vec(), (1, Some((3, a))))].into()
            );
            // Now one of them is right again.
            broker.publish_plain(b"", &[0; 500]).unwrap();
            broker.publish_plain(b"", &[0; 500]).unwrap();
            broker.log.sync().unwrap();
        }
        assert!(checkpoint_damaged_total(CheckpointArtifact::ProducerSeq) > before);
    }

    /// If another node of a cluster has the same files, nobody goes on with fewer numbers than those had. But damage that
    /// costs none is no reason to refuse them: one file can be half written if the broker ended meanwhile.
    #[test]
    fn damage_that_costs_numbers_is_refused_if_the_files_must_be_whole() {
        let disk = InMemoryFs::new();
        let mut broker = Broker::start(disk.clone());
        for seq in 0..10 {
            broker.publish("a", 1, seq).unwrap();
        }
        // The first save was empty, and went into both files.
        broker.log.save_producers().unwrap();
        let expected = broker.expected();
        let last = file_of(broker.producers().saves);
        let first = FILES.into_iter().find(|name| *name != last).unwrap();
        let start = |must_be_whole: bool| {
            let (disk, control) = FaultFs::new(disk.clone());
            control.set_must_be_whole(must_be_whole);
            let mut log = Log::open(disk, ManualClock::new(), config()).unwrap();
            let changes = control.change_count();
            let started = log.track_producers(SeqConfig::default(), |_| true);
            if let Err(error) = started {
                assert!(matches!(error, StorageError::NotWhole(_)), "{error}");
                assert_eq!(control.change_count(), changes);
                return None;
            }
            let saved = log.producers().unwrap().registry.saved().into_iter();
            Some(Numbers::from_iter(
                saved.map(|p| (p.producer_id, (p.epoch, p.last))),
            ))
        };
        let [is_last, is_first] = [last, first].map(|name| disk.open(name).unwrap().snapshot());
        let write = |name: &str, bytes: &[u8]| {
            disk.open(name).unwrap().write_all_at(bytes, 0).unwrap();
        };

        flip(&disk, first);
        assert_eq!(start(true).as_ref(), Some(&expected));
        flip(&disk, last);
        assert_eq!(start(true), None);
        disk.remove(first).unwrap();
        assert_eq!(start(true), None);
        disk.create_new(first).unwrap();
        write(first, &is_first);
        // The messages say what is not in the first save.
        assert_eq!(start(true).as_ref(), Some(&expected));

        // Now they cannot do that any more.
        write(last, &is_last);
        write(first, &is_first);
        assert!(broker
            .log
            .drop_oldest(&message(b"", b"", &[0; 100]))
            .is_ok());
        let deleted = segment_file_name(0);
        assert!(!disk.exists(&deleted).unwrap());
        assert_eq!(start(true).as_ref(), Some(&expected));
        write(last, &is_last);
        write(first, &is_first);
        flip(&disk, last);
        assert_eq!(start(true), None);
        assert_ne!(start(false), None);
    }

    /// Writes the file of an older version, with the id, the epoch, the last number and its offset for each producer.
    fn write_old_file(disk: &InMemoryFs, producers: &[(&str, u64, u64, u64)]) {
        let producers = producers.iter();
        let producers: Vec<_> = producers
            .map(|(id, epoch, seq, offset)| {
                (id.as_bytes().to_vec(), *epoch, *seq, Offset::new(*offset))
            })
            .collect();
        let mut snapshot = Vec::new();
        encode_seq_snapshot(&producers, &mut snapshot);
        let file = disk.create_new(OLD_FILE).unwrap();
        let (mut checkpoint, _) = ProducerSeqCheckpoint::open(file).unwrap();
        checkpoint.write(&snapshot).unwrap();
        disk.sync_dir().unwrap();
    }

    #[test]
    fn the_file_of_an_older_version_is_taken_over() {
        let expected: Numbers = [
            (b"a".to_vec(), (2, Some((7, Offset::new(1))))),
            (b"b".to_vec(), (1, Some((0, Offset::new(3))))),
        ]
        .into();
        // The first start can also crash at any moment.
        for changes in 0..50 {
            let mut broker = Broker::start(InMemoryFs::new());
            for _ in 0..5 {
                broker.publish_plain(b"", b"not marked").unwrap();
            }
            broker.log.sync().unwrap();
            let disk = broker.log.into_filesystem();
            write_old_file(&disk, &[("a", 2, 7, 1), ("b", 1, 0, 3), ("lost", 1, 0, 5)]);

            let (faulty, control) = FaultFs::new(disk.clone());
            let mut log = Log::open(faulty, ManualClock::new(), config()).unwrap();
            control.stop_after(control.change_count() + changes);
            log.track_producers(SeqConfig::default(), |_| true).unwrap();
            assert_eq!(log.producers().unwrap().count(), 2);
            let is_done = files(&disk) == FILES;
            let mut broker = Broker::start(disk);
            for _ in 0..3 {
                assert_eq!(broker.numbers(), expected, "{changes}");
                assert_eq!(files(broker.log.filesystem()), FILES);
                broker = broker.crash();
            }
            if is_done {
                assert!(changes > 6, "{changes}");
                return;
            }
        }
        panic!("the old file is still there");
    }

    /// An older version does not mark the messages, but its file says more than the last save if it ran after that.
    #[test]
    fn an_older_version_can_run_in_between() {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("a", 1, 0).unwrap();
        let b = broker.publish("b", 1, 4).unwrap();
        broker = broker.restart();
        broker.publish_plain(b"", b"a, 1").unwrap();
        let a = broker.publish_plain(b"", b"a, 2").unwrap();
        broker.log.sync().unwrap();
        // If this file is still there although it is older than the save, it does not count.
        let old = [("a", 1, 2, a.get()), ("b", 1, 3, 0), ("c", 1, 0, 0)];
        write_old_file(broker.log.filesystem(), &old);
        let expected: Numbers = [
            (b"a".to_vec(), (1, Some((2, a)))),
            (b"b".to_vec(), (1, Some((4, b)))),
        ]
        .into();
        for _ in 0..3 {
            broker = broker.crash();
            assert_eq!(broker.numbers(), expected);
            assert_eq!(files(broker.log.filesystem()), FILES);
        }
    }

    #[test]
    fn a_start_leaves_out_who_is_not_active_any_more() {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("done", 1, 0).unwrap();
        broker.publish("a", 1, 0).unwrap();
        let mut broker = broker.restart();
        broker.publish("done too", 1, 0).unwrap();
        broker.log.sync().unwrap();
        let is_active = |id: &[u8]| !id.starts_with(b"done");
        let known = broker.log.track_producers(SeqConfig::default(), is_active);
        known.unwrap();
        assert_eq!(broker.producers().count(), 1);
    }

    /// A start does not change who makes room for a new producer.
    #[test]
    fn who_was_silent_for_the_longest_time_is_still_forgotten_first() {
        let mut broker = Broker::start(InMemoryFs::new());
        broker.publish("b", 1, 0).unwrap();
        broker.publish("c", 1, 0).unwrap();
        broker.publish("a", 1, 0).unwrap();
        broker = broker.restart();
        let config = SeqConfig { max_producers: 3 };
        let mut known = Producers::recover(&mut broker.log, config, |_| true).unwrap();
        known.check(&mark("b", 1, 1), None);
        known.check(&mark("d", 1, 0), None);
        assert_eq!(known.registry.high_water(b"c"), None);
        assert_eq!(known.count(), 3);

        broker.publish("b", 1, 1).unwrap();
        broker.log.sync().unwrap();
        let mut known = Producers::recover(&mut broker.log, config, |_| true).unwrap();
        known.check(&mark("d", 1, 0), None);
        assert_eq!(known.registry.high_water(b"c"), None);
    }

    #[test]
    fn the_files_have_a_fixed_layout() {
        let bytes = encode(0x0102, b"numbers");
        let checked = b"\x02\x01\0\0\0\0\0\0\x07\0\0\0numbers";
        let checksum = crc32c(checked).to_le_bytes();
        assert_eq!(bytes, [&checked[..], &checksum].concat());
    }

    #[test]
    fn a_file_is_only_used_if_it_is_intact() {
        let state = SavedProducers {
            covered: Offset::new(9),
            producers: vec![SavedProducer {
                producer_id: b"a".to_vec(),
                epoch: 1,
                last: Some((2, Offset::new(8))),
            }],
        };
        let producers = state.encode();
        let len = producers.len();
        let save = |number| encode(number, &producers);
        let saved = |number| {
            Content::Save(Save {
                number,
                state: state.clone(),
                len,
            })
        };
        let content = |bytes: &[u8]| {
            let disk = InMemoryFs::new();
            disk.create_new("file")
                .unwrap()
                .write_all_at(bytes, 0)
                .unwrap();
            read_file(&disk, "file").unwrap()
        };
        assert_eq!(content(&save(1)), saved(1));
        // There can be more of an earlier save behind it.
        assert_eq!(content(&[save(1), vec![7; 30]].concat()), saved(1));
        for bit in 0..save(2).len() * 8 {
            let mut damaged = save(2);
            damaged[bit / 8] ^= 1 << (bit % 8);
            let is_number_gone = damaged[..8] == [0; 8];
            let expected = if is_number_gone {
                Content::Nothing
            } else {
                Content::Damaged
            };
            assert_eq!(content(&damaged), expected, "{bit}");
        }
        for end in 0..save(1).len() {
            let expected = if end < HEAD_LEN {
                Content::Nothing
            } else {
                Content::Damaged
            };
            assert_eq!(content(&save(1)[..end]), expected, "{end}");
        }
        assert_eq!(content(&[0; 100]), Content::Nothing);
        let later_version = [&[3], &producers[1..]].concat();
        assert_eq!(content(&encode(1, &later_version)), Content::Damaged);
    }

    #[test]
    fn the_later_save_counts() {
        let state = SavedProducers::default().encode();
        let save = |number| encode(number, &state);
        let damaged = vec![1; 30];
        let cases = [
            (None, None, Some(0)),
            (Some(save(4)), Some(save(3)), Some(4)),
            (Some(save(4)), Some(save(5)), Some(5)),
            (Some(save(4)), Some(damaged.clone()), Some(4)),
            (Some(damaged.clone()), Some(save(5)), Some(5)),
            (None, Some(save(1)), Some(1)),
            (None, Some(damaged.clone()), Some(0)),
            (Some(damaged.clone()), Some(damaged), None),
        ];
        for (index, (first, second, expected)) in cases.into_iter().enumerate() {
            let disk = InMemoryFs::new();
            for (name, bytes) in FILES.into_iter().zip([first, second]) {
                if let Some(bytes) = bytes {
                    disk.create_new(name)
                        .unwrap()
                        .write_all_at(&bytes, 0)
                        .unwrap();
                }
            }
            let number = match read_files(&disk).unwrap().0 {
                Content::Damaged => None,
                content => Some(content.number()),
            };
            assert_eq!(number, expected, "case {index}");
        }
    }
}
