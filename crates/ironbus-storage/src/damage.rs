// SPDX-License-Identifier: MIT OR Apache-2.0
//! Finding the damaged records of a segment, and the intact ones behind them.
//!
//! A record that fails its checksums cannot be delivered, but the records behind it can, once it is known
//! where they start. The header of the damaged record may still tell. If the header is damaged too, the way
//! past it leads through the other end: every record ends with its own length, so a segment can also be
//! walked backwards from any place where a record is known to start or the last one to end.
//!
//! The walk never searches for bytes that look like a record, because a message may itself contain some
//! (`docs/RECOVERY.md`). So if the headers are lost in two places, the records between them cannot be told
//! from the damage and count as damaged too. The seek index keeps such stretches short: it holds a known
//! place every few KiB.
//!
//! In the newest segment, a record that cannot be read may also be one that a crash has cut off. What tells
//! the two apart is what comes behind it, see [`SegmentReader::scan_newest`].
//!
//! A compacted segment does not have all of its records any more. So the walk accepts every offset in it that is higher than
//! the one before.

use bytes::Bytes;
use ironbus_core::codec::{self, RecordView};
use ironbus_core::format::{
    header_offsets, FORMAT_VERSION, RECORD_HEADER_LEN, RECORD_SUBJECT_LEN_PREFIX,
    RECORD_TRAILER_LEN, SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN,
};
use ironbus_core::segment::{CompactionMeta, SegmentError, SegmentFooter};
use ironbus_core::types::{Offset, Seq};

use crate::io::RandomAccessFile;
use crate::loss::{LossEvent, ReasonCode};
use crate::segment::{
    add_anchor, has_post_header_prefix_field, Coverage, OwnedRecord, Position, RecoveryScan,
    SegmentReader, StorageError,
};

/// A run of records that can no longer be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DamagedRange {
    /// The segment they are in.
    pub segment_id: u64,
    /// The offset of the first damaged record.
    pub from: u64,
    /// The offset after the last damaged record.
    pub to: u64,
    /// The position in the segment file where the first damaged record starts.
    pub start_byte: u64,
    /// The position in the segment file where the last damaged record ends.
    pub end_byte: u64,
    /// How many records are damaged. In a compacted segment, this can be an estimate, because there is not one for each offset.
    pub records: u64,
    /// What is wrong with the first damaged record.
    pub reason: ReasonCode,
}

impl DamagedRange {
    /// How many bytes of the segment file they take up.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.end_byte.saturating_sub(self.start_byte)
    }

    /// The entry of a loss report for these records.
    pub(crate) fn loss(&self) -> LossEvent {
        LossEvent::span(
            self.segment_id,
            self.start_byte,
            self.end_byte,
            self.records,
            self.reason,
        )
    }

    /// The last `records` ones of a compacted segment, which had offsets from `from` to `to` and are gone because the file was
    /// cut off. `None` if there cannot be any.
    pub(crate) fn cut_off(
        segment_id: u64,
        from: Position,
        to: u64,
        records: u64,
    ) -> Option<DamagedRange> {
        let range = DamagedRange {
            segment_id,
            from: from.0,
            to,
            start_byte: from.1,
            end_byte: from.1,
            records,
            reason: ReasonCode::SequenceGap,
        };
        (records > 0 && from.0 < to).then_some(range)
    }

    /// Appends this range to `ranges`, or extends the last one if this continues it.
    pub(crate) fn add_to(self, ranges: &mut Vec<DamagedRange>) {
        match ranges.last_mut() {
            Some(last) if last.to == self.from => {
                last.to = self.to;
                last.end_byte = self.end_byte;
                last.records += self.records;
            }
            _ => ranges.push(self),
        }
    }
}

/// How much of the file a walk reads at a time.
const WINDOW_BYTES: u64 = 256 * 1024;

/// The bytes that tell how long a record is: its header and the length of its subject or stream tag, if any.
const HEAD_BYTES: u64 = (RECORD_HEADER_LEN + RECORD_SUBJECT_LEN_PREFIX) as u64;

/// The last field of a record: its total length.
const TOTAL_LEN_BYTES: u64 = 4;

/// How much of the start of a footer is the same whatever the segment has in it: what makes it a footer, and the lower half of the id.
const FOOTER_START_BYTES: u64 = 8;

/// The length of a record without any content.
const MIN_RECORD_BYTES: u64 = (RECORD_HEADER_LEN + RECORD_TRAILER_LEN) as u64;

/// The part of the segment file a walk holds in memory.
struct Window {
    bytes: Bytes,
    start: u64,
    /// The walk stays between these two positions.
    limits: (u64, u64),
    backwards: bool,
}

impl Window {
    fn new(limits: (u64, u64), backwards: bool) -> Window {
        Window {
            bytes: Bytes::new(),
            start: limits.0,
            limits,
            backwards,
        }
    }

    /// The bytes from `start` to `end`, which must lie within the limits. If they are not in memory yet, this
    /// also reads what the walk needs next.
    fn get<F: RandomAccessFile>(
        &mut self,
        reader: &SegmentReader<F>,
        start: u64,
        end: u64,
    ) -> Result<&[u8], StorageError> {
        if start < self.start || end > self.start + self.bytes.len() as u64 {
            let (from, to) = if self.backwards {
                let from = end.saturating_sub(WINDOW_BYTES).max(self.limits.0);
                (from.min(start), end)
            } else {
                let to = start.saturating_add(WINDOW_BYTES).min(self.limits.1);
                (start, to.max(end))
            };
            self.bytes = reader.read_into_fresh(to_usize(to - from)?, from)?;
            self.start = from;
        }
        let at = to_usize(start - self.start)?;
        Ok(&self.bytes[at..at + to_usize(end - start)?])
    }
}

/// The number at the place `at` of the record `frame`.
fn field(frame: &[u8], at: usize) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&frame[at..at + 8]);
    u64::from_le_bytes(bytes)
}

fn to_usize(n: u64) -> Result<usize, StorageError> {
    usize::try_from(n).map_err(|_| StorageError::SegmentFull)
}

/// What a walk over a run of records has found out.
pub(crate) struct Survey {
    /// The entries of the seek index for these records. The first record behind damaged ones has an entry too,
    /// so that a read never has to get past them.
    pub(crate) anchors: Vec<Position>,
    /// The damaged ones among them.
    pub(crate) damaged: Vec<DamagedRange>,
    /// The highest timestamp of the intact ones.
    pub(crate) max_timestamp_ms: u64,
    /// Where the last record ends.
    pub(crate) end_byte: u64,
    /// The offset after the last intact record.
    next: u64,
}

impl Survey {
    /// A survey that has got to the record at `at` and found no damage before it. `anchors` and
    /// `max_timestamp_ms` are those of the records that it has seen.
    fn up_to(at: Position, anchors: Vec<Position>, max_timestamp_ms: u64) -> Survey {
        Survey {
            anchors,
            damaged: Vec::new(),
            max_timestamp_ms,
            end_byte: at.1,
            next: at.0,
        }
    }

    /// Takes in the intact record between `at` and `end`.
    fn add_intact(&mut self, at: Position, end: Position, timestamp_ms: u64) {
        if at.0 == self.next {
            add_anchor(&mut self.anchors, at, end.1 - at.1);
        } else {
            self.anchors.push(at);
        }
        self.next = end.0;
        self.max_timestamp_ms = self.max_timestamp_ms.max(timestamp_ms);
        self.end_byte = end.1;
    }

    /// Takes in damaged records, which must come after all others.
    fn add_damaged(&mut self, damaged: Vec<DamagedRange>) {
        for range in damaged {
            self.end_byte = self.end_byte.max(range.end_byte);
            range.add_to(&mut self.damaged);
        }
    }

    /// How many records are damaged.
    fn damaged_records(&self) -> u64 {
        self.damaged.iter().map(|range| range.records).sum()
    }
}

/// What an intact header says about its record.
struct Header {
    len: u64,
    /// The length without that of the subject or stream tag, which the checksum of the header does not cover.
    /// The record cannot be shorter than this.
    min_len: u64,
    /// The offset that belongs to its sequence.
    offset: Option<u64>,
}

/// A place where the last record of a segment may end, because the length in front of it leads back to a place
/// in the segment.
struct PossibleEnd {
    end: u64,
    /// Where the record would start.
    start: u64,
    /// The offset of the record, if there really is the header of one with this length.
    offset: Option<u64>,
}

/// What is certain about the place behind a record that cannot be read.
enum Behind {
    /// Another record starts there.
    Record(Position),
    /// The last record ends there.
    End(Position),
    Nothing,
}

/// Where the last record can end if the last byte that is not zero ends at `written`: it is one of the four of
/// the length at the end of a record, whose upper ones can be zero, or belongs to a footer or a record that a
/// crash has cut off.
fn end_range(written: u64) -> std::ops::RangeInclusive<u64> {
    let behind = SEGMENT_FOOTER_LEN as u64;
    written.saturating_sub(behind)..=written.saturating_add(TOTAL_LEN_BYTES - 1)
}

/// Whether there is space for all records between `at` and `end`. `header` is that of the first one, if it is intact.
fn has_space(at: Position, header: Option<&Header>, end: Position) -> bool {
    let records = end.0.saturating_sub(at.0);
    let min_len = header.map_or(MIN_RECORD_BYTES, |header| header.min_len);
    let needed = min_len.max(records.saturating_mul(MIN_RECORD_BYTES));
    records > 0 && end.1.saturating_sub(at.1) >= needed
}

/// A record that has been read, and where it is.
#[derive(Debug)]
pub(crate) struct Frame<'a> {
    pub(crate) offset: u64,
    /// How many bytes it has in the file.
    pub(crate) len: u64,
    pub(crate) record: RecordView<'a>,
    /// The subject that it was published on, if any.
    pub(crate) subject: &'a [u8],
}

/// What a walk finds where a record should start.
enum Found {
    /// The record, intact.
    Intact {
        offset: u64,
        len: u64,
        timestamp_ms: u64,
    },
    /// The record with an intact header but a damaged body. Its length can be wrong all the same: the length
    /// of a subject or stream tag is not covered by the header's checksum.
    BadBody { offset: u64, len: u64 },
    /// No header of the expected record.
    Nothing(ReasonCode),
}

impl<F: RandomAccessFile> SegmentReader<F> {
    /// The position of the segment's first record.
    pub(crate) fn first_position(&self) -> Position {
        (self.header().base_offset.get(), SEGMENT_HEADER_LEN as u64)
    }

    /// Walks the records from `from` to `to` in order. Calls `intact` for each record that can be read, with the
    /// positions where it starts and ends and with its timestamp, and returns the runs of records that cannot.
    pub(crate) fn walk_records(
        &self,
        from: Position,
        to: Position,
        mut intact: impl FnMut(Position, Position, u64),
    ) -> Result<Vec<DamagedRange>, StorageError> {
        let is_sparse = self.header().is_compacted();
        let mut window = Window::new((from.1, to.1), false);
        let mut damaged = Vec::new();
        let mut at = from;
        // A compacted segment can have nothing for the last offsets.
        let is_end = |at: Position| at.1 >= to.1 && (is_sparse || at.0 >= to.0);
        let has_more = |at: Position| if is_sparse { !is_end(at) } else { at.0 < to.0 };
        while has_more(at) {
            let (from, next, reason) = match self.look_at(&mut window, at, to)? {
                Found::Intact {
                    offset,
                    len,
                    timestamp_ms,
                } => {
                    let end = (offset + 1, at.1 + len);
                    intact(at, end, timestamp_ms);
                    at = end;
                    continue;
                }
                Found::BadBody { offset, len } => {
                    let next = (offset + 1, at.1 + len);
                    let fits = is_end(next)
                        || (next.0 < to.0
                            && !matches!(self.look_at(&mut window, next, to)?, Found::Nothing(_)));
                    if fits {
                        (offset, next, ReasonCode::CorruptRecordBody)
                    } else {
                        let next = self.reach_back(at, to)?;
                        (at.0, next, ReasonCode::CorruptRecordBody)
                    }
                }
                Found::Nothing(reason) => (at.0, self.reach_back(at, to)?, reason),
            };
            let mut records = next.0.saturating_sub(from);
            if is_sparse {
                records = records.min((next.1 - at.1) / MIN_RECORD_BYTES).max(1);
            }
            DamagedRange {
                segment_id: self.header().segment_id,
                from,
                to: next.0,
                start_byte: at.1,
                end_byte: next.1,
                records,
                reason,
            }
            .add_to(&mut damaged);
            at = next;
        }
        Ok(damaged)
    }

    /// Hands the records from `from` to `to` to `take` until that returns `false`. If it gets to a damaged one before that,
    /// it returns the position of this one.
    pub(crate) fn read_records(
        &self,
        from: Position,
        to: Position,
        mut take: impl FnMut(&Frame<'_>) -> Result<bool, StorageError>,
    ) -> Result<Option<Position>, StorageError> {
        let is_sparse = self.header().is_compacted();
        let mut window = Window::new((from.1, to.1), false);
        let mut at = from;
        while if is_sparse { at.1 < to.1 } else { at.0 < to.0 } {
            let Ok((offset, bytes)) = self.bytes_at(&mut window, at, to)? else {
                return Ok(Some(at));
            };
            let len = bytes.len() as u64;
            let Ok((record, subject, _, _)) = codec::decode_with_names(bytes) else {
                return Ok(Some(at));
            };
            let frame = Frame {
                offset,
                len,
                record,
                subject,
            };
            if !take(&frame)? {
                break;
            }
            at = (offset + 1, at.1 + len);
        }
        Ok(None)
    }

    /// Walks backwards from `to` and returns the position of the record closest to `at` that can be reached.
    /// The record at `at` itself is damaged, so this is always a later position.
    fn reach_back(&self, at: Position, to: Position) -> Result<Position, StorageError> {
        let mut window = Window::new((at.1, to.1), true);
        let mut end = to;
        let lowest = at.0.saturating_add(1);
        while end.0 > lowest {
            match self.step_back(&mut window, lowest, end)? {
                Some(previous) if previous.1 > at.1 => end = previous,
                _ => break,
            }
        }
        Ok(end)
    }

    /// The position of the record that ends at `end`, if there is one whose header can be read. In a compacted segment, its
    /// offset can be any one from `lowest` on.
    fn step_back(
        &self,
        window: &mut Window,
        lowest: u64,
        end: Position,
    ) -> Result<Option<Position>, StorageError> {
        let first = window.limits.0;
        if end.1 < first + TOTAL_LEN_BYTES {
            return Ok(None);
        }
        let tail = window.get(self, end.1 - TOTAL_LEN_BYTES, end.1)?;
        let len = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
        let Some(start) = end.1.checked_sub(len).filter(|&start| start >= first) else {
            return Ok(None);
        };
        let offset = if self.header().is_compacted() {
            lowest
        } else {
            end.0 - 1
        };
        Ok(match self.look_at(window, (offset, start), end)? {
            Found::Intact {
                offset, len: found, ..
            }
            | Found::BadBody { offset, len: found }
                if found == len =>
            {
                Some((offset, start))
            }
            _ => None,
        })
    }

    /// The record at the position `at`, which ends at `to` or before, with its offset. Its body can still be damaged. In a
    /// compacted segment, `at` has the lowest offset that it can have. If there is no such record, this returns why.
    fn bytes_at<'w>(
        &self,
        window: &'w mut Window,
        at: Position,
        to: Position,
    ) -> Result<Result<(u64, &'w [u8]), ReasonCode>, StorageError> {
        let left = to.1.saturating_sub(at.1);
        let head = window.get(self, at.1, at.1 + left.min(HEAD_BYTES))?;
        let len = match codec::decoded_len(head) {
            Ok(len) if len as u64 <= left => len as u64,
            Ok(_) => return Ok(Err(ReasonCode::CorruptRecordBody)),
            Err(_) => return Ok(Err(ReasonCode::CorruptRecordHeader)),
        };
        let frame = window.get(self, at.1, at.1 + len)?;
        let header = self.header();
        let index = field(frame, header_offsets::SEQ).wrapping_sub(header.base_seq.get());
        let offset = header.base_offset.get().wrapping_add(index);
        let is_expected = if header.is_compacted() {
            (at.0..to.0).contains(&offset)
        } else {
            offset == at.0
        };
        Ok(if is_expected {
            Ok((offset, frame))
        } else {
            Err(ReasonCode::SequenceGap)
        })
    }

    /// What is at the position `at`, where a record should start that ends at `to` or before. In a compacted segment, `at` has
    /// the lowest offset that it can have.
    fn look_at(
        &self,
        window: &mut Window,
        at: Position,
        to: Position,
    ) -> Result<Found, StorageError> {
        let (offset, frame) = match self.bytes_at(window, at, to)? {
            Ok(found) => found,
            Err(reason) => return Ok(Found::Nothing(reason)),
        };
        // An encrypted record can be checked without its key: the checksum covers the encrypted bytes.
        let decoded = if self.header().key.is_some() {
            codec::decode_sealed(frame)
        } else {
            codec::decode(frame)
        };
        let intact = decoded.is_ok();
        let len = frame.len() as u64;
        Ok(if intact {
            Found::Intact {
                offset,
                len,
                timestamp_ms: field(frame, header_offsets::TIMESTAMP),
            }
        } else {
            Found::BadBody { offset, len }
        })
    }

    /// Walks the records from `from` to `to` and notes down what it finds.
    pub(crate) fn survey(&self, from: Position, to: Position) -> Result<Survey, StorageError> {
        let mut survey = Survey::up_to(from, Vec::new(), 0);
        self.survey_into(&mut survey, from, to)?;
        Ok(survey)
    }

    /// Walks the records from `from` to `to`, which come after those that `survey` has seen.
    fn survey_into(
        &self,
        survey: &mut Survey,
        from: Position,
        to: Position,
    ) -> Result<(), StorageError> {
        let damaged = self.walk_records(from, to, |at, end, timestamp_ms| {
            survey.add_intact(at, end, timestamp_ms);
        })?;
        survey.add_damaged(damaged);
        Ok(())
    }

    /// The footer of this segment if it has `record_count` records, none of them damaged.
    fn footer_for(&self, record_count: u32) -> SegmentFooter {
        let header = self.header();
        let last = u64::from(record_count.saturating_sub(1));
        SegmentFooter {
            segment_id: header.segment_id,
            last_seq: Seq::new(header.base_seq.get().saturating_add(last)),
            record_count,
            damaged_records: 0,
        }
    }

    /// The footer at the end of this ordinary segment, if it is its own and fits the header.
    fn fitting_footer(&self) -> Result<Option<SegmentFooter>, StorageError> {
        Ok(self.stored_footer()?.filter(|footer| {
            let expected = self.footer_for(footer.record_count);
            (footer.segment_id, footer.last_seq) == (expected.segment_id, expected.last_seq)
        }))
    }

    /// Scans a segment that has damaged records or a damaged footer. It must be finished, which is certain once
    /// a later one exists. `next_base` is the offset at which the segment after it starts, if that one is there
    /// and can be read: it tells how many records this one had if the footer is gone.
    ///
    /// The scan has the footer that the segment should have. A new one belongs behind the last record if that
    /// can be found, and otherwise at the end of the file, so that it never overwrites something that could
    /// still be read.
    ///
    /// Returns `None` if the number of records is unknown, or if the file has more in it than these records.
    pub(crate) fn scan_finished(
        &self,
        next_base: Option<u64>,
    ) -> Result<Option<RecoveryScan>, StorageError> {
        let from = self.first_position();
        let stored = self.fitting_footer()?;
        let mut footer = if let Some(footer) = stored {
            footer
        } else {
            let count = next_base.and_then(|next| next.checked_sub(from.0));
            let Some(count) = count.and_then(|count| u32::try_from(count).ok()) else {
                return Ok(None);
            };
            self.footer_for(count)
        };

        let last = from.0.saturating_add(u64::from(footer.record_count));
        let end = if stored.is_some() {
            self.records_end()
        } else {
            self.find_last_record(last)?.unwrap_or(self.file_len())
        };
        let survey = self.survey(from, (last, end))?;
        // Behind the last record comes the footer. If it is gone, some of its bytes may be left, and zeros if
        // the file was never cut to its final length.
        let surplus = if stored.is_some() {
            end - survey.end_byte
        } else {
            let left = self.written_end(survey.end_byte)? - survey.end_byte;
            left.saturating_sub(SEGMENT_FOOTER_LEN as u64)
        };
        if surplus > 0 {
            return Ok(None);
        }

        footer.damaged_records = u32::try_from(survey.damaged_records())
            .unwrap_or(footer.record_count)
            .max(footer.damaged_records);
        Ok(Some(RecoveryScan {
            header: *self.header(),
            footer: Some(footer),
            record_count: u64::from(footer.record_count),
            max_timestamp_ms: survey.max_timestamp_ms,
            last_seq: footer.last_seq,
            clean: survey.damaged.is_empty(),
            tail_reason: None,
            valid_end: survey.end_byte,
            written_end: survey.end_byte,
            records_behind: 0,
            anchors: survey.anchors,
            damaged: survey.damaged,
            stale_footer: stored != Some(footer),
            stale_header: false,
            covers: None,
        }))
    }

    /// What the end of this compacted segment says for which records it stands. It has no id in it, but it must fit: the first
    /// record of the segment is one of them, and offsets and sequences grow alike.
    fn fitting_meta(&self) -> Result<Option<CompactionMeta>, StorageError> {
        let header = self.header();
        let (offset, seq) = (header.base_offset.get(), header.base_seq.get());
        let around = |start: u64, first: u64, end: u64| {
            Some((first.checked_sub(start)?, end.checked_sub(first)?))
        };
        let meta = self.stored_meta()?.filter(|meta| {
            let offsets = around(meta.covered_base_offset, offset, meta.covered_end_offset);
            offsets.is_some() && offsets == around(meta.covered_base_seq, seq, meta.covered_end_seq)
        });
        Ok(meta)
    }

    /// Scans a compacted segment, which has all of its records and its end from the beginning. If a crash has come in between,
    /// the segments are still there that it was to replace.
    ///
    /// Its end says for which records it stands. If that is damaged, [`RecoveryScan::settle_coverage`] has to find it out.
    ///
    /// # Errors
    /// Returns an IO error, [`StorageError::SegmentFull`] if there are more records than a segment can have,
    /// [`StorageError::RecoveredSequenceMismatch`] if there are some after the last one that it stands for, or
    /// [`StorageError::Segment`] if it is an ordinary segment.
    pub fn scan_compacted(&self) -> Result<RecoveryScan, StorageError> {
        let header = *self.header();
        if !header.is_compacted() {
            return Err(SegmentError::UnsupportedVersion(FORMAT_VERSION).into());
        }
        let id = header.segment_id;
        let first = self.first_position();
        let stored = self.stored_footer()?.filter(|f| f.segment_id == id);
        let meta = self.fitting_meta()?;
        let end = if stored.is_some() || meta.is_some() {
            self.records_end()
        } else {
            self.find_last_record(u64::MAX)?.unwrap_or(self.file_len())
        };
        let next = meta.map_or(u64::MAX, |meta| meta.covered_end_offset);
        let mut intact = 0;
        let mut survey = Survey::up_to(first, Vec::new(), 0);
        let mut damaged = self.walk_records(first, (next, end), |at, after, timestamp_ms| {
            intact += 1;
            survey.add_intact(at, after, timestamp_ms);
        })?;
        let sequence = |offset: u64| {
            let index = offset.wrapping_sub(header.base_offset.get());
            header.base_seq.get().wrapping_add(index)
        };
        if let Some(range) = damaged.last().filter(|range| range.from >= range.to) {
            // Damage cannot do that, because the checksums of the record before it are right.
            return Err(StorageError::RecoveredSequenceMismatch {
                index: to_usize(intact)?,
                expected: sequence(range.to),
                found: self.sequence_at(range.start_byte)?.unwrap_or(0),
            });
        }
        let end_of_last = (intact > 0).then_some(survey.next);
        // If the last ones are damaged, it is not known how many offsets that are.
        let end_of_damage = damaged.last().map(|range| match range.to {
            to if to == next => range.from.saturating_add(1),
            to => to,
        });
        // There was at least one record, because otherwise there would have been nothing to replace.
        let known_end = end_of_last
            .max(end_of_damage)
            .unwrap_or(first.0.saturating_add(1));

        if let Some(footer) = stored {
            // It says how many are damaged. Without it, there are at most as many as have space there.
            let mut left = u64::from(footer.record_count).saturating_sub(intact);
            for i in 0..damaged.len() {
                let others = (damaged.len() - 1 - i) as u64;
                let records = left.saturating_sub(others).min(damaged[i].records);
                damaged[i].records = records.max(1);
                left = left.saturating_sub(damaged[i].records);
            }
            // If there are still some, an earlier start has found out that they had been cut off.
            let from = end_of_last.max(damaged.last().map(|range| range.to));
            let from = (from.unwrap_or(first.0), end);
            let to = meta.map_or(known_end, |meta| meta.covered_end_offset);
            let given_up = left.min(u64::from(footer.damaged_records));
            damaged.extend(DamagedRange::cut_off(id, from, to, given_up));
        }
        let missing = damaged.iter().map(|range| range.records).sum::<u64>();
        let count = |n: u64| u32::try_from(n).map_err(|_| StorageError::SegmentFull);
        let last = end_of_last.map_or(first.0, |end| end - 1);
        let footer = SegmentFooter {
            segment_id: id,
            last_seq: stored.map_or(Seq::new(sequence(last)), |f| f.last_seq),
            record_count: count(intact + missing)?,
            damaged_records: count(missing)?.max(stored.map_or(0, |f| f.damaged_records)),
        };
        let coverage = match meta {
            Some(meta) => Coverage::Known(meta),
            None => Coverage::AtLeast {
                meta: CompactionMeta {
                    covered_base_offset: first.0,
                    covered_end_offset: known_end,
                    covered_base_seq: sequence(first.0),
                    covered_end_seq: sequence(known_end),
                    highest_covered_source_id: id.saturating_sub(1),
                },
                may_be_cut: stored.is_none(),
            },
        };
        Ok(RecoveryScan {
            header,
            footer: Some(footer),
            record_count: u64::from(footer.record_count),
            max_timestamp_ms: survey.max_timestamp_ms,
            last_seq: footer.last_seq,
            clean: damaged.is_empty(),
            tail_reason: None,
            valid_end: end,
            written_end: end,
            records_behind: 0,
            anchors: if damaged.is_empty() {
                Vec::new()
            } else {
                survey.anchors
            },
            damaged,
            stale_footer: stored != Some(footer) || meta.is_none(),
            stale_header: false,
            covers: Some(coverage),
        })
    }

    /// Scans the newest segment of a log, the one that was written to last. `prefix` is what
    /// [`SegmentReader::scan_recovery`] has found in it.
    ///
    /// It ends where writing stopped, which can be in the middle of a record. Such a record is no loss, because
    /// nobody has been told that it is safe. But a record that was written to its end and cannot be read is
    /// damaged, and the ones behind it are not lost. It was written to its end for certain if another one
    /// follows, or if its length leads to the end of what was written. Then the scan goes on behind it, and has
    /// the footer that the segment should get, because nothing more belongs into a segment with damage.
    ///
    /// The segment can have its footer already, if there was a crash before the next one or no space for it. Then that says where
    /// the last record ends, if nothing else does.
    ///
    /// If `cut_at_damage`, the scan stays that of the intact records before the damage, and counts the ones
    /// behind it as lost.
    pub(crate) fn scan_newest(
        &self,
        prefix: Result<RecoveryScan, StorageError>,
        cut_at_damage: bool,
    ) -> Result<RecoveryScan, StorageError> {
        let first = self.first_position();
        let mut at = match &prefix {
            Ok(scan) if !scan.clean => (first.0 + scan.record_count, scan.valid_end),
            Err(StorageError::RecoveredSequenceMismatch { .. }) => first,
            _ => return prefix,
        };
        let mut is_damaged = false;
        let written = self.written_end(at.1)?;
        let ends = self.possible_ends(written)?;
        let stored = self.fitting_footer()?;
        let finished_at = stored.map(|footer| {
            let records = u64::from(footer.record_count);
            (first.0.saturating_add(records), self.records_end())
        });
        let mut window = Window::new((at.1, self.file_len()), false);
        let tail_reason = loop {
            let reason = match self.look_at(&mut window, at, (u64::MAX, self.file_len()))? {
                Found::Intact { len, .. } => {
                    at = (at.0 + 1, at.1 + len);
                    continue;
                }
                Found::BadBody { .. } => ReasonCode::CorruptRecordBody,
                Found::Nothing(reason) => reason,
            };
            let header = self.header_at(&mut window, at.1)?;
            let mut behind = self.look_behind(&mut window, at, header.as_ref(), written, &ends)?;
            if matches!(behind, Behind::Nothing) {
                let end = finished_at.filter(|&end| has_space(at, header.as_ref(), end));
                behind = end.map_or(behind, Behind::End);
            }
            match behind {
                Behind::Record(next) => {
                    is_damaged = true;
                    at = next;
                }
                Behind::End(end) => {
                    is_damaged = true;
                    // The record there can be a part of a message that a crash has cut off. Then the ones before it end earlier,
                    // and more can follow.
                    at = (end.0, self.survey(at, end)?.end_byte);
                    if at == end {
                        break ReasonCode::TornTail;
                    }
                }
                Behind::Nothing => {
                    let len = header.map_or(MIN_RECORD_BYTES, |header| header.len);
                    let last_end = self.file_len().min(*end_range(written).end());
                    let is_cut_off = at.1 + len > last_end;
                    break if is_cut_off {
                        ReasonCode::TornTail
                    } else {
                        reason
                    };
                }
            }
        };

        let record_count = at.0 - first.0;
        if cut_at_damage || !is_damaged {
            let mut scan = prefix?;
            if !is_damaged {
                scan.tail_reason = Some(tail_reason);
            }
            scan.written_end = written;
            scan.records_behind = (record_count - scan.record_count).max(1);
            return Ok(scan);
        }
        // All later starts walk through the finished segment like this, so they find the same.
        let survey = self.survey(first, at)?;
        let count = |n: u64| u32::try_from(n).map_err(|_| StorageError::SegmentFull);
        let mut footer = self.footer_for(count(record_count)?);
        let stored = stored.filter(|stored| {
            self.records_end() == at.1 && stored.record_count == footer.record_count
        });
        let given_up = stored.map_or(0, |stored| stored.damaged_records);
        footer.damaged_records = count(survey.damaged_records())?.max(given_up);
        Ok(RecoveryScan {
            header: *self.header(),
            footer: Some(footer),
            record_count,
            max_timestamp_ms: survey.max_timestamp_ms,
            last_seq: footer.last_seq,
            clean: false,
            tail_reason: Some(tail_reason),
            valid_end: at.1,
            written_end: stored.map_or(written.max(at.1), |_| at.1),
            records_behind: 1,
            anchors: survey.anchors,
            damaged: survey.damaged,
            stale_footer: stored != Some(footer),
            stale_header: false,
            covers: None,
        })
    }

    /// Looks for a place behind the record at `at` that is certain, although that record cannot be read.
    /// `header` is its header, if that is intact. `written` is where the last byte of the segment ends that is
    /// not zero, and `ends` are the [`SegmentReader::possible_ends`] there.
    ///
    /// A message can contain anything, also a whole record. So nothing counts that may lie inside the record
    /// at `at`, or that leaves too little space for the records before it.
    fn look_behind(
        &self,
        window: &mut Window,
        at: Position,
        header: Option<&Header>,
        written: u64,
        ends: &[PossibleEnd],
    ) -> Result<Behind, StorageError> {
        // A record in the place of another one says nothing about where that one ends.
        let is_own = header.map_or(true, |header| header.offset == Some(at.0));
        let min_len = header.map_or(MIN_RECORD_BYTES, |header| header.min_len);
        for last in ends {
            let Some(before) = last.start.checked_sub(at.1) else {
                continue;
            };
            if before == 0 && is_own && last.end - last.start >= min_len {
                return Ok(Behind::End((at.0 + 1, last.end)));
            }
            // If the header of the last record is damaged too, it can still be the next one.
            let is_next = || is_own && header.is_some_and(|header| header.len == before);
            let records = match last.offset {
                Some(offset) => offset.saturating_sub(at.0),
                None => u64::from(is_next()),
            };
            if has_space(at, header, (at.0 + records, last.start)) {
                return Ok(Behind::End((at.0 + records + 1, last.end)));
            }
        }
        let Some(header) = header else {
            return Ok(Behind::Nothing);
        };
        let next = (at.0 + 1, at.1 + header.len);
        if is_own && end_range(written).contains(&next.1) && next.1 <= self.file_len() {
            return Ok(Behind::End(next));
        }
        let follower = self.header_at(window, next.1)?;
        Ok(match follower.and_then(|header| header.offset) {
            Some(offset) if offset == next.0 => Behind::Record(next),
            _ => Behind::Nothing,
        })
    }

    /// The places where the last record may end, if the last byte that is not zero ends at `written`.
    fn possible_ends(&self, written: u64) -> Result<Vec<PossibleEnd>, StorageError> {
        let first = self.first_position().1;
        let mut window = Window::new((first, self.file_len()), true);
        let mut ends: Vec<PossibleEnd> = Vec::new();
        let footer = self.footer_for(0).encode();
        for end in end_range(written).rev() {
            if end > self.file_len() || end < first + MIN_RECORD_BYTES {
                continue;
            }
            // If the footer starts here, or what a crash has left of it, the last record ends here. Behind that, a number in the
            // footer looks like the length of a record, for example the id of the segment.
            let behind = window.get(self, end, written.clamp(end, end + FOOTER_START_BYTES))?;
            if behind.len() >= 4 && footer.starts_with(behind) {
                ends.retain(|end| end.offset.is_some());
            }
            let len = window.get(self, end - TOTAL_LEN_BYTES, end)?;
            let len = u64::from(u32::from_le_bytes([len[0], len[1], len[2], len[3]]));
            if (MIN_RECORD_BYTES..=end - first).contains(&len) {
                let start = end - len;
                let header = self.header_at(&mut window, start)?;
                let found = header.and_then(|header| Some((header.len, header.offset?)));
                let offset = match found {
                    Some((found, offset)) if found == len => Some(offset),
                    // A whole record starts there, and ends somewhere else.
                    Some((_, offset)) if self.is_intact(&mut window, (offset, start))? => continue,
                    _ => None,
                };
                ends.push(PossibleEnd { end, start, offset });
            }
        }
        Ok(ends)
    }

    /// Whether the record at `at` is whole.
    fn is_intact(&self, window: &mut Window, at: Position) -> Result<bool, StorageError> {
        let found = self.look_at(window, at, (u64::MAX, self.file_len()))?;
        Ok(matches!(found, Found::Intact { .. }))
    }

    /// The header at `start`, if there is an intact one.
    fn header_at(&self, window: &mut Window, start: u64) -> Result<Option<Header>, StorageError> {
        let end = self.file_len().min(start.saturating_add(HEAD_BYTES));
        if start >= end {
            return Ok(None);
        }
        let head = window.get(self, start, end)?;
        let Ok(len) = codec::decoded_len(head) else {
            return Ok(None);
        };
        let tag = if has_post_header_prefix_field(head[header_offsets::FLAGS]) {
            u16::from_le_bytes([head[RECORD_HEADER_LEN], head[RECORD_HEADER_LEN + 1]])
        } else {
            0
        };
        let mut seq = [0; 8];
        seq.copy_from_slice(&head[header_offsets::SEQ..header_offsets::SEQ + 8]);
        let index = u64::from_le_bytes(seq).checked_sub(self.header().base_seq.get());
        Ok(Some(Header {
            len: len as u64,
            min_len: len as u64 - u64::from(tag),
            offset: index.and_then(|index| self.header().base_offset.get().checked_add(index)),
        }))
    }

    /// Where the record before the offset `next` ends, in a segment that has no footer any more: at the place of
    /// the footer, or closer to the end of the file if that was cut off.
    fn find_last_record(&self, next: u64) -> Result<Option<u64>, StorageError> {
        let first = self.first_position();
        let mut window = Window::new((first.1, self.file_len()), true);
        if next > first.0 {
            for end in (self.records_end()..=self.file_len()).rev() {
                let last = self.step_back(&mut window, first.0, (next, end))?;
                if last.is_some() {
                    return Ok(Some(end));
                }
            }
        }
        Ok(None)
    }

    /// Reads the records up to the position `end`, except for the `damaged` ones, which must be all that there
    /// are.
    pub(crate) fn intact_records(
        &self,
        damaged: &[DamagedRange],
        end: u64,
    ) -> Result<Vec<OwnedRecord>, StorageError> {
        let mut records = Vec::new();
        let mut from = self.first_position();
        let gaps = damaged
            .iter()
            .map(|range| (range.start_byte, (range.to, range.end_byte)));
        for (end, next) in gaps.chain([(end, from)]) {
            if self.header().is_compacted() {
                self.scan_compacted_range(from, end, 0, |record| {
                    records.push(record);
                    true
                })?;
            } else {
                let start = Offset::new(from.0);
                records.extend(self.scan_range(from.1, start, end, usize::MAX, None)?);
            }
            from = next;
        }
        Ok(records)
    }

    /// Rebuilds the entries of a finished segment's time index (#772), the same ones that
    /// [`crate::tindex::build_anchors`] makes from the timestamps: for every `stride_records`th record its
    /// offset and the highest timestamp before it. `end` is where the segment's records end. Damaged records
    /// have no timestamp, but an entry like any other.
    pub(crate) fn time_anchors(
        &self,
        end: Position,
        stride_records: u32,
    ) -> Result<Vec<(u64, u64)>, StorageError> {
        let stride = u64::from(stride_records.max(1));
        let start = self.first_position();
        let mut anchors = Vec::new();
        let mut next_anchor = start.0;
        let mut highest = 0;
        self.walk_records(start, end, |_, (after, _), timestamp_ms| {
            while next_anchor < after {
                anchors.push((next_anchor, highest));
                next_anchor += stride;
            }
            highest = highest.max(timestamp_ms);
        })?;
        while next_anchor < end.0 {
            anchors.push((next_anchor, highest));
            next_anchor += stride;
        }
        Ok(anchors)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::InMemoryFile;
    use crate::segment::{SegmentWriter, SEGMENT_INDEX_STRIDE_BYTES};
    use crate::sim::{seeds, SplitMix64};
    use ironbus_core::codec::RecordView;
    use ironbus_core::segment::SegmentHeader;
    use ironbus_core::types::{Offset, RecordFlags, Seq};
    use std::sync::Arc;

    const BASE_OFFSET: u64 = 100;
    const BASE_SEQ: u64 = 40;

    /// A finished segment, as a file image that a test can damage.
    #[derive(Clone)]
    struct Image {
        bytes: Vec<u8>,
        /// Where each record starts, and at last where the last one ends.
        starts: Vec<u64>,
        timestamps: Vec<u64>,
        base_seq: u64,
    }

    impl Image {
        /// A segment with one record per length in `payloads`. They take turns in being plain, having a key
        /// and headers, a subject, or a stream tag.
        fn new(payloads: &[usize]) -> Image {
            Image::numbered(7, BASE_SEQ, payloads)
        }

        /// The same with this id and this sequence of its first record.
        fn numbered(segment_id: u64, base_seq: u64, payloads: &[usize]) -> Image {
            let file = Arc::new(InMemoryFile::new());
            let header = SegmentHeader {
                segment_id,
                base_seq: Seq::new(base_seq),
                base_offset: Offset::new(BASE_OFFSET),
                created_unix_ms: 0,
                flags: 0,
                key: None,
            };
            let mut writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
            let mut starts = Vec::new();
            let mut timestamps = Vec::new();
            for (i, &len) in (0u64..).zip(payloads) {
                let payload = vec![b'a' + (i % 26) as u8; len];
                let record = RecordView {
                    seq: Seq::new(base_seq + i),
                    timestamp_ms: 1_000 + SplitMix64::new(i).next_u64() % 500,
                    flags: RecordFlags::EMPTY,
                    key: if i % 4 == 1 { b"a key" } else { b"" },
                    headers: if i % 4 == 1 { b"some headers" } else { b"" },
                    payload: &payload,
                };
                starts.push(writer.write_pos());
                timestamps.push(record.timestamp_ms);
                match i % 4 {
                    2 => writer.append_with_subject(&record, b"orders.new"),
                    3 => writer.append_with_stream_tag(&record, b"orders"),
                    _ => writer.append(&record),
                }
                .unwrap();
            }
            starts.push(writer.write_pos());
            writer.seal().unwrap();
            Image {
                bytes: file.snapshot(),
                starts,
                timestamps,
                base_seq,
            }
        }

        fn records(&self) -> usize {
            self.timestamps.len()
        }

        fn position(&self, record: usize) -> Position {
            (BASE_OFFSET + record as u64, self.starts[record])
        }

        fn frame(&self, record: usize) -> std::ops::Range<usize> {
            usize::try_from(self.starts[record]).unwrap()
                ..usize::try_from(self.starts[record + 1]).unwrap()
        }

        fn reader(&self) -> SegmentReader<InMemoryFile> {
            SegmentReader::open(InMemoryFile::from_bytes(self.bytes.clone())).unwrap()
        }

        /// What a survey of the whole segment finds.
        fn survey(&self) -> (Vec<Position>, Vec<DamagedRange>) {
            let reader = self.reader();
            let end = (BASE_OFFSET + self.records() as u64, reader.records_end());
            let survey = reader.survey(reader.first_position(), end).unwrap();
            assert_eq!(survey.end_byte, end.1);
            (survey.anchors, survey.damaged)
        }

        fn flip(&mut self, byte: usize, bit: u64) {
            self.bytes[byte] ^= 1 << bit;
        }

        /// The segment before it is finished: without its footer, but with room for more records.
        fn unfinished(&self, room: usize) -> Image {
            let mut image = self.clone();
            let end = self.frame(self.records() - 1).end;
            image.bytes.truncate(end);
            image.bytes.resize(end + room, 0);
            image
        }

        /// What recovery finds if this is the newest segment of the log. If it finishes the segment, all later starts must find
        /// the same.
        fn scan_newest(&self) -> RecoveryScan {
            let scan = |image: &Image| {
                let reader = image.reader();
                let scan = reader.scan_newest(reader.scan_recovery(), false);
                scan.unwrap()
            };
            let found = scan(self);
            if let Some(footer) = found.footer {
                let mut image = self.clone();
                let end = usize::try_from(found.valid_end).unwrap();
                image.bytes.truncate(end);
                image.bytes.extend(footer.encode());
                let finished = image.reader().scan_finished(None).unwrap();
                for next in [scan(&image), finished.unwrap()] {
                    assert_eq!((next.footer, &next.damaged), (Some(footer), &found.damaged));
                    assert_eq!(next.valid_end, found.valid_end);
                }
            }
            found
        }

        /// Checks that recovery finds all records but the ones in `lost`, and nothing behind them.
        fn check_newest(&self, lost: &[(usize, usize)]) {
            let scan = self.scan_newest();
            assert_eq!(runs(&scan.damaged), lost);
            let end = (scan.record_count, scan.valid_end);
            assert_eq!(end, (self.records() as u64, self.starts[self.records()]));
            assert_eq!(scan.tail_loss(), None);
            assert_eq!(scan.has_new_damage(), !lost.is_empty());
            let damaged = lost.iter().map(|(from, to)| to - from).sum::<usize>();
            let footer = scan.footer.map(|footer| {
                let last_seq = self.base_seq + scan.record_count - 1;
                assert_eq!(footer.last_seq.get(), last_seq);
                (u64::from(footer.record_count), footer.damaged_records)
            });
            let expected = (scan.record_count, u32::try_from(damaged).unwrap());
            assert_eq!(footer, (damaged > 0).then_some(expected));
        }

        /// Checks that recovery finds the first `count` records but the ones in `lost`, and that a crash has cut off the next one.
        fn check_cut_off(&self, count: usize, lost: &[(usize, usize)]) {
            let scan = self.scan_newest();
            assert_eq!(runs(&scan.damaged), lost);
            let end = (scan.record_count, scan.valid_end);
            assert_eq!(end, (count as u64, self.starts[count]));
            assert!(!scan.tail_loss().unwrap().is_data_loss());
        }
    }

    /// The runs of records in `damaged`, as numbers of records in the segment.
    fn runs(damaged: &[DamagedRange]) -> Vec<(usize, usize)> {
        let number = |offset: u64| usize::try_from(offset - BASE_OFFSET).unwrap();
        damaged
            .iter()
            .map(|range| (number(range.from), number(range.to)))
            .collect()
    }

    /// Checks a survey of `image` against what must be lost: every record whose bytes are not those of
    /// `intact` any more, and those between two that the walk can step over neither from the front nor from
    /// the back.
    fn check(intact: &Image, image: &Image) {
        let same =
            |bytes: std::ops::Range<usize>| intact.bytes[bytes.clone()] == image.bytes[bytes];
        let head = |record: usize| {
            let start = image.frame(record).start;
            let tagged = record % 4 >= 2;
            start..start + RECORD_HEADER_LEN + if tagged { RECORD_SUBJECT_LEN_PREFIX } else { 0 }
        };
        let from_front = |record: &usize| same(head(*record));
        let from_back = |record: &usize| {
            let end = image.frame(*record).end;
            from_front(record) && same(end - 4..end)
        };
        let all = 0..image.records();
        let front = all.clone().find(|record| !from_front(record));
        let back = all.clone().rev().find(|record| !from_back(record));
        let lost = |record: usize| {
            !same(image.frame(record))
                || matches!((front, back), (Some(front), Some(back)) if (front..=back).contains(&record))
        };
        let mut expected: Vec<(usize, usize)> = Vec::new();
        for record in all.filter(|&record| lost(record)) {
            match expected.last_mut() {
                Some(run) if run.1 == record => run.1 = record + 1,
                _ => expected.push((record, record + 1)),
            }
        }

        let (anchors, damaged) = image.survey();
        assert_eq!(runs(&damaged), expected);
        for (range, &(from, to)) in damaged.iter().zip(&expected) {
            assert_eq!(range.segment_id, 7);
            assert_eq!((range.from, range.start_byte), image.position(from));
            assert_eq!((range.to, range.end_byte), image.position(to));
        }
        for record in 0..image.records() {
            let at = image.position(record);
            let anchored = anchors.contains(&at);
            assert!(!(lost(record) && anchored), "no read may start at damage");
            if !lost(record) && (record == 0 || lost(record - 1)) {
                assert!(
                    anchored,
                    "record {record} follows damage or starts the segment"
                );
            }
        }
        assert!(anchors
            .iter()
            .all(|at| (0..image.records()).any(|record| image.position(record) == *at)));
    }

    #[test]
    fn an_intact_segment_has_an_anchor_every_few_kib_and_no_damage() {
        let image = Image::new(&(0..200).map(|i| i * 7).collect::<Vec<_>>());
        let (anchors, damaged) = image.survey();
        assert_eq!(damaged, []);
        assert_eq!(anchors[0], image.position(0));
        assert!(anchors.len() > 20 && anchors.len() < 60);
        for pair in anchors.windows(2) {
            assert!(pair[1].1 - pair[0].1 >= SEGMENT_INDEX_STRIDE_BYTES);
            assert!(pair[1].1 - pair[0].1 < SEGMENT_INDEX_STRIDE_BYTES + 2_000);
        }
        check(&image, &image);
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_flipped_bit_costs_one_record_wherever_it_is() {
        let intact = Image::new(&[5, 0, 30, 12, 1, 70, 3, 40]);
        for record in 0..intact.records() {
            for byte in intact.frame(record) {
                for bit in 0..8 {
                    let mut image = intact.clone();
                    image.flip(byte, bit);
                    let (_, damaged) = image.survey();
                    assert_eq!(
                        runs(&damaged),
                        [(record, record + 1)],
                        "byte {byte} bit {bit}"
                    );
                    check(&intact, &image);
                }
            }
        }
    }

    #[test]
    fn the_reason_names_the_part_that_is_damaged() {
        let intact = Image::new(&[50, 50]);
        let start = intact.frame(0).start;
        for (byte, reason) in [
            (start + 20, ReasonCode::CorruptRecordHeader),
            (start + 60, ReasonCode::CorruptRecordBody),
        ] {
            let mut image = intact.clone();
            image.flip(byte, 0);
            assert_eq!(image.survey().1[0].reason, reason);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn several_flipped_bits_cost_no_more_than_they_must() {
        let intact = Image::new(&(0..30).map(|i| i * 11 % 90).collect::<Vec<_>>());
        let from = intact.starts[0];
        let len = intact.starts[intact.records()] - from;
        for seed in seeds(0..4_000) {
            let mut image = intact.clone();
            let mut rng = SplitMix64::new(seed);
            for _ in 0..2 + seed % 4 {
                let random = rng.next_u64();
                let byte = usize::try_from(from + random % len).unwrap();
                image.flip(byte, random >> 61);
            }
            check(&intact, &image);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_walk_over_many_windows_finds_the_same() {
        // 3 MB in records of up to 90 KiB, a few of which are larger than the window.
        let mut rng = SplitMix64::new(seeds(0..1).start);
        let mut payloads: Vec<usize> = (0..60)
            .map(|_| usize::try_from(rng.next_u64() % 90_000).unwrap())
            .collect();
        payloads[20] = 300_000;
        payloads[41] = 262_144;
        let intact = Image::new(&payloads);
        for seed in seeds(0..60) {
            let mut image = intact.clone();
            for _ in 0..=(seed % 3) {
                // Every other time in the header, which is a small part of records this large.
                let random = rng.next_u64();
                let frame = image.frame(usize::try_from(random % 60).unwrap());
                let part = if random >> 63 == 0 {
                    RECORD_HEADER_LEN
                } else {
                    frame.len()
                };
                let byte = frame.start + usize::try_from((random >> 8) % part as u64).unwrap();
                image.flip(byte, (random >> 40) % 8);
            }
            check(&intact, &image);
        }
    }

    #[test]
    fn a_lost_page_costs_the_records_in_it() {
        let intact = Image::new(&[200; 100]);
        for page in 1..5 {
            let mut image = intact.clone();
            image.bytes[page * 4096..(page + 1) * 4096].fill(0);
            check(&intact, &image);
            assert_eq!(image.survey().1.len(), 1);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_file_that_lost_its_end_ends_with_damage() {
        let intact = Image::new(&[60; 20]);
        for len in SEGMENT_HEADER_LEN..intact.bytes.len() {
            let mut image = intact.clone();
            image.bytes.truncate(len);
            let left = (0..20)
                .take_while(|&record| image.frame(record).end + 32 <= len)
                .count();
            let expected: &[_] = if left < 20 { &[(left, 20)] } else { &[] };
            assert_eq!(runs(&image.survey().1), expected, "{len} bytes left");
        }
    }

    #[test]
    fn a_walk_between_two_known_places_stays_between_them() {
        let mut image = Image::new(&[40; 12]);
        // Broken headers in records 2, 5 and 9.
        for record in [2, 5, 9] {
            let byte = image.frame(record).start + 10;
            image.flip(byte, 3);
        }
        let reader = image.reader();
        let walk = |from: usize, to: usize| {
            let mut intact = Vec::new();
            let damaged = reader
                .walk_records(image.position(from), image.position(to), |at, _, _| {
                    intact.push(at);
                })
                .unwrap();
            (runs(&damaged), intact.len())
        };
        assert_eq!(walk(0, 12), (vec![(2, 10)], 4));
        assert_eq!(walk(0, 4), (vec![(2, 3)], 3));
        assert_eq!(walk(3, 9), (vec![(5, 6)], 5));
        assert_eq!(walk(3, 10), (vec![(5, 10)], 2));
        assert_eq!(walk(6, 9), (vec![], 3));
        assert_eq!(walk(9, 10), (vec![(9, 10)], 0));
        assert_eq!(walk(4, 4), (vec![], 0));
    }

    /// A message can contain what looks like the next record. The walk must never take it for one.
    #[test]
    fn a_record_inside_a_message_is_never_taken_for_the_next_one() {
        fn record(seq: u64, payload: &[u8]) -> RecordView<'_> {
            RecordView {
                seq: Seq::new(seq),
                timestamp_ms: seq,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload,
            }
        }
        let file = Arc::new(InMemoryFile::new());
        let header = SegmentHeader {
            segment_id: 7,
            base_seq: Seq::new(0),
            base_offset: Offset::new(0),
            created_unix_ms: 0,
            flags: 0,
            key: None,
        };
        let mut planted = Vec::new();
        for seq in 2..4 {
            codec::encode(&record(seq, b"planted"), &mut planted).unwrap();
        }
        let mut writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
        let mut starts = Vec::new();
        let payloads = [b"first", planted.as_slice(), b"third", b"fourth", b"fifth"];
        for (seq, payload) in (0..).zip(payloads) {
            starts.push(writer.write_pos());
            writer.append(&record(seq, payload)).unwrap();
        }
        let end = (5, writer.write_pos());
        writer.seal().unwrap();

        let survey = |broken: &[usize]| {
            let mut bytes = file.snapshot();
            for &record in broken {
                bytes[usize::try_from(starts[record]).unwrap() + 30] ^= 1;
            }
            let reader = SegmentReader::open(InMemoryFile::from_bytes(bytes)).unwrap();
            let mut intact = Vec::new();
            let damaged = reader
                .walk_records(reader.first_position(), end, |at, _, _| intact.push(at))
                .unwrap();
            let damaged: Vec<_> = damaged.iter().map(|range| (range.from, range.to)).collect();
            assert!(intact
                .iter()
                .all(|at| starts[usize::try_from(at.0).unwrap()] == at.1));
            (damaged, intact.len())
        };
        assert_eq!(survey(&[1]), (vec![(1, 2)], 4));
        assert_eq!(survey(&[1, 2]), (vec![(1, 3)], 3));
        assert_eq!(survey(&[1, 3]), (vec![(1, 4)], 2));
    }

    #[test]
    fn the_time_anchors_are_those_of_the_append_path() {
        let image = Image::new(&[10; 57]);
        let end = image.position(57);
        for stride in [1, 2, 5, 10, 56, 57, 100] {
            let built =
                crate::tindex::build_anchors(image.timestamps.iter().copied(), BASE_OFFSET, stride);
            assert_eq!(image.reader().time_anchors(end, stride).unwrap(), built);
        }
    }

    /// A footer that belongs to another segment or contradicts itself is as good as none. One that fits says how
    /// many damaged records are known, and as many or fewer are nothing new.
    #[test]
    fn a_footer_counts_if_it_fits() {
        let mut image = Image::new(&[10; 20]);
        let intact = image.reader().stored_footer().unwrap().unwrap();
        for record in [5, 11] {
            let byte = image.frame(record).start + 50;
            image.flip(byte, 0);
        }
        image.timestamps.remove(11);
        image.timestamps.remove(5);
        let highest = image.timestamps.iter().copied().max();
        let scan = |footer: SegmentFooter, next_base| {
            let mut image = image.clone();
            let at = image.bytes.len() - SEGMENT_FOOTER_LEN;
            image.bytes[at..].copy_from_slice(&footer.encode());
            image.reader().scan_finished(next_base).unwrap()
        };

        let mut foreign = intact;
        foreign.segment_id += 1;
        let mut wrong = intact;
        wrong.last_seq = Seq::new(intact.last_seq.get() + 1);
        for footer in [foreign, wrong] {
            assert!(scan(footer, None).is_none());
            let scan = scan(footer, Some(BASE_OFFSET + 20)).unwrap();
            let expected = SegmentFooter {
                damaged_records: 2,
                ..intact
            };
            assert_eq!(scan.footer, Some(expected));
            assert!(scan.has_new_damage());
        }
        // Another record in front of the footer would be overwritten by the new one.
        let mut short = intact;
        short.record_count -= 1;
        short.last_seq = Seq::new(intact.last_seq.get() - 1);
        assert!(scan(short, None).is_none());

        for (known, new) in [(0, true), (1, true), (2, false), (3, false)] {
            let footer = SegmentFooter {
                damaged_records: known,
                ..intact
            };
            let scan = scan(footer, None).unwrap();
            assert_eq!(scan.footer.unwrap().damaged_records, known.max(2));
            assert_eq!((scan.has_new_damage(), scan.is_flawed()), (new, true));
            assert_eq!(Some(scan.max_timestamp_ms), highest);
        }
    }

    #[test]
    fn a_damaged_footer_is_no_new_damage() {
        let mut image = Image::new(&[10; 20]);
        let intact = image.reader().stored_footer().unwrap().unwrap();
        let end = image.frame(19).end;
        image.flip(end, 0);
        let scan = image.reader().scan_finished(Some(BASE_OFFSET + 20));
        let scan = scan.unwrap().unwrap();
        assert_eq!((scan.footer, scan.damaged.len()), (Some(intact), 0));
        assert_eq!((scan.has_new_damage(), scan.is_flawed()), (false, true));
    }

    /// The records behind one with a damaged header can only be reached from the end, so that has to be found
    /// without the footer too, however much is left of it.
    #[test]
    fn damage_costs_no_more_if_the_footer_is_gone() {
        let mut image = Image::new(&[10; 20]);
        let header = image.frame(5).start;
        image.flip(header, 0);
        let end = image.frame(19).end;
        image.flip(end, 0);
        for left in 0..=SEGMENT_FOOTER_LEN {
            let mut bytes = image.bytes[..end + left].to_vec();
            for _ in 0..2 {
                let reader = SegmentReader::open(InMemoryFile::from_bytes(bytes.clone())).unwrap();
                let scan = reader.scan_finished(Some(BASE_OFFSET + 20));
                let scan = scan.unwrap().unwrap();
                assert_eq!(runs(&scan.damaged), [(5, 6)], "{left} bytes left");
                assert_eq!(scan.valid_end, end as u64);
                bytes[end..].fill(0);
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_flipped_bit_in_the_newest_segment_costs_one_record_wherever_it_is() {
        let intact = Image::new(&[5, 0, 30, 12, 1, 70, 3, 40]);
        for room in [0, 5_000] {
            let intact = intact.unfinished(room);
            intact.check_newest(&[]);
            for record in 0..intact.records() {
                for byte in intact.frame(record) {
                    for bit in 0..8 {
                        let mut image = intact.clone();
                        image.flip(byte, bit);
                        image.check_newest(&[(record, record + 1)]);
                    }
                }
            }
        }
    }

    /// A sector that has gone bad rarely ends where a record does.
    #[test]
    fn damage_across_two_records_of_the_newest_segment_costs_these_two() {
        let intact = Image::new(&[60; 9]).unfinished(100);
        for record in 0..8 {
            let border = intact.frame(record).end;
            for (before, after) in [(1, 1), (5, 3), (40, 40), (60, 90)] {
                let mut image = intact.clone();
                image.bytes[border - before..border + after].fill(0xff);
                image.check_newest(&[(record, record + 2)]);
            }
        }
    }

    /// Nothing says how many records the newest segment has. Whatever is damaged in it, though, it costs no more
    /// than in a finished one if the last record can be found from the end, and nothing passes for a record that
    /// is none.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn several_damaged_records_in_the_newest_segment_cost_no_more_than_they_must() {
        let intact = Image::new(&(0..30).map(|i| i * 11 % 90).collect::<Vec<_>>());
        let from = intact.starts[0];
        let len = intact.starts[30] - from;
        let mut cut_off = 0;
        let seeds = seeds(0..4_000);
        let count = seeds.end - seeds.start;
        for seed in seeds {
            let mut image = intact.clone();
            let mut rng = SplitMix64::new(seed);
            for _ in 0..2 + seed % 4 {
                let random = rng.next_u64();
                let byte = usize::try_from(from + random % len).unwrap();
                image.flip(byte, random >> 61);
            }
            let (_, mut lost) = image.survey();
            let image = image.unfinished(usize::try_from(seed % 3 * 70).unwrap());
            let scan = image.scan_newest();
            let end = BASE_OFFSET + scan.record_count;
            if scan.record_count == 30 {
                assert_eq!(scan.tail_loss(), None);
            } else {
                let frame = image.frame(29);
                assert_ne!(image.bytes[frame.clone()], intact.bytes[frame]);
                // Everything from the first record on that nothing certain comes behind.
                assert_eq!(scan.tail_loss().unwrap().byte_offset_start, scan.valid_end);
                let mut damaged = lost.iter_mut();
                let tail = damaged.find(|range| (range.from..range.to).contains(&end));
                let tail = tail.unwrap();
                (tail.to, tail.end_byte) = (end, scan.valid_end);
                tail.records = tail.to - tail.from;
                lost.retain(|range| range.from < end);
                cut_off += 1;
            }
            assert_eq!(scan.damaged, lost, "seed {seed}");
        }
        assert!((1..count / 20).contains(&cut_off), "{cut_off} of {count}");
    }

    /// The last record may be cut off by a crash. Damage before it is still told apart from that if its header
    /// says where to go on. If the header is damaged too, the end of the records can only be found if not more
    /// than a few bytes were written behind it.
    #[test]
    fn a_record_that_is_cut_off_behind_damage_costs_nothing_else() {
        let intact = Image::new(&[60; 7]);
        let last = intact.frame(6);
        for byte in [10, 50] {
            let mut image = intact.clone();
            let at = image.frame(2).start + byte;
            image.flip(at, 0);
            // The last bytes of a record can be zeros, so that nobody misses them.
            for end in last.start + 1..last.end - 3 {
                for room in [0, 200] {
                    let mut image = image.clone();
                    image.bytes.truncate(end);
                    image.bytes.resize(end + room, 0);
                    let scan = image.scan_newest();
                    let loss = scan.tail_loss().unwrap();
                    let few = loss.byte_offset_end <= (last.start + SEGMENT_FOOTER_LEN) as u64;
                    let expected: (_, &[_]) = if byte == 50 || few {
                        (6, &[(2, 3)])
                    } else {
                        (2, &[])
                    };
                    let found = (scan.record_count, &runs(&scan.damaged)[..]);
                    assert_eq!(found, expected, "cut off at {end}");
                    let count = usize::try_from(scan.record_count).unwrap();
                    assert_eq!(loss.byte_offset_start, image.starts[count]);
                    assert!(loss.byte_offset_end <= end as u64);
                    assert_eq!(loss.is_data_loss(), count < 6);
                }
            }
        }
    }

    /// A record that is cut off is no loss, whether there is room for more records behind it or not.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_record_that_is_cut_off_is_no_damage() {
        let intact = Image::new(&[60, 5, 60]);
        let last = intact.frame(2);
        for room in [0, 5_000] {
            for end in last.start + 1..last.end - 3 {
                let mut image = intact.clone();
                image.bytes.truncate(end);
                image.bytes.resize(end + room, 0);
                let scan = image.scan_newest();
                assert_eq!((scan.record_count, scan.valid_end), (2, intact.starts[2]));
                assert!(scan.damaged.is_empty() && !scan.has_new_damage());
                let loss = scan.tail_loss().unwrap();
                assert_eq!(loss.reason_code, ReasonCode::TornTail, "cut off at {end}");
                assert!(loss.byte_offset_end <= end as u64);
            }
            // If its header is damaged too, there may have been a whole one.
            let mut image = intact.unfinished(room);
            image.flip(last.start + 10, 0);
            image.bytes[last.end - 20..last.end].fill(0);
            let loss = image.scan_newest().tail_loss().unwrap();
            assert_eq!(loss.reason_code, ReasonCode::CorruptRecordHeader);
        }
    }

    /// A message that a crash has cut off right behind a record inside it does not end there.
    #[test]
    fn a_record_inside_a_message_does_not_end_the_newest_segment() {
        fn record(seq: u64, payload: &[u8]) -> RecordView<'_> {
            RecordView {
                seq: Seq::new(seq),
                timestamp_ms: seq,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload,
            }
        }
        let scan = |bytes: &[u8]| {
            let reader = SegmentReader::open(InMemoryFile::from_bytes(bytes.to_vec())).unwrap();
            reader.scan_newest(reader.scan_recovery(), false).unwrap()
        };
        for (before, planted_seq) in [0, 60, 200]
            .into_iter()
            .flat_map(|n| (0..12).map(move |seq| (n, seq)))
        {
            let mut message = vec![1; before];
            codec::encode(&record(planted_seq, b"planted"), &mut message).unwrap();
            let cut = message.len();
            message.extend([1; 90]);
            let file = Arc::new(InMemoryFile::new());
            let header = SegmentHeader {
                segment_id: 7,
                base_seq: Seq::new(0),
                base_offset: Offset::new(0),
                created_unix_ms: 0,
                flags: 0,
                key: None,
            };
            let mut writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
            writer.append(&record(0, b"first")).unwrap();
            writer.append(&record(1, b"second")).unwrap();
            let start = writer.write_pos();
            writer.append(&record(2, &message)).unwrap();
            writer.sync().unwrap();
            let mut bytes = file.snapshot();
            let header = usize::try_from(start).unwrap();
            bytes.truncate(header + RECORD_HEADER_LEN + cut);
            let found = scan(&bytes);
            assert_eq!((found.record_count, found.valid_end), (2, start));
            assert!(found.damaged.is_empty());
            let loss = found.tail_loss().unwrap();
            assert_eq!(loss.reason_code, ReasonCode::TornTail);

            // If the header is damaged too, nothing says how long the message is. Then the number of the record
            // inside it must at least go with the space before it.
            bytes[header + 10] ^= 1;
            let space = (RECORD_HEADER_LEN + before) as u64;
            let records = if (3..=2 + space / MIN_RECORD_BYTES).contains(&planted_seq) {
                planted_seq + 1
            } else {
                2
            };
            assert_eq!(scan(&bytes).record_count, records);
        }
    }

    /// A message can also contain a part of its own stream. So a record in it can be one that comes behind a damaged one, but
    /// there are more records between them than that.
    #[test]
    fn a_record_of_the_same_stream_inside_a_message_does_not_end_the_newest_segment() {
        let intact = Image::new(&[60, 60, 60, 60, 60, 60, 400]);
        let last = intact.frame(6).start + 100;
        for planted in 0..6 {
            let mut image = intact.clone();
            image.bytes.copy_within(intact.frame(planted), last);
            image.bytes.truncate(last + intact.frame(planted).len());
            for damaged in 0..6 {
                let mut image = image.clone();
                let at = image.frame(damaged).start + 50;
                image.flip(at, 0);
                image.check_cut_off(6, &[(damaged, damaged + 1)]);
            }
        }
    }

    /// A log that cannot do without a record ends at the damage. All that is behind it counts as lost.
    #[test]
    fn a_log_that_is_cut_at_damage_counts_what_is_behind_it() {
        let intact = Image::new(&[60; 9]).unfinished(500);
        for record in 0..9 {
            for byte in [10, 70] {
                let mut image = intact.clone();
                let at = image.frame(record).start + byte;
                image.flip(at, 0);
                let reader = image.reader();
                let scan = reader.scan_newest(reader.scan_recovery(), true).unwrap();
                assert_eq!(scan.record_count, record as u64);
                assert_eq!((scan.damaged.len(), scan.footer), (0, None));
                let loss = scan.tail_loss().unwrap();
                assert_eq!(loss.byte_offset_start, image.starts[record]);
                assert!(loss.byte_offset_end > image.starts[9] - 4);
                assert_eq!(loss.records_lost_estimate, 9 - record as u64);
                assert!(loss.is_data_loss());
            }
        }
    }

    /// Recovery finishes a segment with damage. If a crash comes before the next segment is there, that one is
    /// still the newest at the next start, and its damage is nothing new.
    #[test]
    fn the_newest_segment_can_be_finished_already() {
        let mut image = Image::new(&[60; 9]).unfinished(0);
        let mut lost = Vec::new();
        for (record, byte) in [(3, 50), (6, 50), (8, 10)] {
            let at = image.frame(record).start + byte;
            image.flip(at, 0);
            lost.push((record, record + 1));
            image.check_newest(&lost);
            let footer = image.scan_newest().footer.unwrap();
            let end = image.frame(8).end;
            image.bytes.truncate(end);
            image.bytes.extend(footer.encode());

            let scan = image.scan_newest();
            assert_eq!((scan.footer, scan.tail_loss()), (Some(footer), None));
            assert_eq!(runs(&scan.damaged), lost);
            assert_eq!((scan.has_new_damage(), scan.is_flawed()), (false, true));
        }
        // The records in the footer have been reported as lost, even if one of them can be read again.
        let at = image.frame(3).start + 50;
        image.flip(at, 0);
        let scan = image.scan_newest();
        assert_eq!(runs(&scan.damaged), lost[1..]);
        assert_eq!(scan.footer.unwrap().damaged_records, 3);
    }

    /// The footer may be there, or a part of it, if the crash came before the next segment. It has some numbers, and each of them
    /// can look like the length of a record that ends in the middle of the footer.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_number_in_the_footer_is_not_the_length_of_a_record() {
        let payloads = [60, 20, 33, 60, 5, 41, 8, 30];
        let plain = Image::new(&payloads);
        let end = plain.starts[8];
        let mut images = Vec::new();
        // A record seems to start where this one does.
        for start in &plain.starts[..8] {
            let (id, last_seq) = (end + 8 - start, end + 16 - start);
            images.push(Image::numbered(id, BASE_SEQ, &payloads));
            images.push(Image::numbered(7, last_seq - 7, &payloads));
        }
        // The number of records is as high as the length of the last one. Once, that looks like the first byte of a footer.
        for count in 100..108 {
            let mut payloads = vec![10; count];
            payloads[count - 1] = 0;
            let rest = Image::new(&payloads).frame(count - 1).len();
            payloads[count - 1] = count - 24 - rest;
            images.push(Image::new(&payloads));
        }
        let check = |intact: &Image, record: usize, byte: usize, left: usize, room: usize| {
            let records = intact.records();
            let found = |scan: &RecoveryScan| (scan.record_count, runs(&scan.damaged));
            let expected = (records as u64, vec![(record, record + 1)]);
            let mut image = intact.clone();
            let at = image.frame(record).start + byte;
            image.flip(at, 0);
            image.bytes.truncate(image.frame(records - 1).end + left);
            image.bytes.resize(image.bytes.len() + room, 0);
            let scan = image.scan_newest();
            assert_eq!(
                found(&scan),
                expected,
                "{left} bytes of the footer are left"
            );

            // Recovery finishes the segment, and the next start must find the same.
            let end = usize::try_from(scan.valid_end).unwrap();
            image.bytes.truncate(end);
            image.bytes.extend(scan.footer.unwrap().encode());
            let scan = image.reader().scan_finished(None).unwrap().unwrap();
            assert_eq!(
                found(&scan),
                expected,
                "{left} bytes of the footer are left"
            );
            assert!(!scan.has_new_damage() && scan.footer == image.scan_newest().footer);
        };
        for image in images {
            let records = image.records();
            for record in records - if records == 8 { 8 } else { 2 }..records {
                for left in 0..=SEGMENT_FOOTER_LEN {
                    for room in [0, 200] {
                        // The header of the record is damaged, or what comes after it.
                        check(&image, record, 10, left, room);
                        check(&image, record, 42, left, room);
                    }
                }
            }
        }
    }

    /// A message can contain anything, also what a footer of this segment starts with.
    #[test]
    fn a_footer_inside_a_message_does_not_end_the_newest_segment() {
        let header = SegmentHeader {
            segment_id: 7,
            base_seq: Seq::new(0),
            base_offset: Offset::new(0),
            created_unix_ms: 0,
            flags: 0,
            key: None,
        };
        let footer = SegmentFooter {
            segment_id: 7,
            last_seq: Seq::new(2),
            record_count: 3,
            damaged_records: 0,
        };
        let footer = footer.encode();
        for len in 4..=24 {
            let file = Arc::new(InMemoryFile::new());
            let mut writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
            let message = [&[1; 30], &footer[..len]].concat();
            for payload in [&b"damaged"[..], b"intact", &message] {
                let record = RecordView {
                    seq: Seq::new(u64::from(writer.record_count())),
                    timestamp_ms: 1,
                    flags: RecordFlags::EMPTY,
                    key: b"",
                    headers: b"",
                    payload,
                };
                writer.append(&record).unwrap();
            }
            writer.sync().unwrap();
            let end = writer.write_pos();
            let mut bytes = file.snapshot();
            bytes[SEGMENT_HEADER_LEN + 10] ^= 1;
            let reader = SegmentReader::open(InMemoryFile::from_bytes(bytes)).unwrap();
            let scan = reader.scan_newest(reader.scan_recovery(), false).unwrap();
            assert_eq!((scan.record_count, scan.valid_end), (3, end), "{len}");
            assert_eq!((scan.damaged.len(), scan.damaged[0].records), (1, 1));
        }
    }

    /// Not even a whole one does if a crash cuts the message off there.
    #[test]
    fn a_footer_inside_a_message_that_is_cut_off_does_not_finish_the_newest_segment() {
        let intact = Image::new(&[60, 60, 60, 400]);
        let end = intact.frame(3).start + 200;
        for count in [1, 3, 4, 5] {
            let footer = intact.reader().footer_for(count).encode();
            let mut image = intact.clone();
            image.bytes.truncate(end);
            image.bytes.extend(footer);
            image.check_cut_off(3, &[]);
            let at = image.frame(1).start + 50;
            image.flip(at, 0);
            image.check_cut_off(3, &[(1, 2)]);
        }
    }

    /// A record in the place of another one is damage like any other, if it is certain what comes behind it.
    #[test]
    fn a_wrong_record_in_the_newest_segment_costs_only_itself() {
        let intact = Image::new(&[60; 9]).unfinished(100);
        let copy = |from: usize, to: usize| {
            let mut image = intact.clone();
            let start = image.frame(to).start;
            image.bytes.copy_within(intact.frame(from), start);
            image
        };
        copy(7, 3).check_newest(&[(3, 4)]);
        copy(3, 7).check_newest(&[(7, 8)]);
        // If the last one is damaged too, no later start can tell where the one behind the wrong one begins.
        let mut image = copy(7, 3);
        let at = image.frame(8).start + 10;
        image.flip(at, 0);
        image.check_newest(&[(3, 9)]);
        let at_the_end = copy(4, 8).reader();
        let scan = at_the_end.scan_newest(at_the_end.scan_recovery(), false);
        let is_refused = matches!(scan, Err(StorageError::RecoveredSequenceMismatch { .. }));
        assert!(is_refused, "{scan:?}");

        // It is no proof that the damaged record before it ends there.
        let mut image = copy(8, 4);
        let at = image.frame(3).start + 50;
        image.flip(at, 0);
        let end = image.frame(4).end;
        image.bytes.truncate(end);
        let scan = image.scan_newest();
        assert_eq!((scan.record_count, scan.damaged.len()), (3, 0));
    }

    /// Damaged records count for the offsets of the anchors, but not for their timestamps.
    #[test]
    fn the_time_anchors_leave_out_damaged_records() {
        let mut image = Image::new(&[10; 30]);
        for record in [0, 11, 12, 13, 14, 15, 29] {
            let byte = image.frame(record).start + 40;
            image.flip(byte, 0);
            image.timestamps[record] = 0;
        }
        for stride in [1, 3, 7] {
            let built =
                crate::tindex::build_anchors(image.timestamps.iter().copied(), BASE_OFFSET, stride);
            let anchors = image.reader().time_anchors(image.position(30), stride);
            assert_eq!(anchors.unwrap(), built);
        }
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn an_encrypted_segment_is_surveyed_without_its_key() {
        use crate::crypto::{AeadKey, SegmentCrypto};
        let file = Arc::new(InMemoryFile::new());
        let crypto = Arc::new(SegmentCrypto::new(5, AeadKey::from_bytes([1; 32])));
        let header = SegmentHeader {
            segment_id: 7,
            base_seq: Seq::new(0),
            base_offset: Offset::new(0),
            created_unix_ms: 0,
            flags: 0,
            key: Some(crypto.info()),
        };
        let writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
        let mut writer = writer.with_crypto(crypto);
        let mut starts = Vec::new();
        for seq in 0..6 {
            starts.push(writer.write_pos());
            let record = RecordView {
                seq: Seq::new(seq),
                timestamp_ms: seq,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: b"a secret",
            };
            writer.append(&record).unwrap();
        }
        let end = (6, writer.write_pos());
        writer.seal().unwrap();
        for at in [10, 40] {
            let mut bytes = file.snapshot();
            bytes[usize::try_from(starts[3]).unwrap() + at] ^= 1;
            let reader = SegmentReader::open(InMemoryFile::from_bytes(bytes)).unwrap();
            let Survey {
                anchors, damaged, ..
            } = reader.survey(reader.first_position(), end).unwrap();
            assert_eq!(anchors, [(0, starts[0]), (4, starts[4])]);
            assert_eq!(damaged.len(), 1);
            assert_eq!((damaged[0].from, damaged[0].to), (3, 4));
        }
    }
}
