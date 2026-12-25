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

use bytes::Bytes;
use ironbus_core::codec;
use ironbus_core::format::{
    header_offsets, RECORD_HEADER_LEN, RECORD_SUBJECT_LEN_PREFIX, SEGMENT_HEADER_LEN,
};

use crate::io::RandomAccessFile;
use crate::loss::ReasonCode;
use crate::segment::{add_anchor, Position, SegmentReader, StorageError};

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
    /// What is wrong with the first damaged record.
    pub reason: ReasonCode,
}

impl DamagedRange {
    /// How many records are damaged.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.to.saturating_sub(self.from)
    }

    /// How many bytes of the segment file they take up.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.end_byte.saturating_sub(self.start_byte)
    }

    /// Appends this range to `ranges`, or extends the last one if this continues it.
    pub(crate) fn add_to(self, ranges: &mut Vec<DamagedRange>) {
        match ranges.last_mut() {
            Some(last) if last.to == self.from => {
                last.to = self.to;
                last.end_byte = self.end_byte;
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

fn to_usize(n: u64) -> Result<usize, StorageError> {
    usize::try_from(n).map_err(|_| StorageError::SegmentFull)
}

/// What a walk finds where a record should start.
enum Found {
    /// The record, intact.
    Intact { len: u64, timestamp_ms: u64 },
    /// The record with an intact header but a damaged body. Its length can be wrong all the same: the length
    /// of a subject or stream tag is not covered by the header's checksum.
    BadBody { len: u64 },
    /// No header of the expected record.
    Nothing(ReasonCode),
}

impl<F: RandomAccessFile> SegmentReader<F> {
    /// The position of the segment's first record.
    pub(crate) fn first_position(&self) -> Position {
        (self.header().base_offset.get(), SEGMENT_HEADER_LEN as u64)
    }

    /// Walks the records from `from` to `to` in order. Calls `intact` with the position and the timestamp of
    /// each record that can be read, and returns the runs of records that cannot.
    pub(crate) fn walk_records(
        &self,
        from: Position,
        to: Position,
        mut intact: impl FnMut(Position, u64),
    ) -> Result<Vec<DamagedRange>, StorageError> {
        let mut window = Window::new((from.1, to.1), false);
        let mut damaged = Vec::new();
        let mut at = from;
        while at.0 < to.0 {
            let (next, reason) = match self.look_at(&mut window, at, to.1)? {
                Found::Intact { len, timestamp_ms } => {
                    intact(at, timestamp_ms);
                    at = (at.0 + 1, at.1 + len);
                    continue;
                }
                Found::BadBody { len } => {
                    let next = (at.0 + 1, at.1 + len);
                    let fits = next == to
                        || (next.0 < to.0
                            && !matches!(
                                self.look_at(&mut window, next, to.1)?,
                                Found::Nothing(_)
                            ));
                    let next = if fits { next } else { self.reach_back(at, to)? };
                    (next, ReasonCode::CorruptRecordBody)
                }
                Found::Nothing(reason) => (self.reach_back(at, to)?, reason),
            };
            DamagedRange {
                segment_id: self.header().segment_id,
                from: at.0,
                to: next.0,
                start_byte: at.1,
                end_byte: next.1,
                reason,
            }
            .add_to(&mut damaged);
            at = next;
        }
        Ok(damaged)
    }

    /// Walks backwards from `to` and returns the position of the record closest to `at` that can be reached.
    /// The record at `at` itself is damaged, so this is always a later position.
    fn reach_back(&self, at: Position, to: Position) -> Result<Position, StorageError> {
        let mut window = Window::new((at.1, to.1), true);
        let mut end = to;
        while end.0 > at.0 + 1 && end.1 >= at.1 + TOTAL_LEN_BYTES {
            let tail = window.get(self, end.1 - TOTAL_LEN_BYTES, end.1)?;
            let len = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
            let Some(start) = end.1.checked_sub(len).filter(|&start| start > at.1) else {
                break;
            };
            let previous = (end.0 - 1, start);
            match self.look_at(&mut window, previous, end.1)? {
                Found::Intact { len: found, .. } | Found::BadBody { len: found }
                    if found == len =>
                {
                    end = previous;
                }
                _ => break,
            }
        }
        Ok(end)
    }

    /// What is at the position `at`, where a record should start that ends at `end` or before.
    fn look_at(&self, window: &mut Window, at: Position, end: u64) -> Result<Found, StorageError> {
        let left = end.saturating_sub(at.1);
        let head = window.get(self, at.1, at.1 + left.min(HEAD_BYTES))?;
        let len = match codec::decoded_len(head) {
            Ok(len) if len as u64 <= left => len as u64,
            Ok(_) => return Ok(Found::Nothing(ReasonCode::CorruptRecordBody)),
            Err(_) => return Ok(Found::Nothing(ReasonCode::CorruptRecordHeader)),
        };
        let frame = window.get(self, at.1, at.1 + len)?;
        let field = |at: usize| {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&frame[at..at + 8]);
            u64::from_le_bytes(bytes)
        };
        let header = self.header();
        let expected_seq = header
            .base_seq
            .get()
            .wrapping_add(at.0.wrapping_sub(header.base_offset.get()));
        if field(header_offsets::SEQ) != expected_seq {
            return Ok(Found::Nothing(ReasonCode::SequenceGap));
        }
        // An encrypted record can be checked without its key: the checksum covers the encrypted bytes.
        let intact = if header.is_encrypted() {
            codec::decode_encrypted(frame).is_ok()
        } else {
            codec::decode(frame).is_ok()
        };
        Ok(if intact {
            Found::Intact {
                len,
                timestamp_ms: field(header_offsets::TIMESTAMP),
            }
        } else {
            Found::BadBody { len }
        })
    }

    /// Walks the records from `from` to `to` and returns the entries of the seek index for them, plus the
    /// runs of damaged records. The first record behind each of those has an entry too, so that a read never
    /// has to get past one.
    pub(crate) fn survey(
        &self,
        from: Position,
        to: Position,
    ) -> Result<(Vec<Position>, Vec<DamagedRange>), StorageError> {
        let mut anchors = Vec::new();
        let mut next_offset = from.0;
        let damaged = self.walk_records(from, to, |at, _| {
            if at.0 == next_offset {
                add_anchor(&mut anchors, at);
            } else {
                anchors.push(at);
            }
            next_offset = at.0 + 1;
        })?;
        Ok((anchors, damaged))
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
        self.walk_records(start, end, |(offset, _), timestamp_ms| {
            while next_anchor <= offset {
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
    use crate::sim::SplitMix64;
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
    }

    impl Image {
        /// A segment with one record per length in `payloads`. They take turns in being plain, having a key
        /// and headers, a subject, or a stream tag.
        fn new(payloads: &[usize]) -> Image {
            let file = Arc::new(InMemoryFile::new());
            let header = SegmentHeader {
                segment_id: 7,
                base_seq: Seq::new(BASE_SEQ),
                base_offset: Offset::new(BASE_OFFSET),
                created_unix_ms: 0,
                flags: 0,
            };
            let mut writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
            let mut starts = Vec::new();
            let mut timestamps = Vec::new();
            for (i, &len) in (0u64..).zip(payloads) {
                let payload = vec![b'a' + (i % 26) as u8; len];
                let record = RecordView {
                    seq: Seq::new(BASE_SEQ + i),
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
            reader.survey(reader.first_position(), end).unwrap()
        }

        fn flip(&mut self, byte: usize, bit: u64) {
            self.bytes[byte] ^= 1 << bit;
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
    fn several_flipped_bits_cost_no_more_than_they_must() {
        let intact = Image::new(&(0..30).map(|i| i * 11 % 90).collect::<Vec<_>>());
        let from = intact.starts[0];
        let len = intact.starts[intact.records()] - from;
        for seed in 0..4_000u64 {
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
    fn a_walk_over_many_windows_finds_the_same() {
        // 3 MB in records of up to 90 KiB, a few of which are larger than the window.
        let mut rng = SplitMix64::new(0);
        let mut payloads: Vec<usize> = (0..60)
            .map(|_| usize::try_from(rng.next_u64() % 90_000).unwrap())
            .collect();
        payloads[20] = 300_000;
        payloads[41] = 262_144;
        let intact = Image::new(&payloads);
        for seed in 0..60u64 {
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
                .walk_records(image.position(from), image.position(to), |at, _| {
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
        let file = Arc::new(InMemoryFile::new());
        let header = SegmentHeader {
            segment_id: 7,
            base_seq: Seq::new(0),
            base_offset: Offset::new(0),
            created_unix_ms: 0,
            flags: 0,
        };
        let record = |seq: u64, payload: &'static [u8]| RecordView {
            seq: Seq::new(seq),
            timestamp_ms: seq,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        };
        let mut planted = Vec::new();
        for seq in 2..4 {
            codec::encode(&record(seq, b"planted"), &mut planted).unwrap();
        }
        let planted: &'static [u8] = planted.leak();
        let mut writer = SegmentWriter::create(Arc::clone(&file), header).unwrap();
        let mut starts = Vec::new();
        for (seq, payload) in (0..).zip([b"first", planted, b"third", b"fourth", b"fifth"]) {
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
                .walk_records(reader.first_position(), end, |at, _| intact.push(at))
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
        use crate::crypto::{AeadKey, AeadSuite, SegmentCrypto};
        let file = Arc::new(InMemoryFile::new());
        let header = SegmentHeader {
            segment_id: 7,
            base_seq: Seq::new(0),
            base_offset: Offset::new(0),
            created_unix_ms: 0,
            flags: 0,
        };
        let key = AeadKey::from_bytes([1; 32]);
        let crypto = Arc::new(SegmentCrypto::new(AeadSuite::Aes256Gcm, 5, key));
        let mut writer =
            SegmentWriter::create_encrypted(Arc::clone(&file), header, crypto).unwrap();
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
            let (anchors, damaged) = reader.survey(reader.first_position(), end).unwrap();
            assert_eq!(anchors, [(0, starts[0]), (4, starts[4])]);
            assert_eq!(damaged.len(), 1);
            assert_eq!((damaged[0].from, damaged[0].to), (3, 4));
        }
    }
}
