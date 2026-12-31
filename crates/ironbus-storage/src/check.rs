// SPDX-License-Identifier: MIT OR Apache-2.0
//! Looks for damage in the files of a log while somebody writes to it, so that good bytes can take the place of the damaged ones.
//!
//! A broker reads all segments when it starts. But it can run for years after that, and a node of a cluster that only follows does not
//! even start one. So if its disk loses something, nobody notices, until the others have lost the same, or are gone. Somebody who looks
//! from time to time ([`LogCheck`]) finds it while there is still a good copy somewhere ([`good_bytes`]). The bytes from there make the
//! file what it was ([`Applier::repair`](crate::replicated::Applier::repair)).
//!
//! # While somebody writes
//!
//! A finished segment does not change any more. It can only be deleted, and the oldest one goes first. But the newest one grows, and a
//! look at it takes a while. So it can see a record that is only half there yet. That is no damage, and therefore only counts what the
//! next look finds in the same place again. A log is written from its beginning to its end. So once there is something behind a record,
//! that one is complete, and the next look sees all of it. The last record can only be half there twice if its writer has to pause for so
//! long ([`Damage::can_be_unfinished`]). Then its place has other bytes when somebody wants to repair it, and stays as it is.
//!
//! A compaction writes a new segment, and deletes the ones that this one replaces as soon as it is finished. Until then, the new one looks as
//! if it had lost its end. So damage in a compacted segment does not count as long as others have all of its records.
//!
//! Which segments a log has, and whether one is missing between them, can only be said about those that are there at the same time. So this
//! goes by the headers and ends of those that are there at one moment ([`Overview`]), and begins again if one of them is deleted before it has
//! read them.

use std::borrow::Cow;
use std::io;
use std::ops::Range;
use std::sync::Arc;

use ironbus_core::format::SEGMENT_HEADER_LEN;
use ironbus_core::segment::SegmentHeader;

use crate::compaction::has_all;
use crate::fs::Filesystem;
use crate::io::{is_unreadable, last_nonzero_end, RandomAccessFile};
use crate::log::Log;
use crate::naming::{segment_file_name, segment_ids};
use crate::offline::NoClock;
use crate::segment::{RecoveryScan, SegmentReader, StorageError};

/// Is called after each read, with the number of bytes. It can take its time, so that others can use the disk, too. If it returns an
/// error, the search ends with that.
pub type Step = Arc<dyn Fn(u64) -> io::Result<()> + Send + Sync>;

/// How many bytes a part of an [`Extent`] has at most.
pub const PART_BYTES: u64 = 1 << 20;

/// How often this looks at the same segment, if it finds something else each time.
const MOST_LOOKS: usize = 5;

/// A disk can only read all of so many bytes, or nothing of them. The same goes for writing if it cannot read them.
const BLOCK_BYTES: usize = 4096;

/// This stands for each byte that the disk cannot read any more. It must not be zero, which could be space that nobody has used yet.
const UNREADABLE: u8 = 0xEE;

/// Some bytes of a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    /// Where they begin.
    pub start: u64,
    /// Where they end. If there is nothing, these are all bytes up to the end of the file.
    pub end: Option<u64>,
}

/// Something in the file of a segment is damaged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Damage {
    /// The id of the segment.
    pub segment_id: u64,
    /// The bytes that need other ones. There are none if nobody can say which file is wrong, or if a whole one is missing.
    pub extent: Option<Extent>,
    /// What is wrong, for a person who reads a log line.
    pub what: String,
    /// What the parts of the extent had in them, up to the end of the file.
    found: Vec<Fingerprint>,
    /// What is known about the segment.
    header: Option<SegmentHeader>,
    /// Whether that is its header as it was written.
    is_header_whole: bool,
}

/// One of the parts of the bytes that need other ones, see [`Damage::part`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Part {
    /// Where it begins in the file.
    pub(crate) start: u64,
    /// How many bytes it has at most.
    len: usize,
    found: Fingerprint,
}

/// Says whether some bytes are still the same. The default is for no bytes at all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Fingerprint {
    len: usize,
    crc: u32,
}

/// What a look at a segment has found.
struct Found {
    extent: Option<Extent>,
    what: String,
}

/// What is in a segment, and what is damaged there.
type Look = (Option<RecoveryScan>, Vec<Found>);

impl Extent {
    const ALL: Extent = Extent {
        start: 0,
        end: None,
    };

    /// The part `index` of these bytes. Without an `end`, there is no last one.
    ///
    /// The parts end where the file has a multiple of [`PART_BYTES`]. So no block of the disk is in two of them.
    fn part(self, index: usize) -> Option<Range<u64>> {
        let number = (self.start / PART_BYTES).checked_add(index as u64)?;
        let start = number.checked_mul(PART_BYTES)?.max(self.start);
        let end = number.checked_add(1)?.checked_mul(PART_BYTES)?;
        let end = self.end.map_or(end, |last| last.min(end));
        (start < end).then_some(start..end)
    }
}

impl Damage {
    /// Whether another segment that begins with this `header` is a copy of the damaged one. Its file could have the same name, but be from
    /// another time.
    #[must_use]
    pub fn is_same_segment(&self, header: &[u8]) -> bool {
        let Ok(other) = SegmentHeader::decode(header) else {
            return false;
        };
        match &self.header {
            Some(header) if self.is_header_whole => other == *header,
            Some(header) if !header.is_compacted() => {
                let place = |it: &SegmentHeader| (it.segment_id, it.base_offset, it.base_seq);
                place(&other) == place(header)
            }
            // Nothing says where exactly it began.
            _ => other.segment_id == self.segment_id,
        }
    }

    /// Whether this could also be a record that is only half there yet, because the bytes go up to the end of the file. If somebody writes to
    /// the segment, it is certainly damaged if it is still the same after a while, or if there is something behind it.
    #[must_use]
    pub fn can_be_unfinished(&self) -> bool {
        self.extent.is_some_and(|extent| extent.end.is_none())
    }

    /// Where the part `index` of the good bytes ([`GoodBytes::part`]) belongs. There is nothing after the last one.
    #[must_use]
    pub fn part(&self, index: usize) -> Option<Part> {
        let bytes = self.extent?.part(index)?;
        Some(Part {
            start: bytes.start,
            len: len_of(&bytes),
            found: self.found.get(index).copied().unwrap_or_default(),
        })
    }
}

impl Found {
    /// Whether this is the damage of `before`, which an earlier look has found.
    fn is_still(&self, before: &Damage) -> bool {
        match (self.extent, before.extent) {
            (Some(now), Some(before)) => {
                now.start == before.start && now.end.is_some() == before.end.is_some()
            }
            (None, None) => self.what == before.what,
            _ => false,
        }
    }
}

impl Part {
    /// What `file` has in this place, or nothing if that is not the same as when the damage was found, or if `len` bytes do not fit there.
    pub(crate) fn damaged_bytes<T: RandomAccessFile>(
        &self,
        file: &T,
        len: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        let bytes = read_part(file, self.start, self.len)?;
        let is_same = Fingerprint::of(&bytes) == self.found;
        Ok((is_same && len <= self.len).then_some(bytes))
    }
}

impl Fingerprint {
    fn of(bytes: &[u8]) -> Fingerprint {
        Fingerprint {
            len: bytes.len(),
            crc: crc32c::crc32c(bytes),
        }
    }
}

/// The length of a part, which is at most [`PART_BYTES`].
fn len_of(part: &Range<u64>) -> usize {
    usize::try_from(part.end - part.start).unwrap_or(usize::MAX)
}

/// The `len` bytes from `start` on, or less if the `file` ends before that.
fn read_part<T: RandomAccessFile>(file: &T, start: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; len];
    let mut filled = 0;
    while filled < len {
        match read_anyway(file, &mut bytes[filled..], start + filled as u64)? {
            0 => break,
            more => filled += more,
        }
    }
    bytes.truncate(filled);
    Ok(bytes)
}

/// Reads like [`RandomAccessFile::read_at`]. But a block that the disk cannot read any more has [`UNREADABLE`] bytes.
fn read_anyway<T: RandomAccessFile>(file: &T, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    match file.read_at(buf, offset) {
        Err(error) if is_unreadable(&error) => {}
        read => return read,
    }
    let mut filled = 0;
    while filled < buf.len() {
        let at = offset + filled as u64;
        let to_next = BLOCK_BYTES - usize::try_from(at % BLOCK_BYTES as u64).unwrap_or(0);
        let len = to_next.min(buf.len() - filled);
        let block = &mut buf[filled..filled + len];
        let more = match file.read_at(block, at) {
            Err(error) if is_unreadable(&error) => {
                let left = file.len()?.saturating_sub(at);
                let left = usize::try_from(left).map_or(len, |left| left.min(len));
                block[..left].fill(UNREADABLE);
                left
            }
            read => read?,
        };
        if more == 0 {
            break;
        }
        filled += more;
    }
    Ok(filled)
}

/// Looks for damage in all segments of a log, see the [module](self).
pub struct LogCheck<F: Filesystem> {
    dir: Reading<F>,
    /// The segments that were there at the beginning, without those that were deleted since.
    ids: Vec<u64>,
    /// The last one that was looked at, and the one before it.
    last: [Option<u64>; 2],
    /// Whether this has looked at how they fit together, which comes at the end.
    is_over: bool,
}

/// What the headers and the ends of all segments say that a log has at one moment. Nobody has looked at their records for that.
struct Overview {
    /// Those that are finished, and the one that is written to, by ascending id.
    known: Vec<Outline>,
    /// Where the others begin. They are not finished yet, or their end is damaged. If that is their header, nobody knows even this.
    others: Vec<Option<u64>>,
}

/// For which records a segment stands. The one that is written to has no end yet, so this has all that can still come.
struct Outline {
    id: u64,
    is_compacted: bool,
    offsets: Range<u64>,
    sequences: Range<u64>,
}

impl<F: Filesystem + Clone> LogCheck<F> {
    /// For the log in `dir`, with those segments that it has now.
    ///
    /// # Errors
    /// An IO error.
    pub fn new(dir: F, step: Step) -> Result<LogCheck<F>, StorageError> {
        let dir = Reading { dir, step };
        Ok(LogCheck {
            ids: begun_ids(&dir)?,
            dir,
            last: [None; 2],
            is_over: false,
        })
    }

    /// What is damaged in the next segment that has something. Returns nothing at the end.
    ///
    /// This is all that is not as it was written, except for records that were given up earlier, and except for the end of the log if
    /// something is missing there without a trace.
    ///
    /// # Errors
    /// An IO error that says nothing about the files, or the one of the [`Step`].
    pub fn next_damage(&mut self) -> Result<Vec<Damage>, StorageError> {
        while let Some(id) = self.next_id() {
            let damage = self.damage_in(id)?;
            self.last = [Some(id), self.last[0]];
            if !damage.is_empty() {
                return Ok(damage);
            }
        }
        if std::mem::replace(&mut self.is_over, true) {
            return Ok(Vec::new());
        }
        self.check_chain()
    }

    /// Lets the next [`LogCheck::next_damage`] begin with the segment of the last one, because somebody has repaired it.
    pub fn again(&mut self) {
        self.last[0] = self.last[1];
        self.is_over = false;
    }

    fn next_id(&self) -> Option<u64> {
        let mut ids = self.ids.iter().copied();
        ids.find(|id| Some(*id) > self.last[0])
    }

    /// What is damaged in the segment `id` now. Returns nothing if it is not there any more. This looks until it is certain.
    ///
    /// # Errors
    /// As [`LogCheck::next_damage`].
    pub fn damage_in(&mut self, id: u64) -> Result<Vec<Damage>, StorageError> {
        let mut damage: Vec<Damage> = Vec::new();
        for _ in 0..MOST_LOOKS {
            let (scan, found) = match self.look(id) {
                // Somebody has made the file shorter in this moment, for example to finish it. So this look says nothing.
                Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    damage.clear();
                    continue;
                }
                look => look?,
            };
            damage.retain(|before| found.iter().any(|now| now.is_still(before)));
            if found.is_empty() || !damage.is_empty() {
                return Ok(damage);
            }
            for it in found {
                damage.extend(self.damage_of(id, it, scan.as_ref())?);
            }
        }
        // Somebody writes so quickly that each look finds something else. It is easier when the segment is finished.
        Ok(Vec::new())
    }

    /// What the damage in the segment `id` looks like now. The next look has to say whether it is one.
    fn damage_of(
        &self,
        id: u64,
        found: Found,
        scan: Option<&RecoveryScan>,
    ) -> Result<Option<Damage>, StorageError> {
        let mut damage = Damage {
            segment_id: id,
            extent: found.extent,
            what: found.what,
            found: Vec::new(),
            header: scan.map(|scan| scan.header),
            is_header_whole: scan.is_some_and(|scan| !scan.stale_header),
        };
        if damage.extent.is_none() {
            return Ok(Some(damage));
        }
        let file = match self.dir.dir.open(&segment_file_name(id)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
        while let Some(part) = damage.part(damage.found.len()) {
            let bytes = read_part(&file, part.start, part.len)?;
            if bytes.is_empty() {
                break;
            }
            damage.found.push(Fingerprint::of(&bytes));
            (self.dir.step)(bytes.len() as u64)?;
        }
        Ok(Some(damage))
    }

    /// Reads the segment `id` once. If it is not there any more, there is nothing in it.
    fn look(&mut self, id: u64) -> Result<Look, StorageError> {
        // One more if this segment or the one next to it was deleted in this moment.
        for _ in 0..2 {
            let ids = if self.ids.last() == Some(&id) {
                // It can be finished by now, with new ones behind it.
                Cow::Owned(ids_of(&self.dir)?)
            } else {
                Cow::Borrowed(&self.ids[..])
            };
            if ids.binary_search(&id).is_err() {
                break;
            }
            if let Ok(file) = self.dir.dir.open(&segment_file_name(id)) {
                // This is about what the disk has, and not about what is still in memory.
                file.forget_cached();
            }
            match look(&self.dir, &ids, id) {
                Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    let left = ids_of(&self.dir)?;
                    self.ids.retain(|id| left.binary_search(id).is_ok());
                }
                done => return done,
            }
        }
        Ok((None, Vec::new()))
    }

    /// Whether the segments fit together. Each of them can be good alone, although one is missing in between, for example.
    fn check_chain(&self) -> Result<Vec<Damage>, StorageError> {
        let Some((id, what)) = self.gap()? else {
            return Ok(Vec::new());
        };
        // Somebody can have removed the log in this moment, and made a new one with the same names.
        if self.gap()?.map_or(true, |(_, again)| again != what) {
            return Ok(Vec::new());
        }
        let found = Found { extent: None, what };
        Ok(self.damage_of(id, found, None)?.into_iter().collect())
    }

    /// See [`Overview::gap`].
    fn gap(&self) -> Result<Option<(u64, String)>, StorageError> {
        Ok(Overview::of(&self.dir)?.and_then(Overview::gap))
    }
}

impl Overview {
    /// Returns nothing if somebody deletes segments all the time.
    fn of<F: Filesystem>(dir: &F) -> Result<Option<Overview>, StorageError> {
        for _ in 0..MOST_LOOKS {
            match Overview::of_segments(dir, &begun_ids(dir)?) {
                // One was deleted or finished in this moment.
                Err(StorageError::Io(error))
                    if [io::ErrorKind::NotFound, io::ErrorKind::UnexpectedEof]
                        .contains(&error.kind()) => {}
                overview => return overview.map(Some),
            }
        }
        Ok(None)
    }

    /// The `ids` are all that there are at one moment. What they say does not change any more, except that one can be finished meanwhile.
    fn of_segments<F: Filesystem>(dir: &F, ids: &[u64]) -> Result<Overview, StorageError> {
        let mut overview = Overview {
            known: Vec::new(),
            others: Vec::new(),
        };
        let mut newest: Option<SegmentHeader> = None;
        for &id in ids {
            let segment = match SegmentReader::open(dir.open(&segment_file_name(id))?) {
                Ok(segment) if segment.header().segment_id == id => segment,
                Err(error) if !is_wrong(&error) => return Err(error),
                _ => {
                    overview.others.push(None);
                    continue;
                }
            };
            let header = *segment.header();
            let is_compacted = header.is_compacted();
            if !is_compacted {
                // One is only started when the one before it is finished.
                let before = newest.take();
                let start = before.map(|before| Some(before.base_offset.get()));
                overview.others.extend(start);
            }
            match segment.stored_ranges()? {
                Some([offsets, sequences]) => overview.known.push(Outline {
                    id,
                    is_compacted,
                    offsets,
                    sequences,
                }),
                None if is_compacted => overview.others.push(Some(header.base_offset.get())),
                None => newest = Some(header),
            }
        }
        overview.known.extend(newest.map(|header| Outline {
            id: header.segment_id,
            is_compacted: false,
            offsets: header.base_offset.get()..u64::MAX,
            sequences: header.base_seq.get()..u64::MAX,
        }));
        Ok(overview)
    }

    /// The first segment that does not begin where the one before it ends, and what is wrong with it. If one of the others can have been in
    /// between, that is no news.
    fn gap(mut self) -> Option<(u64, String)> {
        // A compacted segment has taken the place of all older ones in its range. They are about to be deleted.
        let compacted = self.known.iter().filter(|it| it.is_compacted);
        let compacted: Vec<_> = compacted.map(|it| (it.id, it.offsets.clone())).collect();
        self.known.retain(|it| {
            let is_replaced = |(id, range): &(u64, Range<u64>)| {
                it.id < *id && range.start <= it.offsets.start && it.offsets.end <= range.end
            };
            !compacted.iter().any(is_replaced)
        });
        self.known.sort_by_key(|it| it.offsets.start);

        let mut pairs = self.known.iter().zip(self.known.iter().skip(1));
        let (before, it) = pairs.find(|(before, it)| {
            let missing = before.offsets.end..it.offsets.start;
            let can_be_there =
                |start: &Option<u64>| start.map_or(true, |start| missing.contains(&start));
            let fits = missing.start == missing.end && before.sequences.end == it.sequences.start;
            !fits && !self.others.iter().any(can_be_there)
        })?;
        let error = StorageError::SegmentChainBroken {
            segment_id: it.id,
            expected_base_offset: before.offsets.end,
            found_base_offset: it.offsets.start,
            expected_base_seq: before.sequences.end,
            found_base_seq: it.sequences.start,
        };
        Some((it.id, error.to_string()))
    }
}

/// The segments of the log in `dir`. There are none if somebody has removed the directory.
fn ids_of<F: Filesystem>(dir: &F) -> Result<Vec<u64>, StorageError> {
    match segment_ids(dir) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        ids => Ok(ids?),
    }
}

/// The same without one that somebody has just created. The first thing that comes into it is its header, in one piece.
fn begun_ids<F: Filesystem>(dir: &F) -> Result<Vec<u64>, StorageError> {
    let mut ids = ids_of(dir)?;
    if let Some(&last) = ids.last() {
        let has_begun = match dir.open(&segment_file_name(last)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            file => !file?.is_empty()?,
        };
        ids.truncate(ids.len() - usize::from(!has_begun));
    }
    Ok(ids)
}

/// Reads the segment `id`, one of `ids`, once.
fn look<F: Filesystem>(dir: &F, ids: &[u64], id: u64) -> Result<Look, StorageError> {
    let all = |what: String| {
        let extent = Some(Extent::ALL);
        Ok((None, vec![Found { extent, what }]))
    };
    let mut written = u64::MAX;
    if ids.last() == Some(&id) {
        let file = dir.open(&segment_file_name(id))?;
        written = last_nonzero_end(&file, 0, file.len()?)?;
        match Log::<F, NoClock>::bad_trailing_segment(dir, ids, false) {
            Ok(None) => {}
            Ok(Some(_)) => return all(format!("the header of segment {id} is damaged")),
            Err(error) if is_wrong(&error) => return all(error.to_string()),
            Err(error) => return Err(error),
        }
    }
    let scan = match Log::<F, NoClock>::scan_segment(dir, ids, id, false) {
        Ok(scan) if scan.header.segment_id == id => scan,
        Ok(scan) => {
            let header_id = scan.header.segment_id;
            let error = StorageError::SegmentIdMismatch {
                file_id: id,
                header_id,
            };
            return all(error.to_string());
        }
        Err(error) if is_wrong(&error) => return all(error.to_string()),
        Err(error) => return Err(error),
    };

    let mut found: Vec<Found> = Vec::new();
    if scan.stale_header {
        let end = Some(SEGMENT_HEADER_LEN as u64);
        let what = format!("the header of segment {id} is damaged");
        add(&mut found, 0, end, what);
    }
    if scan.has_new_damage() {
        for range in &scan.damaged {
            // Nothing says where the last record ends if it is damaged.
            let end = (range.end_byte < scan.valid_end).then_some(range.end_byte);
            let what = StorageError::Damaged(*range).to_string();
            add(&mut found, range.start_byte, end, what);
        }
    } else if scan.stale_footer || (scan.footer.is_none() && has_later_one(dir, ids, id)?) {
        let what = format!("the footer of segment {id} is damaged");
        add(&mut found, scan.valid_end, None, what);
    } else if scan.tail_loss().is_some() {
        let what = format!("the end of segment {id} is damaged");
        add(&mut found, scan.valid_end, None, what);
    }
    // This may have seen only a part of what was written meanwhile. Nobody adds something to a compacted segment that is finished.
    let is_old = |extent: Extent| extent.start < written || scan.header.is_compacted();
    found.retain(|it| it.extent.map_or(true, is_old));
    if scan.covers.is_some() && !found.is_empty() && is_superfluous(dir, id, &scan.offsets())? {
        found.clear();
    }
    Ok((Some(scan), found))
}

/// Whether other segments have all records in the `range` of the compacted segment `id`. So a start would delete it if it is not whole.
fn is_superfluous<F: Filesystem>(
    dir: &F,
    id: u64,
    range: &Range<u64>,
) -> Result<bool, StorageError> {
    let Some(overview) = Overview::of(dir)? else {
        // Nobody can say it now, so this is for the next check.
        return Ok(true);
    };
    let others = overview.known.into_iter().filter(|other| other.id != id);
    Ok(has_all(range, others.map(|other| other.offsets).collect()))
}

/// Whether there is certainly an ordinary segment after `id`, one of `ids`. One is only started when the one before it is finished.
fn has_later_one<F: Filesystem>(dir: &F, ids: &[u64], id: u64) -> Result<bool, StorageError> {
    for &later in &ids[ids.partition_point(|&other| other <= id)..] {
        match SegmentReader::open(dir.open(&segment_file_name(later))?) {
            Ok(reader) if !reader.header().is_compacted() => return Ok(true),
            Ok(_) => {}
            Err(error) if is_wrong(&error) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

/// Whether a file is not what it should be. That includes a header that looks as if a newer version had written it, because damage can do
/// that. If it is one, nobody has other bytes for it.
fn is_wrong(error: &StorageError) -> bool {
    match error {
        // Bytes that the disk cannot read any more do not end up here, see [`read_anyway`].
        StorageError::Io(_) => false,
        StorageError::Segment(_) | StorageError::SegmentHeader { .. } => true,
        error => error.is_damage(),
    }
}

/// Adds the bytes from `start` to `end`, which come after those in `found`. If there is nothing between them and the last ones, they become
/// one, because a block of the disk can be in both.
fn add(found: &mut Vec<Found>, start: u64, end: Option<u64>, what: String) {
    if let Some(Found {
        extent: Some(last),
        what: text,
    }) = found.last_mut()
    {
        if last.end.map_or(true, |end| end >= start) {
            last.end = last.end.and(end);
            *text = format!("{text}, {what}");
            return;
        }
    }
    let extent = Some(Extent { start, end });
    found.push(Found { extent, what });
}

/// The bytes that belong where somebody else has damage, see [`good_bytes`].
pub struct GoodBytes<T> {
    file: T,
    extent: Extent,
}

impl<T: RandomAccessFile> GoodBytes<T> {
    /// The header of the segment that they are from, for [`Damage::is_same_segment`].
    ///
    /// # Errors
    /// An IO error.
    pub fn header(&self) -> io::Result<Vec<u8>> {
        let mut header = vec![0; SEGMENT_HEADER_LEN];
        self.file.read_exact_at(&mut header, 0)?;
        Ok(header)
    }

    /// The bytes for [`Damage::part`]. Returns nothing after the last one.
    ///
    /// # Errors
    /// An IO error.
    pub fn part(&self, index: usize) -> io::Result<Option<Vec<u8>>> {
        let Some(part) = self.extent.part(index) else {
            return Ok(None);
        };
        let mut bytes = vec![0; len_of(&part)];
        self.file.read_exact_at(&mut bytes, part.start)?;
        Ok(Some(bytes))
    }
}

/// Opens the segment `id` of the log in `dir` for somebody whose own copy needs other bytes in this `extent`. First, this reads all of it,
/// to be sure that they are good here. If they are not, it returns why it cannot help.
///
/// This copy must have all changes that the damaged one had when the damage was found. Otherwise, there could still be zeros in the place of
/// records that are damaged in the other one.
///
/// # Errors
/// An IO error, or the one of the [`Step`].
pub fn good_bytes<F: Filesystem + Clone>(
    dir: &F,
    id: u64,
    extent: Extent,
    step: Step,
) -> Result<Result<GoodBytes<F::File>, &'static str>, StorageError> {
    const GONE: &str = "it does not have this segment";
    let checked = Reading {
        dir: dir.clone(),
        step,
    };
    let ids = ids_of(&checked)?;
    if ids.binary_search(&id).is_err() {
        return Ok(Err(GONE));
    }
    let file = match dir.open(&segment_file_name(id)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Err(GONE)),
        file => file?,
    };
    let scan = match Log::<Reading<F>, NoClock>::scan_segment(&checked, &ids, id, false) {
        Ok(scan) => scan,
        Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(Err(GONE))
        }
        Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Ok(Err("it has just changed this segment"))
        }
        Err(error) if is_wrong(&error) => return Ok(Err("its own copy is damaged, too")),
        Err(error) => return Err(error),
    };
    let end = extent.end.unwrap_or(u64::MAX);
    let mut damaged = scan.damaged.iter();
    let is_damaged = scan.stale_header
        || damaged.any(|range| range.start_byte < end && extent.start < range.end_byte)
        || (extent.end.is_none() && (scan.stale_footer || scan.tail_loss().is_some()));
    if is_damaged {
        return Ok(Err("its own copy is damaged there, too"));
    }
    if extent.end.unwrap_or(extent.start) > scan.valid_end {
        return Ok(Err("it does not have all of these bytes"));
    }
    let end = extent.end.map_or_else(|| file.len(), Ok)?;
    let extent = Extent {
        start: extent.start,
        end: Some(end),
    };
    Ok(Ok(GoodBytes { file, extent }))
}

/// A directory of which somebody only reads the files. Where the disk cannot read one of them any more, there is damage in it.
#[derive(Clone)]
struct Reading<F> {
    dir: F,
    step: Step,
}

/// A file in a [`Reading`].
struct ReadingFile<T> {
    file: T,
    step: Step,
}

fn read_only<T>() -> io::Result<T> {
    Err(io::ErrorKind::PermissionDenied.into())
}

impl<F: Filesystem> Filesystem for Reading<F> {
    type File = ReadingFile<F::File>;

    fn open(&self, name: &str) -> io::Result<Self::File> {
        Ok(ReadingFile {
            file: self.dir.open(name)?,
            step: Arc::clone(&self.step),
        })
    }

    fn create_new(&self, _: &str) -> io::Result<Self::File> {
        read_only()
    }

    fn remove(&self, _: &str) -> io::Result<()> {
        read_only()
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.dir.list()
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.dir.exists(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        read_only()
    }

    fn subdir(&self, name: &str) -> io::Result<Self> {
        let dir = self.existing_subdir(name)?;
        dir.ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        self.dir.subdir_exists(name)
    }

    fn existing_subdir(&self, name: &str) -> io::Result<Option<Self>> {
        let dir = self.dir.existing_subdir(name)?;
        Ok(dir.map(|dir| Reading {
            dir,
            step: Arc::clone(&self.step),
        }))
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        self.dir.list_subdirs()
    }

    fn bytes_written(&self) -> u64 {
        self.dir.bytes_written()
    }

    fn location(&self) -> String {
        self.dir.location()
    }
}

impl<T: RandomAccessFile> RandomAccessFile for ReadingFile<T> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let read = read_anyway(&self.file, buf, offset)?;
        (self.step)(read as u64)?;
        Ok(read)
    }

    fn write_all_at(&self, _: &[u8], _: u64) -> io::Result<()> {
        read_only()
    }

    fn sync_data(&self) -> io::Result<()> {
        read_only()
    }

    fn sync_all(&self) -> io::Result<()> {
        read_only()
    }

    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }

    fn set_len(&self, _: u64) -> io::Result<()> {
        read_only()
    }
}
