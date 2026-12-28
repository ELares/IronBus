// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a compaction does with the files: it reads finished segments, and writes a new one from what is left of some of them.
//!
//! None of this needs the log. Nobody changes a finished segment, and the new one is not part of the log until it is
//! complete. So a thread in the background can do this ([`Task`](crate::background::Task)).

use crate::background::Pace;
use crate::damage::Frame;
use crate::io::RandomAccessFile;
use crate::segment::{unstable_read, Position, SegmentReader, SegmentWriter, StorageError};
use ironbus_core::codec::RecordView;
use ironbus_core::producer_mark;
use ironbus_core::types::Offset;
use std::collections::hash_map::{Entry, HashMap, RandomState};
use std::hash::BuildHasher;
use std::sync::Arc;

/// After so many bytes, what has been written of a new segment is synced. Otherwise, the disk would have much to do at the end,
/// and the syncs of confirmed messages would have to wait for it.
const BYTES_PER_SYNC: u64 = 1024 * 1024;

/// Where the last message of each key is.
///
/// It does not have the keys themselves, which can be long, but 128 bits of each that nobody can foresee. So in practice, no two
/// keys have the same ones, not even if somebody looks for them.
#[derive(Debug)]
pub(crate) struct LastMessages {
    hashes: RandomState,
    offsets: HashMap<[u64; 2], u64>,
    max_keys: usize,
}

impl LastMessages {
    /// For the keys of so many messages, but not for more than `max_keys` different ones.
    pub(crate) fn with_room(messages: u64, max_keys: usize) -> LastMessages {
        let keys = usize::try_from(messages).map_or(max_keys, |messages| messages.min(max_keys));
        LastMessages {
            hashes: RandomState::new(),
            offsets: HashMap::with_capacity(keys),
            max_keys,
        }
    }

    fn fingerprint(&self, key: &[u8]) -> [u64; 2] {
        [0u8, 1].map(|half| self.hashes.hash_one((half, key)))
    }

    /// Adds a message with this key. It must come after all others. Returns `false` if there is no room for another key.
    fn add(&mut self, key: &[u8], offset: u64) -> bool {
        let is_full = self.offsets.len() >= self.max_keys;
        match self.offsets.entry(self.fingerprint(key)) {
            Entry::Occupied(mut last) => *last.get_mut() = offset,
            Entry::Vacant(_) if is_full => return false,
            Entry::Vacant(place) => {
                place.insert(offset);
            }
        }
        true
    }

    /// Whether there is a message with this key after `offset`.
    fn has_after(&self, offset: u64, key: &[u8]) -> bool {
        let last = self.offsets.get(&self.fingerprint(key));
        last.is_some_and(|&last| last > offset)
    }
}

/// Which messages stay.
#[derive(Clone, Debug)]
pub(crate) struct Rules {
    pub(crate) last: Arc<LastMessages>,
    /// From here on, all messages stay, because their keys have not been read.
    pub(crate) end: u64,
    /// A deletion only goes if it is before this. After it, the log can still have an older message of its key.
    pub(crate) deletions_end: u64,
    /// A deletion only goes if it is older than this.
    pub(crate) deletions_before_ms: u64,
}

impl Rules {
    fn keep(&self, frame: &Frame<'_>) -> bool {
        let (offset, record) = (frame.offset, &frame.record);
        if record.key.is_empty() || offset >= self.end {
            return true;
        }
        let is_deletion = record.payload.is_empty();
        let is_over = is_deletion
            && offset < self.deletions_end
            && record.timestamp_ms < self.deletions_before_ms;
        !is_over && !self.last.has_after(offset, record.key)
    }
}

/// A finished segment that is to be read.
#[derive(Debug)]
pub(crate) struct Source<File: RandomAccessFile> {
    pub(crate) reader: SegmentReader<File>,
    /// Where its records start.
    pub(crate) start: Position,
    /// Where they end.
    pub(crate) end: Position,
}

impl<File: RandomAccessFile> Source<File> {
    /// Hands the records to `take` until that returns `false`. If it gets to a damaged one before that, it returns the offset
    /// to look for it, which is always one of this segment.
    fn read(
        &self,
        pace: &mut Pace,
        mut take: impl FnMut(&Frame<'_>) -> Result<bool, StorageError>,
    ) -> Result<Option<u64>, StorageError> {
        let damaged = self.reader.read_records(self.start, self.end, |frame| {
            pace.has_read(frame.len)?;
            take(frame)
        })?;
        Ok(damaged.map(|at| at.0.min(self.end.0.saturating_sub(1))))
    }
}

/// What [`read_keys`] has found out.
#[derive(Debug)]
pub(crate) struct Keys {
    pub(crate) last: LastMessages,
    /// The first message whose key had no room any more.
    pub(crate) no_room_at: Option<u64>,
    /// Where records are damaged. The rest of these segments has not been read.
    pub(crate) damaged: Vec<u64>,
}

/// Adds the messages of `sources` to `last`, from the offset `from` on.
pub(crate) fn read_keys<File: RandomAccessFile>(
    mut last: LastMessages,
    sources: &[Source<File>],
    from: u64,
    pace: &mut Pace,
) -> Result<Keys, StorageError> {
    let mut no_room_at = None;
    let mut damaged = Vec::new();
    for source in sources {
        damaged.extend(source.read(pace, |frame| {
            let key = frame.record.key;
            if frame.offset >= from && !key.is_empty() && !last.add(key, frame.offset) {
                no_room_at = Some(frame.offset);
            }
            Ok(no_room_at.is_none())
        })?);
        if no_room_at.is_some() {
            break;
        }
    }
    Ok(Keys {
        last,
        no_room_at,
        damaged,
    })
}

/// What a compaction leaves of a segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Rest {
    /// The segment.
    pub(crate) id: u64,
    /// Its first offset. There need not be a message any more.
    pub(crate) start: u64,
    /// The offset after its last one.
    pub(crate) end: u64,
    /// How many messages stay.
    pub(crate) records: u64,
    /// How many bytes they have now. In the new segment, they do not have more.
    pub(crate) bytes: u64,
    /// The first one that stays.
    pub(crate) first: Option<u64>,
    /// The time of that one.
    pub(crate) first_ms: u64,
    /// The highest time of one that stays.
    pub(crate) newest_ms: u64,
    /// How many messages go.
    pub(crate) dropped: u64,
    /// The last message, whether it stays or not.
    pub(crate) last: Option<u64>,
    /// How many bytes that one has.
    pub(crate) last_bytes: u64,
}

/// What [`look`] has found out.
#[derive(Debug)]
pub(crate) struct Rests {
    pub(crate) rests: Vec<Rest>,
    /// Where a record is damaged. The segment that has it is not among the `rests`, and neither are the ones after it.
    pub(crate) damaged: Option<u64>,
}

/// Finds out what the `rules` leave of `sources`.
pub(crate) fn look<File: RandomAccessFile>(
    rules: &Rules,
    sources: &[Source<File>],
    pace: &mut Pace,
) -> Result<Rests, StorageError> {
    let mut rests = Vec::with_capacity(sources.len());
    let mut damaged = None;
    for source in sources {
        let mut rest = Rest {
            id: source.reader.header().segment_id,
            start: source.start.0,
            end: source.end.0,
            ..Rest::default()
        };
        damaged = source.read(pace, |frame| {
            rest.last = Some(frame.offset);
            rest.last_bytes = frame.len;
            if rules.keep(frame) {
                rest.records += 1;
                rest.bytes += frame.len;
                if rest.first.is_none() {
                    rest.first = rest.last;
                    rest.first_ms = frame.record.timestamp_ms;
                }
                rest.newest_ms = rest.newest_ms.max(frame.record.timestamp_ms);
            } else {
                rest.dropped += 1;
            }
            Ok(true)
        })?;
        if damaged.is_some() {
            break;
        }
        rests.push(rest);
    }
    Ok(Rests { rests, damaged })
}

/// What a new segment can take.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// How many bytes of records, unless they are all from one segment.
    pub(crate) bytes: u64,
    /// From how many segments. Those of which nothing is left do not count.
    pub(crate) segments: usize,
    /// How much newer than its first message those from other segments can be. The age of a segment is that of its newest
    /// message, and all others have to wait for that before they are deleted. As a segment can be written again and again,
    /// together with newer ones each time, they would otherwise wait longer and longer.
    pub(crate) age_ms: u64,
}

/// What to do with the first segments that a compaction has looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Plan {
    /// This depends on the next one.
    LookFurther,
    /// The first one stays as it is, or there is none.
    Keep,
    /// A new segment takes the place of the first ones, so many of them. If nothing is left of them, their last message stays,
    /// because a segment always has one.
    Replace(usize),
}

/// Decides what to do with the segments `rests`, which come one after the other. `has_more` says whether another one follows.
///
/// If something has to go from a segment, it is written again, together with as many of the next ones as fit in. A segment that
/// loses nothing stays as it is, unless it is small and the ones after it have to be written anyway. So a pass writes little that
/// was there before, and there are not many small segments.
///
/// If nothing is left of a segment, its place goes to the one after it. Only the last ones cannot do that. A message stays there
/// although a newer one has its key, until the next pass finds more after it.
pub(crate) fn plan(rests: &[Rest], has_more: bool, limits: &Limits) -> Plan {
    let is_enough = |rest: &Rest| rest.dropped == 0 && rest.bytes >= limits.bytes / 2;
    let (mut count, mut filled, mut bytes, mut first_ms) = (0, 0, 0u64, 0u64);
    for rest in rests {
        if rest.records > 0 {
            let is_near = rest.newest_ms <= first_ms.saturating_add(limits.age_ms);
            let fits = bytes.saturating_add(rest.bytes) <= limits.bytes;
            if filled == 0 {
                first_ms = rest.first_ms;
            } else if filled >= limits.segments || !is_near || !fits {
                break;
            }
            filled += 1;
            bytes = bytes.saturating_add(rest.bytes);
        }
        count += 1;
    }
    let is_open = count == rests.len() && has_more && filled < limits.segments;
    let is_first_enough = rests.first().is_some_and(is_enough);
    if is_open && !is_first_enough {
        return Plan::LookFurther;
    }
    let group = &rests[..count];
    let dropped: u64 = group.iter().map(|rest| rest.dropped).sum();
    let is_last_message = filled == 0 && dropped == 1;
    if dropped == 0 || is_first_enough || is_last_message {
        Plan::Keep
    } else {
        Plan::Replace(count)
    }
}

/// Writes what the `rules` leave of `sources`, and the message `last`, with `writer`, and makes sure that it is on the disk and
/// can be read. If a record is damaged, this returns the offset to look for it.
pub(crate) fn copy<File: RandomAccessFile>(
    rules: &Rules,
    sources: &[Source<File>],
    last: Option<u64>,
    mut writer: SegmentWriter<File>,
    pace: &mut Pace,
) -> Result<Result<SegmentWriter<File>, u64>, StorageError> {
    let mut synced = writer.write_pos();
    for source in sources {
        let damaged = source.read(pace, |frame| {
            if !rules.keep(frame) && last != Some(frame.offset) {
                return Ok(true);
            }
            // This leaves out the mark of a numbered message ([`crate::producers`]). The last message of its producer can be
            // among those that go, so its number would be too low.
            let (flags, headers, _) =
                producer_mark::split(frame.record.flags, frame.record.headers);
            let record = RecordView {
                flags,
                headers,
                ..frame.record
            };
            writer.append_at(Offset::new(frame.offset), &record, frame.subject)?;
            if writer.write_pos() - synced >= BYTES_PER_SYNC {
                writer.sync()?;
                synced = writer.write_pos();
            }
            Ok(true)
        })?;
        if let Some(damaged) = damaged {
            return Ok(Err(damaged));
        }
    }
    writer.sync()?;
    let end = sources.last().map_or(0, |source| source.end.0);
    read_back(&writer, end, pace)?;
    Ok(Ok(writer))
}

/// Makes sure that everything can be read that `writer` has written, with offsets before `end`.
fn read_back<File: RandomAccessFile>(
    writer: &SegmentWriter<File>,
    end: u64,
    pace: &mut Pace,
) -> Result<(), StorageError> {
    let new = SegmentReader::open(writer.shared_file())?;
    let new = Source {
        start: new.first_position(),
        end: (end, writer.write_pos()),
        reader: new,
    };
    let mut records = 0;
    let damaged = new.read(pace, |_| {
        records += 1;
        Ok(true)
    })?;
    if damaged.is_some() || records != writer.record_count() {
        return Err(unstable_read(writer.header().segment_id));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits {
        bytes: 100,
        segments: 3,
        age_ms: 10,
    };

    /// Segments with so many bytes that stay, and messages that go.
    fn rests(segments: &[(u64, u64)]) -> Vec<Rest> {
        let rest = |&(bytes, dropped): &(u64, u64)| Rest {
            records: u64::from(bytes > 0),
            bytes,
            dropped,
            ..Rest::default()
        };
        segments.iter().map(rest).collect()
    }

    #[test]
    fn a_plan_writes_little_and_leaves_few_small_segments() {
        use Plan::{Keep, LookFurther, Replace};
        type Case<'a> = (&'a [(u64, u64)], Plan, Plan);
        let cases: [Case<'_>; 16] = [
            // What stays of the first segments, how many messages go, and the plan if more follow or not.
            (&[], LookFurther, Keep),
            // Nothing goes, and it is large enough.
            (&[(50, 0)], Keep, Keep),
            (&[(50, 0), (10, 5)], Keep, Keep),
            // It is small, so the next ones can be put together with it, but only if one of them loses something.
            (&[(49, 0)], LookFurther, Keep),
            (&[(49, 0), (10, 0)], LookFurther, Keep),
            (&[(49, 0), (10, 5)], LookFurther, Replace(2)),
            (&[(49, 0), (60, 5)], Keep, Keep),
            (&[(10, 0), (90, 0), (1, 5)], Keep, Keep),
            // Something goes.
            (&[(100, 1)], LookFurther, Replace(1)),
            (&[(100, 1), (1, 0)], Replace(1), Replace(1)),
            (&[(40, 1), (60, 0), (1, 0)], Replace(2), Replace(2)),
            // One segment can be longer than the limit.
            (&[(150, 1), (1, 0)], Replace(1), Replace(1)),
            // There are enough of them. Those of which nothing is left do not count.
            (
                &[(0, 4), (1, 1), (0, 4), (1, 1), (1, 1), (0, 4), (1, 1)],
                Replace(6),
                Replace(6),
            ),
            // Nothing is left at all.
            (&[(0, 4)], LookFurther, Replace(1)),
            (&[(0, 4), (0, 1)], LookFurther, Replace(2)),
            // A single message has to stay anyway.
            (&[(0, 1)], LookFurther, Keep),
        ];
        for (segments, more, end) in cases {
            let rests = rests(segments);
            assert_eq!(plan(&rests, true, &LIMITS), more, "{segments:?}, more");
            assert_eq!(plan(&rests, false, &LIMITS), end, "{segments:?}, end");
        }
    }

    /// Otherwise, an old message would stay until the new one next to it is old, too.
    #[test]
    fn messages_of_different_age_do_not_get_into_the_same_segment() {
        let mut rests = rests(&[(1, 1), (0, 1), (1, 1), (1, 1)]);
        for (times, count) in [
            ([(100, 100), (0, 0), (100, 110), (110, 110)], 4),
            ([(100, 100), (0, 0), (100, 110), (110, 111)], 3),
            ([(100, 100), (0, 0), (100, 111), (100, 100)], 2),
            // The first one counts, not the newest one next to it.
            ([(95, 100), (0, 0), (100, 105), (106, 106)], 3),
            // Segments are deleted in their order, so this one cannot go before the first one anyway.
            ([(100, 100), (0, 0), (5, 5), (110, 110)], 4),
        ] {
            for (rest, (first, newest)) in rests.iter_mut().zip(times) {
                (rest.first_ms, rest.newest_ms) = (first, newest);
            }
            assert_eq!(
                plan(&rests, false, &LIMITS),
                Plan::Replace(count),
                "{times:?}"
            );
        }
    }

    #[test]
    fn a_key_that_is_there_already_needs_no_more_room() {
        let mut last = LastMessages::with_room(10, 2);
        assert!(last.add(b"one", 1) && last.add(b"two", 2) && !last.add(b"three", 3));
        assert!(last.add(b"one", 4));
        assert!(last.has_after(3, b"one") && !last.has_after(4, b"one"));
        assert!(!last.has_after(0, b"three"));
    }
}
