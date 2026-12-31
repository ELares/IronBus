// SPDX-License-Identifier: MIT OR Apache-2.0
//! The compaction of a log ([`crate::compaction`]), as far as it changes the log itself.
//!
//! What takes long is done by [tasks](Task), one after the other. They only read finished segments, and write into a new file
//! that is not part of the log yet. The log creates this file, makes it part of itself when it is complete, and deletes the
//! segments whose place it takes. So nothing else has to wait for more than a few syncs of the disk.

use super::{Log, SegmentSlot, HOUSEKEEPING_PAUSE_NANOS};
use crate::background::{Permit, Task};
use crate::checkpoint::SlotCheckpoint;
use crate::compaction::pass::{
    copy, look, plan, read_keys, Keys, LastMessages, Limits, Plan, Rest, Rests, Rules, Source,
};
use crate::compaction::{CompactionConfig, CompactionMode, CompactionOutcome};
use crate::fs::Filesystem;
use crate::io::RandomAccessFile;
use crate::naming::segment_file_name;
use crate::segment::{unstable_read, SegmentWriter, StorageError};
use ironbus_core::clock::Clock;
use ironbus_core::format::{
    COMPACTION_META_LEN, SEGMENT_FLAG_COMPACTED, SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN,
};
use ironbus_core::segment::{CompactionMeta, SegmentFooter, SegmentHeader};
use ironbus_core::types::{Offset, Seq};
use std::ops::Range;
use std::sync::Arc;

/// The file with [`Cleaned`].
const FILE: &str = "compacted.ckpt";

/// After a failure, the next pass waits for [`HOUSEKEEPING_PAUSE_NANOS`]. If that one fails, too, the time doubles, but not more
/// often than this.
const MOST_DOUBLINGS: u32 = 6;

/// How many bytes a compacted segment has besides its records.
const FRAMING_BYTES: u64 = (SEGMENT_HEADER_LEN + SEGMENT_FOOTER_LEN + COMPACTION_META_LEN) as u64;

/// What the log knows of its earlier passes. It is saved after each of them.
///
/// Without the file, all messages count as new. So the first pass after an update finds what older versions have left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Cleaned {
    /// The messages before this offset have been compared with each other: if two of them have the same key, the older one is
    /// gone, or it is in a segment that was left out.
    end: u64,
    /// The segments that were left out are between these two offsets. Deletions after the first one must stay as long as they
    /// are there: without them, an older message of the same key would count again.
    left_out_from: u64,
    left_out_to: u64,
}

impl Cleaned {
    const LEN: usize = 24;

    fn encode(&self) -> Vec<u8> {
        [self.end, self.left_out_from, self.left_out_to]
            .iter()
            .flat_map(|offset| offset.to_le_bytes())
            .collect()
    }

    fn decode(bytes: &[u8]) -> Option<Cleaned> {
        let bytes: &[u8; Self::LEN] = bytes.try_into().ok()?;
        let field = |n: usize| {
            let mut field = [0; 8];
            field.copy_from_slice(&bytes[n * 8..(n + 1) * 8]);
            u64::from_le_bytes(field)
        };
        Some(Cleaned {
            end: field(0),
            left_out_from: field(1),
            left_out_to: field(2),
        })
    }

    /// Adds a segment that is left out.
    fn leave_out(&mut self, segment: &Range<u64>) {
        if self.left_out_from == self.left_out_to {
            self.left_out_from = segment.start;
        }
        self.left_out_from = self.left_out_from.min(segment.start);
        self.left_out_to = self.left_out_to.max(segment.end);
    }

    fn load<F: Filesystem>(fs: &F, log_end: Offset) -> Result<Cleaned, StorageError> {
        if !fs.exists(FILE)? {
            return Ok(Cleaned::default());
        }
        let (_, saved) = SlotCheckpoint::<_, { Self::LEN }>::open(fs.open(FILE)?)?;
        let saved = saved.into_option().and_then(|saved| Self::decode(&saved));
        let mut saved = saved.unwrap_or_default();
        if saved.end > log_end.get() {
            // The log has lost its end, so the next messages get offsets that the lost ones had.
            saved = Cleaned::default();
            saved.save(fs)?;
        }
        Ok(saved)
    }

    fn save<F: Filesystem>(&self, fs: &F) -> Result<(), StorageError> {
        let is_new = !fs.exists(FILE)?;
        let file = if is_new {
            fs.create_new(FILE)?
        } else {
            fs.open(FILE)?
        };
        SlotCheckpoint::<_, { Self::LEN }>::open(file)?
            .0
            .write(&self.encode())?;
        if is_new {
            fs.sync_dir()?;
        }
        Ok(())
    }
}

/// What a log has to do with its compaction.
#[derive(Debug)]
pub(super) struct Compaction<File: RandomAccessFile> {
    cleaned: Cleaned,
    /// The pass that is going on.
    pass: Option<Pass<File>>,
    /// The id of the segment that this pass writes. It is not part of the log yet, but nothing else can have this id.
    new_segment: Option<u64>,
    /// What the last check of whether a pass is due has found, and its answer. As long as it finds the same, it does not have
    /// to look at all segments again.
    checked: Option<(Finished, bool)>,
    /// How many passes have failed since the last one that has not.
    failures: u32,
    /// [`Log::housekeep`] starts no pass before this, on the monotonic clock.
    resumes_at: u64,
}

/// What it depends on whether a pass is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Finished {
    start: u64,
    end: u64,
    is_full: bool,
    min_dirty_ratio_permille: u32,
}

/// One pass through all finished segments of a log.
#[derive(Debug)]
struct Pass<File: RandomAccessFile> {
    /// What it does now.
    step: Step<File>,
    mode: CompactionMode,
    limits: Limits,
    /// See [`CompactionConfig::spare_bytes`].
    spare_bytes: Option<u64>,
    /// What the log knows after this pass, except for the end.
    cleaned: Cleaned,
    /// The keys that have been read, until all are.
    keys: Option<LastMessages>,
    rules: Rules,
    /// The pass has read the keys of the segments before this offset. When it has all of them, it has looked at the segments
    /// before it.
    next: u64,
    /// The segments that it has looked at, but for which it has not decided yet what to do. They come one after the other.
    rests: Vec<Rest>,
    /// Segments in which it has found damaged records.
    damaged: Vec<u64>,
    /// From here on, the next pass has to look for keys again, because the disk had no space for some segments.
    no_space_at: Option<u64>,
    outcome: CompactionOutcome,
    /// This comes last, so that the task has ended before somebody else gets it.
    _permit: Option<Permit>,
}

#[derive(Debug)]
enum Step<File: RandomAccessFile> {
    /// It decides what comes next.
    Next,
    ReadKeys(Task<Result<Keys, StorageError>>),
    Look(Task<Result<Rests, StorageError>>),
    Copy(Copying<File>),
}

impl<File: RandomAccessFile + 'static> Step<File> {
    fn is_running(&self) -> bool {
        match self {
            Step::Next => false,
            Step::ReadKeys(task) => !task.is_done(),
            Step::Look(task) => !task.is_done(),
            Step::Copy(copying) => !copying.task.is_done(),
        }
    }
}

type Copied<File> = Result<Result<SegmentWriter<File>, u64>, StorageError>;

/// A new segment that is being written.
#[derive(Debug)]
struct Copying<File: RandomAccessFile> {
    task: Task<Copied<File>>,
    /// The segments whose place it takes. They are the first ones of [`Pass::rests`].
    sources: Vec<u64>,
    covers: CompactionMeta,
}

impl<File: RandomAccessFile> Pass<File> {
    fn in_background(&self) -> bool {
        self.mode == CompactionMode::InBackground
    }

    /// Leaves out a segment for good, or as long as it is there.
    fn leave_out(&mut self, segment: &Range<u64>) {
        self.cleaned.leave_out(segment);
        self.keep_deletions_from(segment.start);
        self.next = segment.end;
    }

    /// Leaves the segments from `offset` on to a later pass, because the disk has no space for what is left of them. This one
    /// can still go on with others after that, but it has to look at them again, because deletions must stay there now.
    fn put_off(&mut self, offset: u64) {
        // If there is no space for a single message either, some segments before the last offset stay, too.
        let first = self.no_space_at.map_or(offset, |at| at.min(offset));
        self.no_space_at = Some(first);
        self.keep_deletions_from(offset);
        self.rests.retain(|rest| rest.end <= offset);
        self.next = offset;
    }

    fn keep_deletions_from(&mut self, offset: u64) {
        self.rules.deletions_end = self.rules.deletions_end.min(offset);
    }
}

impl<File: RandomAccessFile> Compaction<File> {
    /// The compaction of a log that ends at `log_end`.
    pub(super) fn open<F: Filesystem<File = File>>(
        fs: &F,
        log_end: Offset,
    ) -> Result<Compaction<File>, StorageError> {
        Ok(Compaction {
            cleaned: Cleaned::load(fs, log_end)?,
            pass: None,
            new_segment: None,
            checked: None,
            failures: 0,
            resumes_at: 0,
        })
    }

    /// The id of a segment that is not part of the log yet.
    pub(super) fn new_segment(&self) -> Option<u64> {
        self.new_segment
    }

    /// Whether a pass is going on.
    pub(super) fn is_going_on(&self) -> bool {
        self.pass.is_some()
    }
}

impl<F: Filesystem, C: Clock> Log<F, C> {
    /// Compacts the log if that is due ([`crate::compaction`]). Only [`Log::housekeep`] does this for a broker.
    ///
    /// The outcome is empty if no pass has ended, which can take many calls ([`CompactionConfig::mode`]).
    ///
    /// # Errors
    /// Returns [`StorageError::WriterFrozen`] if the log cannot be written to any more, or the error that has ended the pass.
    /// The log is as good as before then: it has either the old segments or the new one. Files of the other are deleted before
    /// anything else is, or by the next [`Log::open`].
    pub fn maybe_compact(
        &mut self,
        config: &CompactionConfig,
    ) -> Result<CompactionOutcome, StorageError> {
        self.compact(config, Offset::new(u64::MAX), 0)
    }

    /// Does what [`Log::maybe_compact`] does, but only with segments that end before `covered`, and so that no message has to
    /// stay for much longer than `max_age_ms` because it is in one segment with newer ones.
    fn compact(
        &mut self,
        config: &CompactionConfig,
        covered: Offset,
        max_age_ms: u64,
    ) -> Result<CompactionOutcome, StorageError> {
        if !config.enabled {
            if self.compaction.is_going_on() {
                self.end_compaction();
            }
            return Ok(CompactionOutcome::default());
        }
        if config.is_paused {
            return Ok(CompactionOutcome::default());
        }
        if self.at_rest.is_encrypted() {
            return Err(StorageError::EncryptedMaintenanceUnsupported);
        }
        if !self.is_writable() {
            return Err(StorageError::WriterFrozen);
        }
        let pass = match self.compaction.pass.take() {
            Some(pass) => Some(pass),
            None => self.start_pass(config, covered, max_age_ms)?,
        };
        let Some(mut pass) = pass else {
            return Ok(CompactionOutcome::default());
        };
        while !pass.step.is_running() {
            match self.go_on(&mut pass) {
                Ok(true) if pass.mode != CompactionMode::AtOnce => break,
                Ok(true) => {}
                Ok(false) => return self.finish_pass(&pass),
                Err(e) => {
                    drop(pass);
                    self.discard_new_segment();
                    let _ = self.finish_deletions();
                    return Err(e);
                }
            }
        }
        self.compaction.pass = Some(pass);
        Ok(CompactionOutcome::default())
    }

    /// Does the part of [`Log::housekeep`] that is about compaction. After a failure, this waits.
    pub(super) fn compact_in_turn(
        &mut self,
        config: &CompactionConfig,
        covered: Offset,
        max_age_ms: u64,
    ) -> Result<(), StorageError> {
        let now = self.now_monotonic();
        if !self.compaction.is_going_on() && now < self.compaction.resumes_at {
            return Ok(());
        }
        let result = self.compact(config, covered, max_age_ms);
        if result.is_err() {
            self.pause_compaction();
        }
        result.map(|_| ())
    }

    /// Lets the next pass wait, and the longer the more have failed.
    fn pause_compaction(&mut self) {
        let doublings = self.compaction.failures.min(MOST_DOUBLINGS);
        self.compaction.failures = self.compaction.failures.saturating_add(1);
        self.compaction.resumes_at = self
            .now_monotonic()
            .saturating_add(HOUSEKEEPING_PAUSE_NANOS << doublings);
    }

    /// Where a pass would end that only has segments that end before `covered`, if it is due now.
    ///
    /// It is due if the messages that are new since the last one take up a certain part of the log, or if there are any and the
    /// log needs space ([`CompactionConfig::when_full`]).
    pub(crate) fn next_pass(&mut self, config: &CompactionConfig, covered: Offset) -> Option<u64> {
        let last = self.segments.last()?.covered_base_offset();
        if !config.enabled || self.compaction.is_going_on() {
            return None;
        }
        let end = if covered.get() < last {
            self.segment_start(covered).get()
        } else {
            last
        };
        let found = Finished {
            start: self.earliest_offset().get(),
            end,
            is_full: config.when_full && (self.is_disk_full || self.is_at_capacity()),
            min_dirty_ratio_permille: config.min_dirty_ratio_permille,
        };
        if let Some((checked, is_due)) = self.compaction.checked {
            if checked == found {
                return is_due.then_some(end);
            }
        }
        let (mut all, mut new) = (0u64, 0u64);
        for (slot, segment) in self.finished_in(found.start..end) {
            if self.is_segment_remote(slot.id) {
                continue;
            }
            all += slot.record_bytes;
            if segment.end > self.compaction.cleaned.end {
                new += slot.record_bytes;
            }
        }
        let share = u128::from(new) * 1000;
        let is_enough =
            found.is_full || share >= u128::from(all) * u128::from(config.min_dirty_ratio_permille);
        let is_due = new > 0 && is_enough;
        self.compaction.checked = Some((found, is_due));
        is_due.then_some(end)
    }

    /// Starts a pass if one is due and no other log has one in the background.
    fn start_pass(
        &mut self,
        config: &CompactionConfig,
        covered: Offset,
        max_age_ms: u64,
    ) -> Result<Option<Pass<F::File>>, StorageError> {
        let Some(end) = self.next_pass(config, covered) else {
            return Ok(None);
        };
        let in_background = config.mode == CompactionMode::InBackground;
        let permit = in_background.then(Permit::take);
        if matches!(permit, Some(None)) {
            return Ok(None);
        }
        self.finish_deletions()?;
        let start = self.earliest_offset().get();
        let mut cleaned = self.compaction.cleaned;
        if cleaned.left_out_to <= start {
            (cleaned.left_out_from, cleaned.left_out_to) = (0, 0);
        }
        let has_left_out = cleaned.left_out_from < cleaned.left_out_to;
        let next = self.segment_start(Offset::new(cleaned.end)).get();
        let messages = self
            .finished_in(next..end)
            .map(|(slot, _)| slot.record_count);
        let keys = LastMessages::with_room(messages.sum(), config.max_keys.max(1));
        let deletions_before_ms = self
            .clock
            .now_unix_millis()
            .saturating_sub(config.tombstone_ttl_ms);
        Ok(Some(Pass {
            step: Step::Next,
            mode: config.mode,
            limits: Limits {
                bytes: self.config.roll_bytes().saturating_sub(FRAMING_BYTES),
                segments: config.max_source_segments.max(1),
                age_ms: if max_age_ms == 0 {
                    u64::MAX
                } else {
                    max_age_ms / 8
                },
            },
            spare_bytes: config.spare_bytes,
            cleaned,
            keys: Some(keys),
            rules: Rules {
                last: Arc::new(LastMessages::with_room(0, 0)),
                end,
                deletions_end: if has_left_out {
                    cleaned.left_out_from
                } else {
                    u64::MAX
                },
                deletions_before_ms,
            },
            next,
            rests: Vec::new(),
            damaged: Vec::new(),
            no_space_at: None,
            outcome: CompactionOutcome::default(),
            _permit: permit.flatten(),
        }))
    }

    /// Takes over what the last task of the pass has done, and starts the next one. Returns `false` if there is none.
    fn go_on(&mut self, pass: &mut Pass<F::File>) -> Result<bool, StorageError> {
        match std::mem::replace(&mut pass.step, Step::Next) {
            Step::Next => {}
            Step::ReadKeys(task) => {
                let keys = task.finish()??;
                for offset in keys.damaged {
                    self.note_damage(pass, offset);
                }
                pass.rules.end = keys.no_room_at.unwrap_or(pass.rules.end);
                pass.keys = Some(keys.last);
            }
            Step::Look(task) => {
                let found = task.finish()??;
                pass.next = found.rests.last().map_or(pass.next, |rest| rest.end);
                pass.rests.extend(found.rests);
                if let Some(offset) = found.damaged {
                    self.note_damage(pass, offset);
                }
            }
            Step::Copy(copying) => self.finish_copy(pass, copying)?,
        }
        // The old segments have to be gone before the next new one comes ([`Leftovers`](super::Leftovers)).
        self.delete_some_leftovers()?;
        if !self.leftovers.ids.is_empty() {
            return Ok(true);
        }
        if let Some(keys) = pass.keys.take() {
            pass.step = match self.read_next_keys(pass, keys)? {
                Ok(step) => step,
                Err(all_keys) => {
                    pass.rules.last = Arc::new(all_keys);
                    pass.next = 0;
                    Step::Next
                }
            };
            return Ok(true);
        }
        self.decide(pass)
    }

    /// Lets a task read the next keys, or returns the ones that have been read if there are no more.
    #[allow(clippy::type_complexity)]
    fn read_next_keys(
        &self,
        pass: &mut Pass<F::File>,
        keys: LastMessages,
    ) -> Result<Result<Step<F::File>, LastMessages>, StorageError> {
        let next: Vec<_> = self
            .finished_in(pass.next..pass.rules.end)
            .filter(|(slot, _)| !self.is_segment_remote(slot.id))
            .take(pass.limits.segments)
            .collect();
        let Some((_, last)) = next.last() else {
            return Ok(Err(keys));
        };
        pass.next = last.end;
        let sources = self.open_sources(&next)?;
        let from = pass.cleaned.end;
        let task = Task::start(pass.in_background(), move |pace| {
            read_keys(keys, &sources, from, pace)
        });
        Ok(Ok(Step::ReadKeys(task?)))
    }

    /// Decides what to do with the segments that the pass has looked at, and starts the next task. Returns `false` if there is
    /// nothing left to do.
    fn decide(&mut self, pass: &mut Pass<F::File>) -> Result<bool, StorageError> {
        loop {
            // Retention can have deleted some.
            let start = self.earliest_offset().get();
            pass.rests.retain(|rest| rest.start >= start);
            let next = self.finished_in(pass.next..pass.rules.end).next();
            let has_more = next
                .as_ref()
                .is_some_and(|(slot, _)| self.can_be_compacted(pass, slot));
            match self.choose(pass, has_more) {
                Plan::LookFurther => {
                    let segments = self.finished_in(pass.next..pass.rules.end);
                    let segments =
                        segments.take_while(|(slot, _)| self.can_be_compacted(pass, slot));
                    let segments: Vec<_> = segments.take(pass.limits.segments).collect();
                    let sources = self.open_sources(&segments)?;
                    let rules = pass.rules.clone();
                    pass.step = Step::Look(Task::start(pass.in_background(), move |pace| {
                        look(&rules, &sources, pace)
                    })?);
                    return Ok(true);
                }
                Plan::Keep if !pass.rests.is_empty() => {
                    pass.rests.remove(0);
                }
                // If there was another segment that can be compacted, the plan would be to look at it.
                Plan::Keep => match next {
                    Some((_, segment)) => pass.leave_out(&segment),
                    None => return Ok(false),
                },
                Plan::Replace(count) if self.has_space_for(pass, count) => {
                    self.start_copy(pass, count)?;
                    return Ok(true);
                }
                Plan::Replace(count) => {
                    let end = pass.rests[count - 1].end;
                    pass.put_off(pass.rests[0].start);
                    pass.next = end;
                }
            }
        }
    }

    /// Whether a new segment can take the place of this one. It could not say which messages are damaged in the old one, and one
    /// that is not on this disk has a copy that must stay the same.
    fn can_be_compacted(&self, pass: &Pass<F::File>, slot: &SegmentSlot) -> bool {
        !pass.damaged.contains(&slot.id)
            && !self.is_segment_damaged(slot.id)
            && !self.is_segment_remote(slot.id)
    }

    /// The plan for the segments that the pass has looked at. If the disk does not have enough space for it, the plan is to
    /// replace as few of them as possible, but there need not be enough for that either.
    fn choose(&self, pass: &mut Pass<F::File>, has_more: bool) -> Plan {
        let decision = plan(&pass.rests, has_more, &pass.limits);
        let has_space = |decision, pass: &Pass<F::File>| match decision {
            Plan::Replace(count) => self.has_space_for(pass, count),
            Plan::Keep | Plan::LookFurther => true,
        };
        if has_space(decision, pass) {
            return decision;
        }
        let limits = Limits {
            segments: 1,
            ..pass.limits
        };
        let decision = plan(&pass.rests, has_more, &limits);
        if has_space(decision, pass) {
            return decision;
        }
        // If nothing is left of the first ones, a single message is enough to replace them. It has to go later.
        let is_empty = |rest: &&Rest| rest.records == 0;
        let empty = pass.rests.iter().take_while(is_empty).count();
        match plan(&pass.rests[..empty], false, &pass.limits) {
            Plan::Replace(count) => {
                pass.put_off(pass.rests[count - 1].end);
                Plan::Replace(count)
            }
            Plan::Keep | Plan::LookFurther => decision,
        }
    }

    /// Whether the disk has space for what is left of the first `count` segments that the pass has looked at. What the log keeps
    /// free ([`LogConfig::min_free_bytes`](super::LogConfig::min_free_bytes)) is for others, but it may use some of that
    /// ([`CompactionConfig::spare_bytes`]): when it is done, there is more space than before.
    fn has_space_for(&self, pass: &Pass<F::File>, count: usize) -> bool {
        let rests = &pass.rests[..count];
        let mut bytes: u64 = rests.iter().map(|rest| rest.bytes).sum();
        if bytes == 0 {
            // The last message stays then.
            let last = rests.iter().rev().find(|rest| rest.last.is_some());
            bytes = last.map_or(0, |rest| rest.last_bytes);
        }
        self.fs.disk_space().map_or(true, |disk| {
            let kept = disk.min_free(self.config.min_free_bytes);
            let spare = pass.spare_bytes.unwrap_or(kept - kept / 2);
            disk.free
                >= kept
                    .saturating_sub(spare)
                    .saturating_add(bytes + FRAMING_BYTES)
        })
    }

    /// Creates the segment that takes the place of the first `count` ones that the pass has looked at, and lets a task write
    /// what is left of them into it.
    fn start_copy(&mut self, pass: &mut Pass<F::File>, count: usize) -> Result<(), StorageError> {
        let group = &pass.rests[..count];
        let all = group[0].start..group[count - 1].end;
        // A segment always has a message.
        let is_empty = group.iter().all(|rest| rest.records == 0);
        let last = if is_empty {
            group.iter().rev().find_map(|rest| rest.last)
        } else {
            None
        };
        let has_something = |id: u64| {
            let rest = group.iter().find(|rest| rest.id == id);
            rest.is_some_and(|rest| rest.records > 0 || (last.is_some() && rest.last == last))
        };
        let sources = self.finished_in(all.clone());
        let sources: Vec<_> = sources.filter(|(slot, _)| has_something(slot.id)).collect();
        let first = group.iter().find_map(|rest| rest.first).or(last);
        let ids: Vec<u64> = group.iter().map(|rest| rest.id).collect();

        let sources = self.open_sources(&sources)?;
        let (Some(first), Some(source)) = (first, sources.first()) else {
            return Err(unstable_read(ids[0]));
        };
        // Offsets and sequence numbers grow alike.
        let header = source.reader.header();
        let distance = header.base_seq.get().wrapping_sub(header.base_offset.get());
        let seq_of = |offset: u64| offset.wrapping_add(distance);
        let covers = CompactionMeta {
            covered_base_offset: all.start,
            covered_end_offset: all.end,
            covered_base_seq: seq_of(all.start),
            covered_end_seq: seq_of(all.end),
            highest_covered_source_id: ids.iter().copied().max().unwrap_or(0),
        };
        let id = self.next_fresh_segment_id()?;
        let name = segment_file_name(id);
        // A segment that could not be started can have left something behind.
        if self.fs.exists(&name)? {
            self.fs.remove(&name)?;
        }
        self.compaction.new_segment = Some(id);
        let header = SegmentHeader {
            segment_id: id,
            base_seq: Seq::new(seq_of(first)),
            base_offset: Offset::new(first),
            created_unix_ms: self.clock.now_unix_millis(),
            flags: SEGMENT_FLAG_COMPACTED,
            key: None,
        };
        let mut writer = SegmentWriter::create_compacted(self.fs.create_new(&name)?, header)?;
        // Without its header, a start after a power loss could not tell that the file is not finished. This has to be safe
        // before the log starts another segment, because a start only expects a file without a header at the end.
        writer.sync()?;
        let rules = pass.rules.clone();
        let task = Task::start(pass.in_background(), move |pace| {
            copy(&rules, &sources, last, writer, pace)
        })?;
        pass.step = Step::Copy(Copying {
            task,
            sources: ids,
            covers,
        });
        Ok(())
    }

    /// Makes the new segment part of the log, now that everything is in it.
    fn finish_copy(
        &mut self,
        pass: &mut Pass<F::File>,
        copying: Copying<F::File>,
    ) -> Result<(), StorageError> {
        let Copying {
            task,
            sources,
            covers,
        } = copying;
        let writer = match task.finish()?? {
            Ok(writer) => writer,
            Err(damaged) => {
                self.discard_new_segment();
                self.note_damage(pass, damaged);
                // What comes after it has to be decided again, because deletions must stay there now.
                let segment = self.segment_start(Offset::new(damaged)).get();
                pass.rests.retain(|rest| rest.end <= segment);
                pass.next = segment;
                return Ok(());
            }
        };
        let header = *writer.header();
        let last_seq = writer.last_seq();
        let slot = SegmentSlot {
            id: header.segment_id,
            base_offset: header.base_offset.get(),
            record_count: u64::from(writer.record_count()),
            max_timestamp_ms: writer.max_timestamp_ms(),
            record_bytes: writer.write_pos().saturating_sub(SEGMENT_HEADER_LEN as u64),
            compacted_covered: Some(covers),
        };
        let footer = SegmentFooter {
            segment_id: header.segment_id,
            last_seq,
            record_count: writer.record_count(),
            damaged_records: 0,
        };
        // Until this, a start takes the old segments and deletes the new one.
        writer.seal_compacted(&footer, &covers)?;
        self.fs.sync_dir()?;
        // From now on, it is the other way round.
        self.compaction.new_segment = None;
        let messages: u64 = self.replace_with(slot).iter().map(|s| s.record_count).sum();
        self.leftovers.ids.extend(&sources);
        pass.rests.drain(..sources.len());

        let outcome = &mut pass.outcome;
        if outcome.compacted_segment_id.is_none() {
            outcome.covered_base_offset = covers.covered_base_offset;
        }
        outcome.covered_end_offset = covers.covered_end_offset;
        outcome.compacted_segment_id = Some(slot.id);
        outcome.source_segments += sources.len() as u64;
        outcome.survivors += slot.record_count;
        outcome.dropped += messages.saturating_sub(slot.record_count);
        Ok(())
    }

    /// Replaces the segments that the compacted one covers with it. Returns what they were.
    fn replace_with(&mut self, compacted: SegmentSlot) -> Vec<SegmentSlot> {
        let covers = compacted.compacted_covered;
        let start = compacted.covered_base_offset();
        let end = covers.map_or(start, |covers| covers.covered_end_offset);
        let index = |offset: u64| {
            self.segments
                .partition_point(|slot| slot.covered_base_offset() < offset)
        };
        let range = index(start)..index(end);
        let sources: Vec<SegmentSlot> = self.segments.splice(range, [compacted]).collect();
        self.sealed_record_bytes = self
            .sealed_record_bytes
            .saturating_add(compacted.record_bytes);
        self.total_record_count = self
            .total_record_count
            .saturating_add(compacted.record_count);
        for source in &sources {
            self.sealed_record_bytes = self.sealed_record_bytes.saturating_sub(source.record_bytes);
            self.total_record_count = self.total_record_count.saturating_sub(source.record_count);
            self.evict_segment_index(source.id);
        }
        sources
    }

    /// Remembers that there is a damaged record at `offset` or right after it, so that its segment stays as it is.
    fn note_damage(&self, pass: &mut Pass<F::File>, offset: u64) {
        if offset < self.earliest_offset().get() {
            return; // it is gone
        }
        let slot = &self.segments[self.segment_index_for(offset)];
        if !self.is_segment_damaged(slot.id) {
            // This tells the log.
            let _ = self.read_range(Offset::new(offset), 1, None);
        }
        pass.damaged.push(slot.id);
    }

    /// The finished segments that start within `range`, and which offsets they have. If the last one is finished, it still does
    /// not count, because it is not known where it ends.
    fn finished_in(
        &self,
        range: Range<u64>,
    ) -> impl Iterator<Item = (SegmentSlot, Range<u64>)> + '_ {
        let first = self
            .segments
            .partition_point(|slot| slot.covered_base_offset() < range.start);
        self.segments[first..]
            .windows(2)
            .map(|pair| {
                let offsets = pair[0].covered_base_offset()..pair[1].covered_base_offset();
                (pair[0], offsets)
            })
            .take_while(move |(_, offsets)| offsets.start < range.end)
    }

    fn open_sources(
        &self,
        segments: &[(SegmentSlot, Range<u64>)],
    ) -> Result<Vec<Source<F::File>>, StorageError> {
        let open = |(slot, offsets): &(SegmentSlot, Range<u64>)| {
            let start = SEGMENT_HEADER_LEN as u64;
            Ok(Source {
                reader: self.open_reader(slot.id)?,
                start: (offsets.start, start),
                end: (offsets.end, start + slot.record_bytes),
            })
        };
        segments.iter().map(open).collect()
    }

    /// Saves what the pass has done.
    fn finish_pass(&mut self, pass: &Pass<F::File>) -> Result<CompactionOutcome, StorageError> {
        let old = self.compaction.cleaned;
        // The messages that supersede others in the segments that were left out are all after the old end or in these.
        let end = match pass.no_space_at {
            Some(start) => start.max(old.end),
            None => pass.rules.end,
        };
        let cleaned = Cleaned {
            end,
            ..pass.cleaned
        };
        self.compaction.checked = None;
        if cleaned != old {
            // If this cannot be saved, the next start knows what the last one has saved. Then the first pass after it does some
            // of the work again.
            self.compaction.cleaned = cleaned;
            cleaned.save(&self.fs)?;
        }
        if pass.no_space_at.is_some() {
            self.pause_compaction();
        } else {
            self.compaction.failures = 0;
        }
        if pass.in_background() {
            // Now it is the turn of another log.
            let next = self
                .now_monotonic()
                .saturating_add(HOUSEKEEPING_PAUSE_NANOS);
            self.compaction.resumes_at = self.compaction.resumes_at.max(next);
        }
        let outcome = pass.outcome;
        if outcome.compacted_segment_id.is_some() || pass.no_space_at.is_some() {
            tracing::info!(
                log = self.fs.location(),
                segments = outcome.source_segments,
                messages_kept = outcome.survivors,
                messages_dropped = outcome.dropped,
                needs_space = pass.no_space_at.is_some(),
                "compacted the log"
            );
        }
        Ok(outcome)
    }

    /// Ends the pass that is going on, if there is one. The file that it writes has to be deleted then.
    pub(super) fn end_compaction(&mut self) {
        self.compaction.pass = None;
        self.discard_new_segment();
    }

    fn discard_new_segment(&mut self) {
        self.leftovers
            .ids
            .extend(self.compaction.new_segment.take());
    }

    /// Stops writing the segment that is to take the place of the oldest one and others. If the oldest one was deleted alone,
    /// a start after a crash would take the unfinished new one for the only segment that has these messages.
    pub(super) fn release_oldest(&mut self) {
        let (Some(pass), Some(oldest)) = (&mut self.compaction.pass, self.segments.first()) else {
            return;
        };
        if matches!(&pass.step, Step::Copy(copying) if copying.sources.contains(&oldest.id)) {
            pass.step = Step::Next;
            self.discard_new_segment();
        }
    }

    /// Makes sure that the messages from `offset` on count as new, because they are about to be cut off, and others will get
    /// their offsets.
    pub(super) fn forget_compaction_from(&mut self, offset: u64) -> Result<(), StorageError> {
        self.end_compaction();
        let old = self.compaction.cleaned;
        if old.end > offset {
            let cleaned = Cleaned { end: offset, ..old };
            cleaned.save(&self.fs)?;
            self.compaction.cleaned = cleaned;
        }
        self.compaction.checked = None;
        Ok(())
    }
}
