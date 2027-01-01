// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a consumer gets its next message. This is the same for every kind of stream.

use super::logs::{LogId, Source};
use super::tenant_limits::GroupLimit;
use super::{
    compose_priority_offset, Backpressure, Counters, DamageGap, Delivery, Engine, EngineError,
    NamedStream, Poll, WorkGroup,
};
use crate::registry::MetricRegistry;
use ironbus_core::clock::Clock;
use ironbus_core::confirm::{ConfirmRegistry, ConfirmStatus};
use ironbus_core::delay::decode_due_headers;
use ironbus_core::delivery::{DeliveryConfig, Disposition};
use ironbus_core::keyshared::MemberId;
use ironbus_core::lease::{Claim, LeaseConfig, LeaseToken};
use ironbus_core::partition::PartitionIndex;
use ironbus_core::subject::{Subject, SubjectPattern};
use ironbus_core::ttl::{decode_ttl_headers, Deadline, Ttl};
use ironbus_core::types::Offset;
use ironbus_storage::damage::DamagedRange;
use ironbus_storage::dlq::DeadLetterReason;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::segment::OwnedRecord;
use ironbus_storage::streamset::StreamId;
use std::ops::Range;

/// What there is at an offset, for one consumer.
enum Seen {
    /// The message is for another consumer of the key-shared group, or has to wait for an earlier one with the same key.
    Reserved,
    /// Compaction has removed the messages up to this offset.
    Compacted(Offset),
    Damaged(DamagedRange),
    /// The group has a subject filter that does not match.
    Unwanted,
    /// Nobody is to get it any more.
    Expired(OwnedRecord),
    /// Nobody is to get it yet.
    NotDue,
    Free(OwnedRecord),
}

/// What a poll has found.
enum Found {
    Nothing,
    /// Nothing yet, but the group has been moved, and there is more behind its window.
    Passed,
    Message(Delivery),
    /// A message for the dead letters. Until it is there, it is leased like one that was delivered.
    Dead {
        token: LeaseToken,
        deliveries: u32,
        record: OwnedRecord,
        reason: DeadLetterReason,
    },
    /// The group has been moved past messages that it does not get.
    Gap {
        from: Offset,
        to: Offset,
        cause: Cause,
    },
}

/// Why a group does not get some messages.
enum Cause {
    /// They were deleted before the group read them.
    Deleted,
    Compacted,
    Damaged(DamagedRange),
    Unwanted,
}

/// One poll: what it looks at, and what it changes.
struct Scan<'a, F: Filesystem, C: Clock + Clone> {
    stream: &'a StreamId,
    source: Source<'a, F, C>,
    group: &'a mut WorkGroup,
    /// The producers that wait until this group has confirmed their messages (#497). `None` if they wait for another one.
    producers: Option<&'a mut ConfirmRegistry>,
    counters: &'a mut Counters,
    registry: &'a mut MetricRegistry,
    backpressure: &'a mut Backpressure,
    delivery: &'a DeliveryConfig,
    lease_config: LeaseConfig,
    default_ttl: Ttl,
    /// Whether expired messages go to the dead letters.
    buries_expired: bool,
    now: u64,
    now_unix_millis: u64,
}

impl<F: Filesystem, C: Clock + Clone> Scan<'_, F, C> {
    /// Finds the first message that `member` can get, among the `window` messages after the position of the group.
    fn next(&mut self, member: MemberId, window: u32) -> Result<Found, EngineError> {
        self.group.due_at = None;
        if self.group.pause_active(self.now) {
            return Ok(Found::Nothing);
        }
        let from = self.group.backlog.committed();
        let to = self.source.earliest();
        if from < to {
            // The producers heard of it when these were deleted.
            self.group.backlog.move_up_to(to);
            let cause = Cause::Deleted;
            return Ok(Found::Gap { from, to, cause });
        }
        let filter = self.group.filter.clone();
        let pattern = filter
            .as_deref()
            .and_then(|text| SubjectPattern::parse(text).ok());
        let last = self.source.end();
        let end = from.get().saturating_add(u64::from(window));
        let end = Offset::new(end).min(last);
        // Where a run of messages begins that the group does not want. It ends before `at`.
        let mut unwanted_from = None;
        let mut at = from;
        loop {
            let backlog = &mut self.group.backlog;
            let offset = backlog.next_free(member, at, self.now, self.now_unix_millis);
            if let Some(from) = unwanted_from.filter(|_| offset > at || offset >= end) {
                let (to, cause) = (at, Cause::Unwanted);
                return Ok(Found::Gap { from, to, cause });
            }
            if offset >= end {
                break;
            }
            at = Offset::new(offset.get() + 1);
            let seen = self.look_at(offset, member, pattern.as_ref());
            if matches!(seen, Ok(Seen::Unwanted)) {
                self.pass_unwanted(offset);
                unwanted_from = unwanted_from.or(Some(offset));
                continue;
            }
            if let Some(from) = unwanted_from {
                // First, the consumer is told about them. The next poll goes on here.
                if let Ok(Seen::Free(record)) = seen {
                    self.group.read_ahead = Some(record);
                }
                let (to, cause) = (offset, Cause::Unwanted);
                return Ok(Found::Gap { from, to, cause });
            }
            let found = match seen? {
                Seen::Reserved | Seen::Unwanted => None,
                // The messages after it wait, too, so that they stay in order.
                Seen::NotDue => return Ok(Found::Nothing),
                Seen::Expired(record) => self.expire(offset, record)?,
                Seen::Free(record) => self.take(offset, member, record)?,
                Seen::Compacted(to) => Some(self.skip(offset, to, Cause::Compacted)),
                Seen::Damaged(range) => {
                    Some(self.skip(offset, Offset::new(range.to), Cause::Damaged(range)))
                }
            };
            if let Some(found) = found {
                return Ok(found);
            }
        }
        if end < last && self.group.backlog.committed() > from {
            return Ok(Found::Passed);
        }
        Ok(Found::Nothing)
    }

    fn look_at(
        &mut self,
        offset: Offset,
        member: MemberId,
        pattern: Option<&SubjectPattern<'_>>,
    ) -> Result<Seen, EngineError> {
        let group = &mut *self.group;
        let record = match group.read_ahead.take() {
            Some(record) if record.offset == offset => record,
            _ => match self.source.read(offset)? {
                Ok(Some(record)) => record,
                Ok(None) => return Ok(Seen::Compacted(self.source.end())),
                // Compaction can have removed the messages before the damaged ones.
                Err(range) if offset.get() < range.from => {
                    return Ok(Seen::Compacted(Offset::new(range.from)));
                }
                Err(range) => return Ok(Seen::Damaged(range)),
            },
        };
        if record.offset != offset {
            return Ok(Seen::Compacted(record.offset));
        }
        if pattern.is_some_and(|pattern| !is_wanted(pattern, &record)) {
            return Ok(Seen::Unwanted);
        }
        let (own_ttl, _) = decode_ttl_headers(&record.headers);
        let ttl = Ttl::lower_of(own_ttl, self.default_ttl);
        let deadline = ttl.deadline_from(record.timestamp_ms);
        if deadline.is_some_and(|deadline| deadline.is_expired_at(self.now_unix_millis)) {
            return Ok(Seen::Expired(record));
        }
        let due_at = decode_due_headers(&record.headers).map(Deadline::at_unix_millis);
        if let Some(due_at) = due_at.filter(|due| !due.is_expired_at(self.now_unix_millis)) {
            // It can be too old before that.
            group.due_at = Some(deadline.map_or(due_at, |deadline| deadline.min(due_at)));
            return Ok(Seen::NotDue);
        }
        if !group.backlog.admit(member, offset, &record.key, deadline) {
            return Ok(Seen::Reserved);
        }
        Ok(Seen::Free(record))
    }

    fn pass_unwanted(&mut self, offset: Offset) {
        self.pass(offset);
        self.counters.filtered = self.counters.filtered.saturating_add(1);
        if !self.stream.is_default() {
            let name = self.stream.name().as_bytes();
            self.registry.record_stream_filtered(name);
        }
    }

    /// Moves the group past messages that nobody can get.
    fn skip(&mut self, from: Offset, to: Offset, cause: Cause) -> Found {
        let to = self.group.backlog.skip(from, to, self.now);
        self.give_up(from..to);
        Found::Gap { from, to, cause }
    }

    /// Moves the group past a message that it does not get, or not any more.
    fn pass(&mut self, offset: Offset) {
        self.group.backlog.pass(offset);
        self.give_up(only(offset));
    }

    /// The producers of these messages hear that nobody will confirm them.
    fn give_up(&mut self, messages: Range<Offset>) {
        if let Some(producers) = &mut self.producers {
            producers.end(messages, ConfirmStatus::DeadLettered);
        }
    }

    /// Deals with a message whose time is over.
    fn expire(
        &mut self,
        offset: Offset,
        record: OwnedRecord,
    ) -> Result<Option<Found>, EngineError> {
        if !self.buries_expired {
            self.pass(offset);
            self.counters.expired = self.counters.expired.saturating_add(1);
            return Ok(None);
        }
        let reason = DeadLetterReason::TtlExpired;
        Ok(self.claim(offset)?.map(|(token, deliveries)| Found::Dead {
            token,
            deliveries,
            record,
            reason,
        }))
    }

    /// Leases a message to `member`, unless there are too many retries at the moment or it was delivered too often.
    fn take(
        &mut self,
        offset: Offset,
        member: MemberId,
        record: OwnedRecord,
    ) -> Result<Option<Found>, EngineError> {
        if self.is_put_off(offset) {
            return Ok(None);
        }
        let Some((token, deliveries)) = self.claim(offset)? else {
            return Ok(None);
        };
        if self.delivery.disposition(deliveries) == Disposition::DeadLetter {
            let reason = DeadLetterReason::MaxDeliverExceeded;
            return Ok(Some(Found::Dead {
                token,
                deliveries,
                record,
                reason,
            }));
        }
        let delivery = Delivery {
            offset,
            token,
            deliveries,
            record,
        };
        let (key, size) = (&delivery.record.key, delivery.size());
        let backlog = &mut self.group.backlog;
        backlog.mark_delivered(member, offset, key, size);
        self.counters.delivered = self.counters.delivered.saturating_add(1);
        if deliveries > 1 {
            self.counters.redelivered = self.counters.redelivered.saturating_add(1);
        }
        if !self.stream.is_default() {
            let name = self.stream.name().as_bytes();
            self.registry.record_stream_delivered(name);
        }
        Ok(Some(Found::Message(delivery)))
    }

    fn claim(&mut self, offset: Offset) -> Result<Option<(LeaseToken, u32)>, EngineError> {
        match self.group.backlog.claim(offset, self.now) {
            Claim::Granted { token, deliveries } => Ok(Some((token, deliveries))),
            Claim::InFlight => Ok(None),
            Claim::Exhausted => Err(EngineError::GenerationExhausted),
        }
    }

    /// Whether the message must wait because the budget for retries is used up (#402). It is not lost: it comes again
    /// after the delay for its next attempt, and this one does not count. A message that nobody has had yet is no retry.
    fn is_put_off(&mut self, offset: Offset) -> bool {
        let backlog = &mut self.group.backlog;
        let attempts = backlog
            .leases()
            .pending_redelivery_attempt(offset, self.now);
        let Some(attempts) = attempts else {
            return false;
        };
        if !Engine::<F, C>::retry_budget_throttle(self.backpressure, self.now) {
            return false;
        }
        let backoff = self.delivery.nack_backoff(attempts.saturating_add(1));
        let delay = backoff.max(self.lease_config.visibility_nanos.max(1));
        backlog.defer_redelivery(offset, self.now, delay);
        true
    }
}

/// Whether the message was published with a subject that `pattern` matches (#594). Without a subject it is never wanted, not
/// even with the pattern `>`.
fn is_wanted(pattern: &SubjectPattern<'_>, record: &OwnedRecord) -> bool {
    core::str::from_utf8(record.subject())
        .ok()
        .and_then(|subject| Subject::parse_literal(subject).ok())
        .is_some_and(|subject| pattern.matches(&subject))
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Gets the next message for the group `group` of the default stream, for a consumer that has no
    /// [`MemberId`]. See [`Engine::poll_in_stream_member`].
    ///
    /// # Errors
    /// As [`Engine::poll_in_stream_member`].
    pub fn poll_in(&mut self, group: &str, now: u64) -> Result<Poll, EngineError> {
        self.poll_in_stream("", group, now)
    }

    /// Gets the next message for the consumer `member` of the group `group` of the default stream. See
    /// [`Engine::poll_in_stream_member`].
    ///
    /// # Errors
    /// As [`Engine::poll_in_stream_member`].
    pub fn poll_in_member(
        &mut self,
        group: &str,
        member: MemberId,
        now: u64,
    ) -> Result<Poll, EngineError> {
        self.poll_in_stream_member("", group, member, now)
    }

    /// Gets the next message for the group `group` of `stream`, for a consumer that has no [`MemberId`]. See
    /// [`Engine::poll_in_stream_member`].
    ///
    /// # Errors
    /// As [`Engine::poll_in_stream_member`].
    pub fn poll_in_stream(
        &mut self,
        stream: &str,
        group: &str,
        now: u64,
    ) -> Result<Poll, EngineError> {
        self.poll_in_stream_member(stream, group, MemberId::default(), now)
    }

    /// Gets the next message for the consumer `member` of the group `group` of `stream`, or what it has to know instead.
    /// The default stream has the name `""`. `now` is the monotonic time.
    ///
    /// The message is leased to the consumer ([`Engine::held_by`]). If it does not settle the message in time, the message
    /// comes again, to this consumer or to another one. The group is created if there is none, and starts with the first
    /// message.
    ///
    /// In a key-shared group (#64), a consumer gets only the messages whose keys are assigned to it, and a message only
    /// comes after all earlier ones with the same key are settled.
    ///
    /// # Errors
    /// - [`EngineError::InvalidStreamName`] or [`EngineError::InvalidGroupName`].
    /// - [`EngineError::UnknownStream`] if there is no such stream. A stream with partitions or priority levels has polls
    ///   of its own: [`Engine::poll_partition`] and [`Engine::poll_priority`].
    /// - [`EngineError::TooManyGroups`] if the group would be one too many.
    /// - A storage error if the messages cannot be read, or if one cannot be put into the dead letters. In the second
    ///   case, the next poll goes on after it, and it is tried again when its lease is over.
    pub fn poll_in_stream_member(
        &mut self,
        stream: &str,
        group: &str,
        member: MemberId,
        now: u64,
    ) -> Result<Poll, EngineError> {
        let log = LogId::whole(stream)?;
        let g = if log.stream.is_default() {
            // Before the sweep, so that it does not take away the group that is just being used.
            if let Some(g) = self.groups.get_mut(group) {
                g.last_activity = now;
            }
            self.sweep_idle_groups(now);
            self.default_stream_group(group, now)?
        } else {
            self.named_group(&log.stream, group, now)?
        };
        if g.note_use(now) {
            self.save_first_use(&log, group);
        }
        self.poll_log(&log, group, member, now)
    }

    /// Gets the next message in the partition `partition` of `stream` for `group`, for a consumer that has no
    /// [`MemberId`], or what it has to know instead. A group has a position of its own in each partition.
    ///
    /// # Errors
    /// As [`Engine::poll_in_stream_member`], and [`EngineError::UnknownStream`] if there is no such partition.
    pub fn poll_partition(
        &mut self,
        stream: &str,
        partition: u32,
        group: &str,
        now: u64,
    ) -> Result<Poll, EngineError> {
        self.poll_partition_member(stream, partition, group, MemberId::default(), now)
    }

    /// [`Engine::poll_partition`] for the consumer `member`.
    pub(super) fn poll_partition_member(
        &mut self,
        stream: &str,
        partition: u32,
        group: &str,
        member: MemberId,
        now: u64,
    ) -> Result<Poll, EngineError> {
        let (stream, part) = (StreamId::named(stream)?, Some(partition));
        let log = LogId { stream, part };
        if self.group_in(&log, group, now)?.note_use(now) {
            self.save_first_use(&log, group);
        }
        self.poll_log(&log, group, member, now)
    }

    /// Gets the next message of the priority stream `stream` for `group`, for a consumer that has no [`MemberId`], or what
    /// it has to know instead: from the highest priority level that has one (#553). So a lower level gets its turn only
    /// when all higher ones are done.
    ///
    /// All offsets say which level they mean. A consumer gives them back as they are.
    ///
    /// # Errors
    /// As [`Engine::poll_in_stream_member`], and [`EngineError::UnknownStream`] if the stream has no priority levels.
    pub fn poll_priority(
        &mut self,
        stream: &str,
        group: &str,
        now: u64,
    ) -> Result<Poll, EngineError> {
        self.poll_priority_member(stream, group, MemberId::default(), now)
    }

    /// [`Engine::poll_priority`] for the consumer `member`.
    pub(super) fn poll_priority_member(
        &mut self,
        stream: &str,
        group: &str,
        member: MemberId,
        now: u64,
    ) -> Result<Poll, EngineError> {
        let stream = StreamId::named(stream)?;
        self.check_available(stream.name())?;
        let levels = match self.partitioned.get(&stream) {
            Some(levels) if self.priority_streams.contains(&stream) => levels.count().get(),
            _ => {
                return Err(EngineError::UnknownStream {
                    name: stream.name().to_string(),
                })
            }
        };
        let part = None;
        let mut log = LogId { stream, part };
        // In each level, also those that it does not come to now: retention keeps what a group has not read yet only where
        // it knows the group, and the group is in use everywhere.
        for level in 0..levels {
            log.part = Some(level);
            if self.group_in(&log, group, now)?.note_use(now) {
                self.save_first_use(&log, group);
            }
        }
        for level in (0..levels).rev() {
            log.part = Some(level);
            match self.poll_log(&log, group, member, now)? {
                Poll::Idle => {}
                found => return Ok(with_level(PartitionIndex::new(level), found)),
            }
        }
        Ok(Poll::Idle)
    }

    /// Gets the next message in `log` for the consumer `member` of the group `name`, which must exist.
    fn poll_log(
        &mut self,
        log: &LogId,
        name: &str,
        member: MemberId,
        now: u64,
    ) -> Result<Poll, EngineError> {
        let stream = log.stream.name();
        match self.find_next(log, name, member, now)? {
            Found::Nothing => Ok(Poll::Idle),
            Found::Passed => Ok(Poll::Passed),
            Found::Message(delivery) => {
                let took = self.log.now_monotonic().saturating_sub(now);
                self.registry.observe_deliver_nanos(took);
                Ok(Poll::Message(delivery))
            }
            Found::Dead {
                token,
                deliveries,
                record,
                reason,
            } => {
                let offset = token.offset;
                let buried = self.bury(log, name, offset, deliveries, &record, reason);
                // If that has failed, nobody has to wait for it: the others can go on with the messages after this one.
                Ok(buried.map_or(Poll::Passed, |()| Poll::Parked { offset, record }))
            }
            Found::Gap { from, to, cause } => Ok(match cause {
                Cause::Deleted => self.truncated(stream, name, from.get(), to.get()),
                Cause::Compacted => Poll::Compacted { from, to },
                Cause::Damaged(range) => {
                    Poll::Damaged(self.damage_gap(stream, name, from, to, &range))
                }
                Cause::Unwanted => Poll::Filtered { from, to },
            }),
        }
    }

    fn find_next(
        &mut self,
        log: &LogId,
        name: &str,
        member: MemberId,
        now: u64,
    ) -> Result<Found, EngineError> {
        let now_unix_millis = self.log.now_unix_millis();
        let buries_expired = self.dead_letter_expired && self.dead_letters.has_exchange();
        let (groups, source) = match (log.part, &self.shared_wal) {
            (Some(part), _) => {
                let consumers = self.partition_consumers.get_mut(log);
                let parts = self.partitioned.get(&log.stream);
                let log = parts.and_then(|parts| parts.partition(PartitionIndex::new(part)));
                (consumers.map(|c| &mut c.groups), log.map(Source::Log))
            }
            (None, _) if log.stream.is_default() => {
                (Some(&mut self.groups), Some(Source::Log(&self.log)))
            }
            (None, shared) => {
                let consumers = self.named_streams.get_mut(&log.stream);
                let source = match shared {
                    Some(wal) => Some(Source::Shared(wal, &log.stream)),
                    None => self.streams.get(&log.stream).map(Source::Log),
                };
                (consumers.map(|c| &mut c.groups), source)
            }
        };
        let (Some(group), Some(source)) = (groups.and_then(|g| g.get_mut(name)), source) else {
            return Ok(Found::Nothing);
        };
        let before = group.backlog.committed();
        let is_awaited = log.stream.is_default() && name == self.confirm_group;
        let mut scan = Scan {
            stream: &log.stream,
            source,
            group,
            producers: is_awaited.then_some(&mut self.confirm_registry),
            counters: &mut self.counters,
            registry: &mut self.registry,
            backpressure: &mut self.backpressure,
            delivery: &self.delivery,
            lease_config: self.lease_config,
            default_ttl: self.default_message_ttl,
            buries_expired,
            now,
            now_unix_millis,
        };
        let found = scan.next(member, self.max_in_flight);
        let committed = scan.group.backlog.committed();
        if committed != before {
            self.wake_if_full(log, name);
        }
        found
    }

    /// Puts a message that nobody gets any more into the dead letters, and then moves the group past it. If this fails, its
    /// lease stays, so it is tried again when that is over, and nothing is copied twice (see
    /// [`Engine::keep_dead_letter`]).
    pub(super) fn bury(
        &mut self,
        log: &LogId,
        name: &str,
        offset: Offset,
        deliveries: u32,
        record: &OwnedRecord,
        reason: DeadLetterReason,
    ) -> Result<(), EngineError> {
        self.keep_dead_letter(log, name, deliveries, record, reason)?;
        let Some(g) = self.group_at_mut(log, name) else {
            return Ok(());
        };
        g.backlog.pass(offset);
        let committed = g.backlog.committed().get();
        self.counters.dead_lettered = self.counters.dead_lettered.saturating_add(1);
        self.last_dead_lettered = Some(offset);
        if log.stream.is_default() {
            self.tell_producers(name, only(offset), ConfirmStatus::DeadLettered);
        } else {
            let stream = log.stream.name().as_bytes();
            self.registry.record_stream_dead_lettered(stream);
        }
        self.dead_letters.prune(log, name, committed);
        self.wake_if_full(log, name);
        Ok(())
    }

    /// The group `name` of the partition or priority level `part` of `stream`. It is created if there is none.
    pub(super) fn group_of_part(
        &mut self,
        stream: &StreamId,
        part: u32,
        name: &str,
        now: u64,
    ) -> Result<&mut WorkGroup, EngineError> {
        self.check_available(stream.name())?;
        let parts = self.partitioned.get(stream);
        if parts.map_or(0, |parts| parts.count().get()) <= part {
            return Err(EngineError::UnknownStream {
                name: stream.name().to_string(),
            });
        }
        let limit = GroupLimit {
            max: self.max_groups,
            shared: self.cross_tenant_sharing_active.then_some(stream.name()),
        };
        let (stream, part) = (stream.clone(), Some(part));
        let consumers = self
            .partition_consumers
            .entry(LogId { stream, part })
            .or_insert_with(NamedStream::new);
        consumers.group(name, limit, self.lease_config, now)
    }
}

/// The range with this message and no other one.
pub(super) fn only(offset: Offset) -> Range<Offset> {
    offset..Offset::new(offset.get().saturating_add(1))
}

/// `poll`, with offsets that say which priority level they mean (#553).
fn with_level(level: PartitionIndex, poll: Poll) -> Poll {
    let tag = |offset| Offset::new(compose_priority_offset(level, offset));
    match poll {
        Poll::Message(delivery) => {
            let offset = tag(delivery.offset);
            let generation = delivery.token.generation;
            Poll::Message(Delivery {
                offset,
                token: LeaseToken { offset, generation },
                ..delivery
            })
        }
        Poll::Parked { offset, record } => {
            let offset = tag(offset);
            Poll::Parked { offset, record }
        }
        Poll::Truncated {
            earliest_retained,
            skipped,
        } => Poll::Truncated {
            earliest_retained: tag(earliest_retained),
            skipped,
        },
        Poll::Compacted { from, to } => {
            let (from, to) = (tag(from), tag(to));
            Poll::Compacted { from, to }
        }
        Poll::Filtered { from, to } => {
            let (from, to) = (tag(from), tag(to));
            Poll::Filtered { from, to }
        }
        Poll::Damaged(gap) => {
            let (from, to) = (tag(gap.from), tag(gap.to));
            Poll::Damaged(DamageGap { from, to, ..gap })
        }
        Poll::Passed | Poll::Idle => poll,
    }
}
