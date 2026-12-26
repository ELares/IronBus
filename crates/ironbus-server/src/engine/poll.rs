// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a consumer gets its next message. This is the same for every kind of stream.

use super::{
    compose_priority_offset, read_one, Backpressure, Counters, DamageGap, Delivery, Engine,
    EngineError, NamedStream, Poll, WorkGroup,
};
use crate::registry::MetricRegistry;
use ironbus_core::clock::Clock;
use ironbus_core::confirm::ConfirmStatus;
use ironbus_core::delay::is_undue;
use ironbus_core::delivery::{DeliveryConfig, Disposition};
use ironbus_core::keyshared::{MemberId, RouteDecision};
use ironbus_core::lease::{Claim, LeaseConfig, LeaseToken};
use ironbus_core::partition::PartitionIndex;
use ironbus_core::subject::{Subject, SubjectPattern};
use ironbus_core::ttl::{decode_ttl_headers, is_expired, Ttl};
use ironbus_core::types::Offset;
use ironbus_storage::damage::DamagedRange;
use ironbus_storage::dlq::DeadLetterReason;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::Log;
use ironbus_storage::segment::OwnedRecord;
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::StreamId;

/// Names one of the logs that messages are in. A stream has one, or one for each of its partitions or priority levels.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LogId {
    pub(super) stream: StreamId,
    /// The number of the partition or priority level.
    pub(super) part: Option<u32>,
}

impl LogId {
    /// The log of a stream that has only one. The default stream has the name `""`.
    ///
    /// # Errors
    /// [`EngineError::InvalidStreamName`] if no stream can have this name.
    pub(super) fn whole(stream: &str) -> Result<LogId, EngineError> {
        let stream = match stream {
            "" => StreamId::default_stream(),
            name => StreamId::named(name)?,
        };
        Ok(LogId { stream, part: None })
    }
}

/// Where a group gets its messages from.
enum Source<'a, F: Filesystem, C: Clock + Clone> {
    Log(&'a Log<F, C>),
    /// The messages of one stream in the log that all named streams share.
    Shared(&'a SharedWal<F, C>, &'a StreamId),
}

impl<F: Filesystem, C: Clock + Clone> Source<'_, F, C> {
    /// The first message that has not been deleted.
    fn earliest(&self) -> Offset {
        match self {
            Source::Log(log) => log.earliest_offset(),
            Source::Shared(wal, stream) => Offset::new(wal.stream_earliest(stream)),
        }
    }

    /// The offset after the last message that is on the disk.
    fn end(&self) -> Offset {
        match self {
            Source::Log(log) => log.flushed_offset(),
            Source::Shared(wal, stream) => Offset::new(wal.stream_durable_len(stream)),
        }
    }

    fn read(&self, offset: Offset) -> Result<Result<OwnedRecord, DamagedRange>, EngineError> {
        match self {
            Source::Log(log) => read_one(log.read_from(offset, 1), offset),
            Source::Shared(wal, stream) => read_one(wal.read_at(stream, offset.get()), offset),
        }
    }
}

/// What there is at an offset, for one consumer.
enum Seen {
    /// Nothing that it could get now. The message is confirmed or leased. Or it is for another consumer of a key-shared
    /// group, or has to wait for an earlier one with the same key.
    Taken,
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

impl WorkGroup {
    /// Moves the group past a message that it does not get, or not any more.
    fn pass(&mut self, offset: Offset) {
        self.cursor.ack(offset);
        self.leases.forget(offset, u64::MAX);
        if let Some(router) = self.router.as_mut() {
            router.clear_offset(offset);
        }
    }

    /// Moves the group past the messages from `from` up to `to`, which nobody can get. Returns where it goes on. That is
    /// before `to` if a consumer has already confirmed one of them, or still holds it.
    fn skip(&mut self, from: Offset, to: Offset, now: u64) -> Offset {
        for offset in from.get()..to.get() {
            let offset = Offset::new(offset);
            if self.cursor.is_acked(offset) || !self.leases.is_claimable(offset, now) {
                return offset;
            }
            self.pass(offset);
        }
        to
    }

    /// Moves the group to `to`, because the messages before it are done, or have been deleted. What it knows about later
    /// ones stays. Returns how far its position has moved. It never moves back.
    pub(super) fn move_up_to(&mut self, to: Offset) -> u64 {
        let before = self.cursor.committed().get();
        self.cursor.commit_up_to(to);
        self.leases.release_below(to);
        if let Some(router) = self.router.as_mut() {
            router.retain_above(to);
        }
        self.cursor.committed().get() - before
    }
}

/// One poll: what it looks at, and what it changes.
struct Scan<'a, F: Filesystem, C: Clock + Clone> {
    stream: &'a StreamId,
    source: Source<'a, F, C>,
    group: &'a mut WorkGroup,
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
        if self.group.pause_active(self.now) {
            return Ok(Found::Nothing);
        }
        let from = self.group.cursor.committed();
        let to = self.source.earliest();
        if from < to {
            self.group.move_up_to(to);
            let cause = Cause::Deleted;
            return Ok(Found::Gap { from, to, cause });
        }
        let filter = self.group.filter.clone();
        let pattern = filter
            .as_deref()
            .and_then(|text| SubjectPattern::parse(text).ok());
        let last = self.source.end().get();
        let end = from.get().saturating_add(u64::from(window)).min(last);
        // Where a run of messages begins that the group does not want.
        let mut unwanted_from = None;
        for offset in from.get()..end {
            let offset = Offset::new(offset);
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
                Seen::Taken | Seen::Unwanted => None,
                // The messages after it wait, too, so that they stay in order.
                Seen::NotDue => return Ok(Found::Nothing),
                Seen::Expired(record) => self.expire(offset, record)?,
                Seen::Free(record) => self.take(offset, record)?,
                Seen::Compacted(to) => Some(self.skip(offset, to, Cause::Compacted)),
                Seen::Damaged(range) => {
                    Some(self.skip(offset, Offset::new(range.to), Cause::Damaged(range)))
                }
            };
            if let Some(found) = found {
                return Ok(found);
            }
        }
        Ok(match unwanted_from {
            Some(from) => {
                let (to, cause) = (Offset::new(end), Cause::Unwanted);
                Found::Gap { from, to, cause }
            }
            None if end < last && self.group.cursor.committed() > from => Found::Passed,
            None => Found::Nothing,
        })
    }

    fn look_at(
        &mut self,
        offset: Offset,
        member: MemberId,
        pattern: Option<&SubjectPattern<'_>>,
    ) -> Result<Seen, EngineError> {
        let group = &mut *self.group;
        if group.cursor.is_acked(offset) || !group.leases.is_claimable(offset, self.now) {
            return Ok(Seen::Taken);
        }
        let record = match group.read_ahead.take() {
            Some(record) if record.offset == offset => record,
            _ => match self.source.read(offset)? {
                Ok(record) => record,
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
        if is_expired(ttl, record.timestamp_ms, self.now_unix_millis) {
            return Ok(Seen::Expired(record));
        }
        if is_undue(&record.headers, self.now_unix_millis) {
            return Ok(Seen::NotDue);
        }
        match &group.router {
            Some(router)
                if router.decide(member, &record.key, offset) != RouteDecision::Deliver =>
            {
                Ok(Seen::Taken)
            }
            _ => Ok(Seen::Free(record)),
        }
    }

    fn pass_unwanted(&mut self, offset: Offset) {
        self.group.pass(offset);
        self.counters.filtered = self.counters.filtered.saturating_add(1);
        if !self.stream.is_default() {
            let name = self.stream.name().as_bytes();
            self.registry.record_stream_filtered(name);
        }
    }

    /// Moves the group past messages that nobody can get.
    fn skip(&mut self, from: Offset, to: Offset, cause: Cause) -> Found {
        let to = self.group.skip(from, to, self.now);
        Found::Gap { from, to, cause }
    }

    /// Deals with a message whose time is over.
    fn expire(
        &mut self,
        offset: Offset,
        record: OwnedRecord,
    ) -> Result<Option<Found>, EngineError> {
        if !self.buries_expired {
            self.group.pass(offset);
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

    /// Leases a message to the consumer, unless there are too many retries at the moment or it was delivered too often.
    fn take(&mut self, offset: Offset, record: OwnedRecord) -> Result<Option<Found>, EngineError> {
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
        if let Some(router) = self.group.router.as_mut() {
            router.mark_in_flight(&record.key, offset);
        }
        self.counters.delivered = self.counters.delivered.saturating_add(1);
        if deliveries > 1 {
            self.counters.redelivered = self.counters.redelivered.saturating_add(1);
        }
        if !self.stream.is_default() {
            let name = self.stream.name().as_bytes();
            self.registry.record_stream_delivered(name);
        }
        Ok(Some(Found::Message(Delivery {
            offset,
            token,
            deliveries,
            record,
        })))
    }

    fn claim(&mut self, offset: Offset) -> Result<Option<(LeaseToken, u32)>, EngineError> {
        match self.group.leases.claim(offset, self.now) {
            Claim::Granted { token, deliveries } => Ok(Some((token, deliveries))),
            Claim::InFlight => Ok(None),
            Claim::Exhausted => Err(EngineError::GenerationExhausted),
        }
    }

    /// Whether the message must wait because the budget for retries is used up (#402). It is not lost: it comes again
    /// after the delay for its next attempt, and this one does not count. A message that nobody has had yet is no retry.
    fn is_put_off(&mut self, offset: Offset) -> bool {
        let leases = &mut self.group.leases;
        let Some(attempts) = leases.pending_redelivery_attempt(offset, self.now) else {
            return false;
        };
        if !Engine::<F, C>::retry_budget_throttle(self.backpressure, self.now) {
            return false;
        }
        let backoff = self.delivery.nack_backoff(attempts.saturating_add(1));
        let delay = backoff.max(self.lease_config.visibility_nanos.max(1));
        leases.defer_redelivery(offset, self.now, delay);
        true
    }
}

/// Whether the message was published with a subject that `pattern` matches (#594). Without a subject it is never wanted, not
/// even with the pattern `>`.
fn is_wanted(pattern: &SubjectPattern<'_>, record: &OwnedRecord) -> bool {
    core::str::from_utf8(&record.subject)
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
    /// The message is leased to the consumer. If it does not settle the message in time, the message comes again, to this
    /// consumer or to another one. The group is created if there is none, and starts with the first message.
    ///
    /// In a key-shared group (#64), a consumer gets only the messages whose keys are assigned to it, and a message only
    /// comes after all earlier ones with the same key are settled. Any other group ignores `member`.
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
        // Now that somebody reads there, retention keeps the messages that the group has not read yet (#424).
        g.touched = true;
        self.poll_log(&log, group, member, now)
    }

    /// Gets the next message in the partition `partition` of `stream` for `group`, or what the consumer has to know
    /// instead. A group has a position of its own in each partition.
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
        let stream = StreamId::named(stream)?;
        self.group_of_part(&stream, partition, group, now)?;
        let part = Some(partition);
        self.poll_log(&LogId { stream, part }, group, MemberId::default(), now)
    }

    /// Gets the next message of the priority stream `stream` for `group`, or what the consumer has to know instead: from
    /// the highest priority level that has one (#553). So a lower level gets its turn only when all higher ones are done.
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
        // In each level, because retention keeps what a group has not read yet only where it knows the group.
        for level in 0..levels {
            self.group_of_part(&stream, level, group, now)?;
        }
        let part = None;
        let mut log = LogId { stream, part };
        for level in (0..levels).rev() {
            log.part = Some(level);
            match self.poll_log(&log, group, MemberId::default(), now)? {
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
                self.bury(log, name, token.offset, deliveries, &record, reason)?;
                let offset = token.offset;
                Ok(Poll::Parked { offset, record })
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
        // Partitions and priority levels have no dead letters.
        let buries_expired =
            self.dead_letter_expired && self.dead_letter_exchange.is_some() && log.part.is_none();
        let (groups, source) = match (log.part, &self.shared_wal) {
            (Some(part), _) => {
                let consumers = self
                    .partition_consumers
                    .get_mut(&(log.stream.clone(), part));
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
        let before = group.cursor.committed();
        let mut scan = Scan {
            stream: &log.stream,
            source,
            group,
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
        let committed = scan.group.cursor.committed();
        if log.stream.is_default() && committed != before {
            self.sync_consumer_lag(name, committed.get());
        }
        found
    }

    /// Puts a message that nobody gets any more into the dead letters, and then moves the group past it. If this fails, its
    /// lease stays, so it is tried again when that is over, and nothing is copied twice (see
    /// [`Engine::fan_out_dead_letter`]).
    pub(super) fn bury(
        &mut self,
        log: &LogId,
        name: &str,
        offset: Offset,
        deliveries: u32,
        record: &OwnedRecord,
        reason: DeadLetterReason,
    ) -> Result<(), EngineError> {
        // Partitions and priority levels have no dead letters.
        if log.part.is_none() {
            self.fan_out_dead_letter(&log.stream, name, deliveries, record, reason)?;
        }
        let Some(g) = self.group_at_mut(log, name) else {
            return Ok(());
        };
        g.pass(offset);
        let committed = g.cursor.committed().get();
        self.counters.dead_lettered = self.counters.dead_lettered.saturating_add(1);
        self.last_dead_lettered = Some(offset);
        if log.stream.is_default() {
            self.sync_consumer_lag(name, committed);
            // A producer can wait for this group to confirm the message (#497). It never will.
            if name == self.confirm_group {
                self.confirm_registry
                    .terminate(offset, ConfirmStatus::DeadLettered);
            }
        } else {
            let stream = log.stream.name().as_bytes();
            self.registry.record_stream_dead_lettered(stream);
        }
        if log.part.is_none() {
            self.prune_dead_letters(&log.stream, name, committed);
        }
        Ok(())
    }

    /// The group `name` of the partition or priority level `part` of `stream`. It is created if there is none.
    fn group_of_part(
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
        let consumers = self
            .partition_consumers
            .entry((stream.clone(), part))
            .or_insert_with(NamedStream::new);
        consumers.group(name, self.max_groups, self.lease_config, now)
    }

    /// The group `name` that reads `log`.
    pub(super) fn group_at(&self, log: &LogId, name: &str) -> Option<&WorkGroup> {
        let groups = match log.part {
            Some(part) => {
                let key = (log.stream.clone(), part);
                &self.partition_consumers.get(&key)?.groups
            }
            None if log.stream.is_default() => &self.groups,
            None => &self.named_streams.get(&log.stream)?.groups,
        };
        groups.get(name)
    }

    /// [`Engine::group_at`] for a change.
    pub(super) fn group_at_mut(&mut self, log: &LogId, name: &str) -> Option<&mut WorkGroup> {
        let groups = match log.part {
            Some(part) => {
                let key = (log.stream.clone(), part);
                &mut self.partition_consumers.get_mut(&key)?.groups
            }
            None if log.stream.is_default() => &mut self.groups,
            None => &mut self.named_streams.get_mut(&log.stream)?.groups,
        };
        groups.get_mut(name)
    }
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
