// SPDX-License-Identifier: MIT OR Apache-2.0
//! What consumers ask for: the next message, or what is to become of one that they hold. They can confirm it, give it
//! back, reject it, or ask for more time. All of this is the same for every kind of stream.

use super::{
    decompose_priority_offset, AckResult, Engine, EngineError, NackResult, Poll, ProgressResult,
    WorkGroup,
};
use ironbus_core::clock::Clock;
use ironbus_core::keyshared::MemberId;
use ironbus_core::lease::{ExtendOutcome, LeaseToken, NackOutcome};
use ironbus_core::types::Offset;
use ironbus_proto::message::AckOp;
use ironbus_storage::dlq::DeadLetterReason;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::segment::{OwnedRecord, StorageError};
use ironbus_storage::streamset::StreamId;

/// What a group reads of its stream. Each part has groups of its own, with positions and leases of their own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamPart {
    /// Everything. The stream has neither partitions nor priority levels.
    Whole,
    /// One of its partitions.
    Partition(u32),
    /// All of its priority levels. The offset of a message says which level it has.
    Levels,
}

impl StreamPart {
    /// The number of the log that the message with this offset is in, and its offset there. A stream without partitions
    /// and priority levels has only one log, which has no number.
    fn locate(self, offset: Offset) -> (Option<u32>, Offset) {
        match self {
            StreamPart::Whole => (None, offset),
            StreamPart::Partition(partition) => (Some(partition), offset),
            StreamPart::Levels => {
                let (level, offset) = decompose_priority_offset(offset.get());
                (Some(level), offset)
            }
        }
    }
}

/// Names a group of consumers.
#[derive(Clone, Copy, Debug)]
pub struct GroupRef<'a> {
    /// The stream that it reads. The default one is `""`.
    pub stream: &'a str,
    /// What it reads of the stream.
    pub part: StreamPart,
    /// Its name.
    pub name: &'a str,
}

impl<'a> GroupRef<'a> {
    /// The group `name` of a stream that has neither partitions nor priority levels.
    #[must_use]
    pub fn of_stream(stream: &'a str, name: &'a str) -> GroupRef<'a> {
        let part = StreamPart::Whole;
        GroupRef { stream, part, name }
    }

    /// `None` if the stream has a name that no stream can have.
    fn stream_id(&self) -> Option<StreamId> {
        match self.stream {
            "" => Some(StreamId::default_stream()),
            name => StreamId::named(name).ok(),
        }
    }
}

/// What has become of a request to settle a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settled {
    /// It was done.
    Done,
    /// The consumer has had all the time that it can get for the message.
    NoMoreTime,
    /// The consumer does not hold the message any more, so nothing was done.
    NotHeld,
}

/// Whether a consumer holds a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// It does, and it has time left for it.
    InTime,
    /// Its time is over, but nobody has got the message since. So it can still settle it.
    Overdue,
    /// It does not: it has settled the message, or the message was delivered again.
    Lost,
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Gets the next message for the consumer `member` of `group`, or what it has to know instead.
    ///
    /// # Errors
    /// What [`Engine::poll_in_stream_member`], [`Engine::poll_partition`] or [`Engine::poll_priority`] returns.
    pub fn poll_group(
        &mut self,
        group: &GroupRef<'_>,
        member: MemberId,
    ) -> Result<Poll, EngineError> {
        let now = self.log.now_monotonic();
        let GroupRef { stream, part, name } = *group;
        match part {
            StreamPart::Whole => self.poll_in_stream_member(stream, name, member, now),
            StreamPart::Partition(partition) => self.poll_partition(stream, partition, name, now),
            StreamPart::Levels => self.poll_priority(stream, name, now),
        }
    }

    /// Does what a consumer of `group` wants with the message that it holds with `token`. A nack looks at `delay_ms`, as
    /// [`Engine::nack`] says.
    ///
    /// # Errors
    /// [`EngineError::GenerationExhausted`] from a nack, or what [`Engine::term_in`] returns. The consumer still holds
    /// the message then.
    pub fn settle(
        &mut self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
        op: AckOp,
        delay_ms: u64,
    ) -> Result<Settled, EngineError> {
        let is_done = match op {
            AckOp::Ack => self.confirm(group, token) == AckResult::Acked,
            AckOp::Nack => self.give_back(group, token, delay_ms)? == NackResult::Requeued,
            AckOp::Term => self.reject(group, token)? == AckResult::Acked,
            AckOp::Progress => match self.extend(group, token) {
                ProgressResult::Extended => true,
                ProgressResult::CapReached => return Ok(Settled::NoMoreTime),
                ProgressResult::Fenced => false,
            },
        };
        if !is_done {
            return Ok(Settled::NotHeld);
        }
        // Whether the consumers keep up decides how many messages they get at a time (#69).
        match op {
            AckOp::Ack => self.egress_keep_up(),
            AckOp::Nack => self.egress_falling_behind(),
            AckOp::Term | AckOp::Progress => {}
        }
        Ok(Settled::Done)
    }

    /// Whether a consumer of `group` still holds the message that it got with `token`. This changes nothing.
    #[must_use]
    pub fn hold(&self, group: &GroupRef<'_>, token: &LeaseToken) -> Hold {
        let now = self.log.now_monotonic();
        match self.group_with(group, token) {
            // While a group is paused, the time does not run (#771).
            Some((g, token)) if g.leases.holds_active(&token, g.lease_observe_now(now)) => {
                Hold::InTime
            }
            Some((g, token)) if g.leases.deliveries(&token).is_some() => Hold::Overdue,
            _ => Hold::Lost,
        }
    }

    fn confirm(&mut self, group: &GroupRef<'_>, token: &LeaseToken) -> AckResult {
        match group.part {
            StreamPart::Whole => self.ack_in_stream(group.stream, group.name, token),
            StreamPart::Partition(partition) => {
                self.ack_partition(group.stream, partition, group.name, token)
            }
            StreamPart::Levels => self.ack_priority(group.stream, group.name, token),
        }
    }

    pub(super) fn give_back(
        &mut self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
        delay_ms: u64,
    ) -> Result<NackResult, EngineError> {
        let now = self.log.now_monotonic();
        // The highest number means that the consumer has not asked for a delay.
        let asked_nanos = (delay_ms != u64::MAX).then(|| delay_ms.saturating_mul(1_000_000));
        let attempt = self
            .group_with(group, token)
            .and_then(|(g, token)| g.leases.deliveries(&token));
        let delay_nanos = self
            .delivery
            .effective_nack_delay(attempt.unwrap_or(0), asked_nanos);
        let Some((g, token)) = self.group_with_mut(group, token) else {
            return Ok(NackResult::Fenced);
        };
        match g.leases.nack(&token, now, delay_nanos) {
            NackOutcome::Requeued { .. } => Ok(NackResult::Requeued),
            NackOutcome::Fenced => Ok(NackResult::Fenced),
            NackOutcome::Exhausted => Err(EngineError::GenerationExhausted),
        }
    }

    pub(super) fn extend(&mut self, group: &GroupRef<'_>, token: &LeaseToken) -> ProgressResult {
        let now = self.log.now_monotonic();
        let Some((g, token)) = self.group_with_mut(group, token) else {
            return ProgressResult::Fenced;
        };
        match g.leases.extend(&token, now) {
            ExtendOutcome::Extended(_) => ProgressResult::Extended,
            ExtendOutcome::CapReached => ProgressResult::CapReached,
            ExtendOutcome::Fenced => ProgressResult::Fenced,
        }
    }

    pub(super) fn reject(
        &mut self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
    ) -> Result<AckResult, EngineError> {
        // Partitions and priority levels have no dead letters.
        let is_kept = self.dead_letter_exchange.is_some() && group.part == StreamPart::Whole;
        let Some(id) = group.stream_id().filter(|_| is_kept) else {
            return Ok(self.confirm(group, token));
        };
        // Without a valid token, nothing may be copied.
        let attempt = self
            .group_with(group, token)
            .and_then(|(g, token)| g.leases.deliveries(&token));
        let Some(attempt) = attempt else {
            return Ok(AckResult::Fenced);
        };
        if let Some(record) = self.read_if_there(&id, token.offset)? {
            let reason = DeadLetterReason::Rejected;
            self.fan_out_dead_letter(&id, group.name, attempt, &record, reason)?;
            self.counters.dead_lettered = self.counters.dead_lettered.saturating_add(1);
            self.last_dead_lettered = Some(token.offset);
            if !id.is_default() {
                self.registry
                    .record_stream_dead_lettered(id.name().as_bytes());
            }
        }
        let result = self.confirm(group, token);
        if let Some((g, _)) = self.group_with(group, token) {
            let committed = g.cursor.committed().get();
            self.prune_dead_letters(&id, group.name, committed);
        }
        Ok(result)
    }

    /// The message at `offset` of the stream `id`. `None` if it is not there any more: it was compacted away, deleted
    /// because there was no space for new ones, or is damaged.
    fn read_if_there(
        &mut self,
        id: &StreamId,
        offset: Offset,
    ) -> Result<Option<OwnedRecord>, EngineError> {
        let first = |read: Result<Vec<OwnedRecord>, StorageError>| {
            read.map(|records| records.into_iter().next())
        };
        let read = if id.is_default() {
            first(self.log.read_from(offset, 1))
        } else {
            // It can have been closed in the meantime.
            self.ensure_named_stream_open(id)?;
            match (&self.shared_wal, self.streams.get(id)) {
                (Some(wal), _) if offset.get() < wal.stream_earliest(id) => Ok(None),
                (Some(wal), _) => wal.read_at(id, offset.get()),
                (None, Some(log)) => first(log.read_from(offset, 1)),
                (None, None) => Ok(None),
            }
        };
        match read {
            Ok(record) => Ok(record.filter(|record| record.offset == offset)),
            Err(StorageError::Damaged(_) | StorageError::OffsetOutOfRange { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The group, and `token` with the offset that the message has in its log. `None` if there is no such group.
    fn group_with(
        &self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
    ) -> Option<(&WorkGroup, LeaseToken)> {
        let id = group.stream_id()?;
        let (log, offset) = group.part.locate(token.offset);
        let groups = match log {
            None if id.is_default() => &self.groups,
            None => &self.named_streams.get(&id)?.groups,
            Some(number) => &self.partition_consumers.get(&(id, number))?.groups,
        };
        let generation = token.generation;
        Some((groups.get(group.name)?, LeaseToken { offset, generation }))
    }

    /// [`Engine::group_with`] for a change.
    fn group_with_mut(
        &mut self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
    ) -> Option<(&mut WorkGroup, LeaseToken)> {
        let id = group.stream_id()?;
        let (log, offset) = group.part.locate(token.offset);
        let groups = match log {
            None if id.is_default() => &mut self.groups,
            None => &mut self.named_streams.get_mut(&id)?.groups,
            Some(number) => &mut self.partition_consumers.get_mut(&(id, number))?.groups,
        };
        let generation = token.generation;
        Some((
            groups.get_mut(group.name)?,
            LeaseToken { offset, generation },
        ))
    }
}
