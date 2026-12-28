// SPDX-License-Identifier: MIT OR Apache-2.0
//! What consumers ask for: the next message, or what is to become of one that they hold. They can confirm it, give it
//! back, reject it, or ask for more time. All of this is the same for every kind of stream.

use super::poll::only;
use super::{
    decompose_priority_offset, AckResult, Engine, EngineError, LogId, NackResult, Poll,
    ProgressResult, WorkGroup,
};
use ironbus_core::clock::Clock;
use ironbus_core::confirm::ConfirmStatus;
use ironbus_core::cursor::BoundedAck;
use ironbus_core::keyshared::MemberId;
use ironbus_core::lease::{ExtendOutcome, Held, LeaseToken, NackOutcome};
use ironbus_core::types::Offset;
use ironbus_proto::message::AckOp;
use ironbus_storage::dlq::DeadLetterReason;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::segment::OwnedRecord;
use std::time::Duration;

/// What a group reads of its stream. Each part has groups of its own, with positions and leases of their own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StreamPart {
    /// Everything. The stream has neither partitions nor priority levels.
    #[default]
    Whole,
    /// One of its partitions.
    Partition(u32),
    /// All of its priority levels. The offset of a message says which level it has.
    Levels,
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

    /// The log that the message with `token` is in, and the token with the offset that the message has there. `None` if
    /// the stream has a name that no stream can have.
    fn locate(&self, token: &LeaseToken) -> Option<(LogId, LeaseToken)> {
        let LeaseToken { offset, generation } = *token;
        let (part, offset) = match self.part {
            StreamPart::Whole => (None, offset),
            StreamPart::Partition(partition) => (Some(partition), offset),
            StreamPart::Levels => {
                let (level, offset) = decompose_priority_offset(offset.get());
                (Some(level), offset)
            }
        };
        let log = LogId {
            part,
            ..LogId::whole(self.stream).ok()?
        };
        Some((log, LeaseToken { offset, generation }))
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

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// How long a consumer of `group` can do nothing before it has to make room, because others have to wait for it. That is
    /// the time that it has for a message. `None` if nobody has to wait for it.
    ///
    /// - In a key-shared group (#64), the messages with its keys go to no other member.
    /// - A broadcast group (#288) has only one consumer at a time.
    #[must_use]
    pub fn patience_with(&self, group: &GroupRef<'_>) -> Option<Duration> {
        let log = LogId::whole(group.stream).ok()?;
        let g = self.group_at(&log, group.name)?;
        let shares_keys = g.backlog.router().is_some_and(|r| r.member_count() > 1);
        let holds_up_others = shares_keys || g.broadcast;
        holds_up_others.then(|| Duration::from_nanos(self.lease_config.visibility_nanos))
    }

    /// Until when an answer can go on that has its first messages now, on the clock of [`Engine::now_monotonic`].
    ///
    /// The consumer cannot confirm anything before it has the whole answer, which can take long on a slow connection. After
    /// that, it needs time to work on the messages. So this is half of the time that it has for one.
    #[must_use]
    pub fn end_of_answer(&self) -> u64 {
        let half = self.lease_config.visibility_nanos / 2;
        self.log.now_monotonic().saturating_add(half)
    }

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
            StreamPart::Partition(partition) => {
                self.poll_partition_member(stream, partition, name, member, now)
            }
            StreamPart::Levels => self.poll_priority_member(stream, name, member, now),
        }
    }

    /// Does what the consumer `member` of `group` wants with the message that it holds with `token`. Nobody else can do that
    /// (#175). A nack looks at `delay_ms`, as [`Engine::nack`] says.
    ///
    /// # Errors
    /// [`EngineError::GenerationExhausted`] from a nack, or what [`Engine::term_in`] returns. The consumer still holds
    /// the message then.
    pub fn settle(
        &mut self,
        group: &GroupRef<'_>,
        member: MemberId,
        token: &LeaseToken,
        op: AckOp,
        delay_ms: u64,
    ) -> Result<Settled, EngineError> {
        if !self.holds(group, member, token) {
            return Ok(Settled::NotHeld);
        }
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

    /// Whether the consumer `member` of `group` holds the message that it got with `token`. It does until it has settled the
    /// message, or until the message is delivered again, even if its time is over before that.
    pub(super) fn holds(&self, group: &GroupRef<'_>, member: MemberId, token: &LeaseToken) -> bool {
        self.group_with(group, token)
            .is_some_and(|(g, token)| g.backlog.leases().holds(member, &token))
    }

    /// What the consumer `member` of `group` is working on: the messages that it holds, as long as it has time for them.
    /// This decides how many more it can get (#65, #275).
    pub fn held_by(&mut self, group: &GroupRef<'_>, member: MemberId) -> Held {
        let now = self.log.now_monotonic();
        let mut held = Held::default();
        for log in self.logs_of_group(group) {
            if let Some(g) = self.group_at_mut(&log, group.name) {
                // While a group is paused, the time does not run (#771).
                let now = g.lease_observe_now(now);
                let Held { messages, bytes } = g.backlog.held_by(member, now);
                held.messages = held.messages.saturating_add(messages);
                held.bytes = held.bytes.saturating_add(bytes);
            }
        }
        held
    }

    /// Notes that a message has not reached the consumer of `group` that got it with `token`. So nobody holds it. It is
    /// delivered again when its time is over.
    pub fn mark_undelivered(&mut self, group: &GroupRef<'_>, token: &LeaseToken) {
        if let Some((g, token)) = self.group_with_mut(group, token) {
            g.backlog.mark_undelivered(&token);
        }
    }

    /// Confirms the message that a consumer of `group` holds with `token`. This writes nothing to the disk
    /// ([`Engine::save_group_if_due`]).
    pub(super) fn confirm(&mut self, group: &GroupRef<'_>, token: &LeaseToken) -> AckResult {
        self.finish(group, token, ConfirmStatus::Consumed)
    }

    /// Moves `group` past the message that a consumer holds with `token`. A producer that waits for this group hears `status`.
    fn finish(
        &mut self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
        status: ConfirmStatus,
    ) -> AckResult {
        let now = self.log.now_monotonic();
        let max_runs = self.max_acked_ahead_runs;
        let is_awaited = !self.waiting.is_empty();
        let Some((log, token)) = group.locate(token) else {
            return AckResult::Fenced;
        };
        // A stream that is in use stays open (#565). If it is closed, it stays closed: its log is not needed here, and
        // its groups are in memory as long as one has a lease.
        if self.streams.is_open(&log.stream) {
            self.streams.touch(&log.stream);
        }
        // A group is not created here. Without a poll before, there is nothing to confirm.
        let Some(g) = self.group_at_mut(&log, group.name) else {
            return AckResult::Fenced;
        };
        g.last_activity = now;
        let before = g.backlog.committed();
        // The next message with this key can be for a consumer that waits.
        let is_key_of_another = is_awaited && g.backlog.is_key_of_another(token.offset);
        let ack = g.backlog.confirm(&token, max_runs);
        let committed = g.backlog.committed();
        if is_key_of_another || ack == Some(BoundedAck::Shed) {
            self.wake(&log, group.name);
        } else if committed != before {
            self.wake_if_full(&log, group.name);
        }
        match ack {
            None => return AckResult::Fenced,
            Some(BoundedAck::Shed) => {
                // The group has confirmed too many messages out of order to remember this one as well (#543). So it comes
                // again. Until then, no later message with its key is delivered.
                self.acked_ahead_shed = self.acked_ahead_shed.saturating_add(1);
                return AckResult::Acked;
            }
            Some(BoundedAck::Recorded | BoundedAck::Duplicate) => {}
        }
        let committed = committed.get();
        self.counters.acks = self.counters.acks.saturating_add(1);
        self.registry.record_group_consumed(group.name.as_bytes());
        if log.stream.is_default() {
            self.sync_consumer_lag(group.name, committed);
            self.tell_producers(group.name, only(token.offset), status);
        } else {
            let stream = log.stream.name().as_bytes();
            self.registry.record_stream_acked(stream);
        }
        let took = self.log.now_monotonic().saturating_sub(now);
        self.registry.observe_consume_nanos(took);
        AckResult::Acked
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
            .and_then(|(g, token)| g.backlog.leases().deliveries(&token));
        let delay_nanos = self
            .delivery
            .effective_nack_delay(attempt.unwrap_or(0), asked_nanos);
        let Some((log, token)) = group.locate(token) else {
            return Ok(NackResult::Fenced);
        };
        let Some(g) = self.group_at_mut(&log, group.name) else {
            return Ok(NackResult::Fenced);
        };
        g.last_activity = now;
        match g.backlog.nack(&token, now, delay_nanos) {
            NackOutcome::Requeued { .. } => {
                self.wake(&log, group.name);
                Ok(NackResult::Requeued)
            }
            NackOutcome::Fenced => Ok(NackResult::Fenced),
            NackOutcome::Exhausted => Err(EngineError::GenerationExhausted),
        }
    }

    pub(super) fn extend(&mut self, group: &GroupRef<'_>, token: &LeaseToken) -> ProgressResult {
        let now = self.log.now_monotonic();
        let Some((g, token)) = self.group_with_mut(group, token) else {
            return ProgressResult::Fenced;
        };
        g.last_activity = now;
        match g.backlog.extend(&token, now) {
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
        if !self.dead_letters.has_exchange() {
            return Ok(self.finish(group, token, ConfirmStatus::DeadLettered));
        }
        // Without a valid token, nothing may be copied.
        let held = self.group_with(group, token);
        let attempt = held.and_then(|(g, token)| g.backlog.leases().deliveries(&token));
        let (Some((log, at)), Some(attempt)) = (group.locate(token), attempt) else {
            return Ok(AckResult::Fenced);
        };
        if let Some(record) = self.read_if_there(&log, at.offset)? {
            let reason = DeadLetterReason::Rejected;
            self.keep_dead_letter(&log, group.name, attempt, &record, reason)?;
            self.counters.dead_lettered = self.counters.dead_lettered.saturating_add(1);
            self.last_dead_lettered = Some(at.offset);
            if !log.stream.is_default() {
                let stream = log.stream.name().as_bytes();
                self.registry.record_stream_dead_lettered(stream);
            }
        }
        let result = self.finish(group, token, ConfirmStatus::DeadLettered);
        if let Some(g) = self.group_at(&log, group.name) {
            let committed = g.backlog.committed().get();
            self.dead_letters.prune(&log, group.name, committed);
        }
        Ok(result)
    }

    /// The message at `offset` of `log`. `None` if it is not there any more: it was compacted away, deleted because
    /// there was no space for new ones, or is damaged.
    fn read_if_there(
        &mut self,
        log: &LogId,
        offset: Offset,
    ) -> Result<Option<OwnedRecord>, EngineError> {
        if log.part.is_none() && !log.stream.is_default() {
            // It can have been closed in the meantime.
            self.ensure_named_stream_open(&log.stream)?;
        }
        let Some(source) = self.source_of(log) else {
            return Ok(None);
        };
        if offset < source.earliest() {
            return Ok(None);
        }
        match source.read(offset) {
            Ok(Ok(record)) => Ok(record.filter(|record| record.offset == offset)),
            Ok(Err(_)) | Err(EngineError::MissingRecord { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The group, and `token` with the offset that the message has in its log. `None` if there is no such group.
    pub(super) fn group_with(
        &self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
    ) -> Option<(&WorkGroup, LeaseToken)> {
        let (log, token) = group.locate(token)?;
        Some((self.group_at(&log, group.name)?, token))
    }

    /// [`Engine::group_with`] for a change.
    fn group_with_mut(
        &mut self,
        group: &GroupRef<'_>,
        token: &LeaseToken,
    ) -> Option<(&mut WorkGroup, LeaseToken)> {
        let (log, token) = group.locate(token)?;
        Some((self.group_at_mut(&log, group.name)?, token))
    }
}
