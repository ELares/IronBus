// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a consumer gets with one trip to the engine.
//!
//! A trip to the thread of the engine and back takes several times as long as it takes to find a message there. So a consumer
//! gets as many as it can with each trip, but nobody else has to wait long for that.

use super::waiting::Waiter;
use super::{Delivery, Engine, EngineError, GroupRef, Poll, Settled};
use ironbus_core::clock::Clock;
use ironbus_core::compress::read_descriptor;
use ironbus_core::keyshared::MemberId;
use ironbus_core::lease::LeaseToken;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_proto::message::AckBody;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::segment::OwnedRecord;

/// A step ends after this time. Meanwhile, the engine does nothing else.
pub(super) const STEP_NANOS: u64 = 100_000;

/// It also ends with this many messages and notices.
pub(crate) const STEP_MESSAGES: usize = 256;

/// A shorter message gets a buffer of its own. It comes from a read of its own, and would keep in memory what was read
/// together with it.
const SHORT: usize = 4096;

/// How long an answer to a consumer can be held up by messages that it does not get and is not told about, unless
/// its request says how long the answer may take.
const MAX_QUIET_NANOS: u64 = 1_000_000_000;

/// What the client of a consumer understands.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Abilities {
    /// It can read compressed messages. If not, the broker decompresses them.
    pub reads_compressed: bool,
    /// It is told about messages that compaction has removed.
    pub knows_compacted: bool,
    /// It is told about messages that the filter of its group keeps from it.
    pub knows_filtered: bool,
}

impl Abilities {
    /// How long the payload of a message is for this client.
    pub(crate) fn payload_len(self, flags: RecordFlags, payload: &[u8]) -> usize {
        if self.reads_compressed || !flags.contains(RecordFlags::COMPRESSED) {
            return payload.len();
        }
        read_descriptor(payload).map_or(payload.len(), |(_, _, len, _)| {
            usize::try_from(len).unwrap_or(usize::MAX)
        })
    }

    /// How many bytes a message has for this client.
    pub(crate) fn size_of(self, message: &OwnedRecord) -> usize {
        self.payload_len(message.flags, &message.payload)
            .saturating_add(message.key.len())
            .saturating_add(message.headers.len())
    }

    /// Whether the client hears of this.
    fn is_told(self, found: &Poll) -> bool {
        match found {
            Poll::Idle | Poll::Passed => false,
            Poll::Compacted { .. } => self.knows_compacted,
            Poll::Filtered { .. } => self.knows_filtered,
            _ => true,
        }
    }
}

/// What a consumer can get with one step.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Step {
    pub abilities: Abilities,
    /// At most this many messages and notices.
    pub messages: u32,
    /// No further message once the messages have this many bytes. The size of a message is only known when it is already
    /// leased. So the last one can go over the limit.
    pub bytes: u64,
    /// The same for what they take in the answer. This includes messages that become dead letters. The client does not get
    /// those, but they are in memory until the step is over.
    pub to_send: usize,
    /// Nothing more from this time on.
    pub end: Option<u64>,
    /// A poll can move the group past messages without anything to tell this client. Then the step goes on, because the client
    /// would take an empty answer to mean that there are no messages. But that ends at this time, so that no answer takes too
    /// long. `None` stands for [`MAX_QUIET_NANOS`] after the first of these polls.
    pub quiet_until: Option<u64>,
    /// If there is nothing, the consumer wants to know how it can wait.
    pub can_wait: bool,
}

/// What a step has found.
#[derive(Debug)]
pub(crate) struct Found {
    /// Messages and notices, in their order. An error is the last one.
    pub polls: Vec<Result<Poll, EngineError>>,
    pub end: StepEnd,
    /// For the next step of the same answer, see [`Step::quiet_until`].
    pub quiet_until: Option<u64>,
}

/// Why a step has ended.
#[derive(Debug)]
pub(crate) enum StepEnd {
    /// It was long enough, and there can be more.
    Full,
    /// There is nothing more. This is how the consumer can wait, if it wants to know that and can.
    Nothing(Option<Waiter>),
    /// There is more to look at, but the client should not wait any longer for its answer. Its next request goes on there.
    Late,
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Gets the next messages for the consumer `member` of `group`, and what it has to know instead of some of them. See
    /// [`Engine::poll_group`].
    pub(crate) fn poll_step(
        &mut self,
        group: &GroupRef<'_>,
        member: MemberId,
        step: Step,
    ) -> Found {
        let began = self.log.now_monotonic();
        let messages = usize::try_from(step.messages).unwrap_or(usize::MAX);
        let messages = messages.min(STEP_MESSAGES);
        let mut quiet_until = step.quiet_until;
        let (mut polls, mut bytes, mut to_send) = (Vec::new(), 0u64, 0usize);
        let mut now = began;
        let end = loop {
            if step.end.is_some_and(|end| now >= end) {
                break StepEnd::Nothing(None);
            }
            let mut poll = self.poll_group(group, member);
            if matches!(poll, Ok(Poll::Idle)) {
                // In the same step, so that nothing can change in between.
                let can_wait = step.can_wait && polls.is_empty();
                break StepEnd::Nothing(can_wait.then(|| self.wait_for(group, member)).flatten());
            }
            if let Ok(Poll::Message(Delivery { record, .. }) | Poll::Parked { record, .. }) =
                &mut poll
            {
                let (size, stored) = (step.abilities.size_of(record), record.encoded_len());
                to_send = to_send.saturating_add(size.max(stored));
                if stored < SHORT {
                    record.detach();
                }
                if !matches!(poll, Ok(Poll::Parked { .. })) {
                    bytes = bytes.saturating_add(u64::try_from(size).unwrap_or(u64::MAX));
                }
            }
            let is_error = poll.is_err();
            if poll
                .as_ref()
                .map_or(true, |poll| step.abilities.is_told(poll))
            {
                polls.push(poll);
            } else if now >= *quiet_until.get_or_insert(now.saturating_add(MAX_QUIET_NANOS)) {
                break StepEnd::Late;
            }
            now = self.log.now_monotonic();
            let is_full = polls.len() >= messages || bytes >= step.bytes || to_send >= step.to_send;
            if is_error || is_full || now.saturating_sub(began) >= STEP_NANOS {
                break StepEnd::Full;
            }
        };
        Found {
            polls,
            end,
            quiet_until,
        }
    }

    /// Does what the consumer `member` of `group` wants with these messages that it holds, one after the other, see
    /// [`Engine::settle`]. Returns the results for the first of them, and at least one. The others need another step, or come
    /// after a fatal error.
    pub(crate) fn settle_step(
        &mut self,
        group: &GroupRef<'_>,
        member: MemberId,
        acks: &[AckBody],
    ) -> Vec<Result<Settled, EngineError>> {
        let began = self.log.now_monotonic();
        let mut results = Vec::with_capacity(acks.len());
        for ack in acks {
            let token = LeaseToken {
                offset: Offset::new(ack.offset),
                generation: ack.generation,
            };
            let result = self.settle(group, member, &token, ack.op, ack.delay_ms);
            let is_fatal = matches!(&result, Err(error) if error.is_fatal());
            results.push(result);
            if is_fatal || self.log.now_monotonic().saturating_sub(began) >= STEP_NANOS {
                break;
            }
        }
        results
    }
}
