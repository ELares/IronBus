// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who reads a group, and how: its consumers and its modes. This is the same for every stream that has one log. The disk
//! knows nothing about it.
//!
//! Every consumer comes to a group with [`Engine::subscribe`], where it says how it wants to read, and leaves it with
//! [`Engine::unsubscribe`]. So the broker knows who is in a group. The only ones that it does not know are those that read
//! the group without a name and have never subscribed to it.
//!
//! The modes of a group:
//!
//! - It shares keys (#64): of the messages with the same key, only one is worked on at a time, by the consumer that the key
//!   belongs to. The operator says which groups do this, by their names.
//! - It is a broadcast group (#288): it has one consumer at a time, which can confirm all messages up to one of them. The
//!   operator says so, too, but only for groups of the default stream.
//! - It is a streaming group (#544): its consumers can read many messages at once, without leases, and say themselves how
//!   far they are. A consumer that wants this says so, and it ends when the last one has left.
//! - It has a filter (#594): it only gets the messages with a subject that a pattern matches. This is up to its consumers,
//!   too.
//! - It is ephemeral (#771): it is only there as long as it has consumers.

use super::logs::LogId;
use super::{
    is_foreign_importer_group, shared_mode_unsupported, validate_group_name, Engine, EngineError,
    GroupRef, KeyOrdering, StreamPart, WorkGroup, DEFAULT_GROUP,
};
use ironbus_core::clock::Clock;
use ironbus_core::keyshared::{KeyRouter, MemberId, RouteDecision};
use ironbus_core::subject::SubjectPattern;
use ironbus_core::types::Offset;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::partitioned::PartitionedStream;
use ironbus_storage::streamset::StreamId;

/// Whether a consumer wants to read many messages at once, without leases (#544).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Streaming {
    /// It does not.
    No,
    /// It does where that is possible, because its client has said so for the whole connection (#543). If its group cannot do
    /// it, it hears that when it reads.
    IfPossible,
    /// It does, and has no use for a group that cannot do it (#550).
    Only,
}

/// What a consumer wants to read, and how.
#[derive(Clone, Copy, Debug)]
pub struct Subscription<'a> {
    /// The stream. The default one is `""`.
    pub stream: &'a str,
    /// The partition, if the stream has some.
    pub partition: Option<u32>,
    /// The group that the consumer joins.
    pub group: &'a str,
    /// Whether the group is only there as long as it has consumers, and leaves nothing on the disk.
    pub is_ephemeral: bool,
    /// Whether the group only gets the messages that are published from now on, if there is no such group yet.
    pub only_new: bool,
    /// Whether the consumer wants to read many messages at once.
    pub streaming: Streaming,
    /// The group only gets messages with a subject that this pattern matches.
    pub filter: Option<&'a str>,
}

impl<'a> Subscription<'a> {
    /// An ordinary consumer of the group `group` of `stream`.
    #[must_use]
    pub fn to(stream: &'a str, group: &'a str) -> Subscription<'a> {
        Subscription {
            stream,
            partition: None,
            group,
            is_ephemeral: false,
            only_new: false,
            streaming: Streaming::No,
            filter: None,
        }
    }
}

/// A group that somebody reads with, or has read with before.
pub(super) enum Reader<'a> {
    InMemory(&'a WorkGroup),
    /// Nobody reads with it now. The disk says how far it is, and somebody may come back (#432).
    OnDisk(u64),
}

impl Reader<'_> {
    /// The group has confirmed all messages before this offset.
    pub(super) fn committed(&self) -> u64 {
        match self {
            Reader::InMemory(group) => group.backlog.committed().get(),
            Reader::OnDisk(committed) => *committed,
        }
    }
}

const NO_STREAMING_WITH_A_FILTER: &str = "groups cannot stream if they have a filter";

/// The answer to a consumer that wants to read a stream in a way that does not work there.
fn unsupported(to: &Subscription<'_>, reason: &'static str) -> EngineError {
    EngineError::UnsupportedSubscription {
        stream: to.stream.to_string(),
        reason,
    }
}

impl WorkGroup {
    /// The consumer that a key belongs to gets the messages with it from now on. If the group shares keys already, it keeps
    /// its consumers, and knows which keys are busy. It is no broadcast group any more: there, one consumer gets everything.
    fn share_keys(&mut self) {
        self.backlog.share_keys();
        self.broadcast = false;
    }

    /// Whether retention keeps the messages that the group has not confirmed (#424), because somebody reads them.
    fn is_in_use(&self) -> bool {
        self.touched || !self.subscribers.is_empty()
    }

    /// Whether nothing has happened to the group since it is in memory: nobody has read it or paused it. So the disk knows
    /// as much about it, or there is nothing to know.
    fn is_blank(&self) -> bool {
        !self.touched && self.paused.is_none()
    }
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Makes `member` a consumer of a group. Returns what the group reads of the stream. A new group starts with the first
    /// message that has not been deleted, or at the end of the stream if the consumer only wants new messages.
    ///
    /// All consumers of a group share its filter. A new one counts for all of them, and whoever says nothing about it takes
    /// over that of the others. As long as there is one, the group is not a streaming one, because a consumer that reads
    /// many messages at once would also get those that the filter does not match.
    ///
    /// A consumer can subscribe to its group again, for example with another filter.
    ///
    /// From now on, retention keeps the messages that the group has not confirmed (#424). If the consumer leaves again
    /// before anybody has read anything, everything is as it was before, unless the group has started with the new messages.
    /// Then it stays, because only it knows which ones these are.
    ///
    /// In a stream with partitions or priority levels, the group is only created when it is read, unless it only gets new
    /// messages, and the broker does not know its consumers.
    ///
    /// # Errors
    /// The consumer has not joined the group then.
    ///
    /// - [`EngineError::InvalidStreamName`], or [`EngineError::UnknownStream`] if there is no such stream.
    /// - [`EngineError::UnsupportedSubscription`] if this stream cannot be read like this.
    /// - [`EngineError::InvalidGroupName`], also for an ephemeral group without a name, or [`EngineError::TooManyGroups`] if
    ///   the group would be one too many.
    /// - [`EngineError::EphemeralGroupConflict`] if the group is ephemeral and should not be, or the other way round.
    /// - [`EngineError::BroadcastGroupBusy`] if it is a broadcast group and has a consumer.
    /// - [`EngineError::InvalidSubject`] if the filter is no pattern.
    /// - A storage error from opening the stream, from reading what the disk says about the group, or from saving that it
    ///   starts at the end.
    pub fn subscribe(
        &mut self,
        to: &Subscription<'_>,
        member: MemberId,
    ) -> Result<StreamPart, EngineError> {
        let log = LogId::whole(to.stream)?;
        let part = self.part_to_read(&log.stream, to)?;
        let now = self.log.now_monotonic();
        if part != StreamPart::Whole {
            validate_group_name(to.group)?;
            if to.only_new {
                let group = GroupRef {
                    stream: to.stream,
                    part,
                    name: to.group,
                };
                let logs = self.logs_of_group(&group);
                let mut is_unused = true;
                for log in &logs {
                    is_unused &= self.is_unused(log, to.group)?;
                }
                if is_unused {
                    self.begin_at_end(&logs, to, now)?;
                }
            }
            return Ok(part);
        }
        self.check_filter(&log, to.filter)?;
        let conflict = || EngineError::EphemeralGroupConflict {
            group: to.group.to_string(),
        };
        if to.is_ephemeral {
            validate_group_name(to.group)?;
            // It would lose its position when its last consumer leaves.
            if self.is_saved(&log, to.group)? {
                return Err(conflict());
            }
        }
        if log.stream.is_default() && !self.groups.contains_key(to.group) {
            // This can make room for one more.
            self.sweep_idle_groups(now);
        }
        let can_choose = to.only_new && self.is_unused(&log, to.group)?;
        let can_stream = self.has_log_of_its_own(&log.stream);
        let shares_keys = self.key_shared_groups.contains(to.group);
        let g = self.group_in(&log, to.group, now)?;
        let has_others = g.subscribers.iter().any(|other| *other != member);
        if g.ephemeral != to.is_ephemeral && (!g.is_blank() || has_others) {
            return Err(conflict());
        }
        if g.broadcast && has_others {
            return Err(EngineError::BroadcastGroupBusy {
                group: to.group.to_string(),
            });
        }
        if to.streaming == Streaming::Only && has_others && g.filter.is_some() {
            return Err(unsupported(to, NO_STREAMING_WITH_A_FILTER));
        }
        if can_choose {
            self.begin_at_end(std::slice::from_ref(&log), to, now)?;
        }
        let g = self.group_in(&log, to.group, now)?;
        g.subscribers.insert(member);
        g.last_activity = now;
        g.ephemeral = to.is_ephemeral;
        g.streaming |= to.streaming != Streaming::No && can_stream;
        if to.filter.is_some() || !has_others {
            g.set_filter(to.filter);
        }
        if shares_keys {
            g.share_keys();
            g.backlog.join(member);
        }
        self.wake(&log, to.group);
        Ok(part)
    }

    /// Whether nobody has ever used the group `name` of `log`, so that a consumer can choose where it starts.
    fn is_unused(&self, log: &LogId, name: &str) -> Result<bool, EngineError> {
        if self.group_at(log, name).is_some_and(WorkGroup::is_in_use) {
            return Ok(false);
        }
        // The files of the group without a name are always there. If they said anything about it, it would be in use.
        let has_files = log.stream.is_default() && name == DEFAULT_GROUP;
        Ok(has_files || !self.is_saved(log, name)?)
    }

    /// Lets the group of `to`, which nobody has used in any of `logs` yet, start at their ends. If that fails for one of
    /// them, the group is as before in all of them.
    fn begin_at_end(
        &mut self,
        logs: &[LogId],
        to: &Subscription<'_>,
        now: u64,
    ) -> Result<(), EngineError> {
        for (n, log) in logs.iter().enumerate() {
            let begun = self.move_to_end(log, to, now);
            if begun.is_err() {
                for log in &logs[..=n] {
                    self.take_back(log, to.group);
                }
                return begun;
            }
        }
        Ok(())
    }

    /// Moves the group of `to` to the end of `log`, and creates it if it is not in memory.
    ///
    /// Its position is saved at once, unless it is ephemeral. Otherwise, nobody would know after a crash that there was such a
    /// group. When its consumer came back, it would start at the end again, and miss what has been published in between.
    fn move_to_end(
        &mut self,
        log: &LogId,
        to: &Subscription<'_>,
        now: u64,
    ) -> Result<(), EngineError> {
        self.group_in(log, to.group, now)?;
        // The stream is open now, so it says where it ends.
        let end = self.source_of(log).map(|source| source.end());
        let is_saved = !to.is_ephemeral && !self.is_in_memory();
        let Some(g) = self.group_at_mut(log, to.group) else {
            return Ok(());
        };
        g.backlog.move_up_to(end.unwrap_or(Offset::ZERO));
        // Retention keeps the later messages for it from now on, whether it has a consumer or not.
        g.touched = !to.is_ephemeral;
        if !is_saved {
            return Ok(());
        }
        // Also if this is position 0, where a group is that nobody has heard of.
        g.must_save = true;
        self.save(log, to.group)
    }

    /// The group `name` of `log` was to start at the end, but its consumer could not join. So nobody has used it, and the
    /// disk must not say something else.
    fn take_back(&mut self, log: &LogId, name: &str) {
        // If that fails, too, the group is there, and goes on where the files say.
        let _ = self.remove_files_of(log, name);
        let Some(g) = self.group_at_mut(log, name) else {
            return;
        };
        g.backlog.forget_from(Offset::ZERO);
        (g.touched, g.must_save, g.counts_on_disk) = (false, false, None);
        let is_paused = g.paused.is_some();
        self.forget_position(log, name);
        if !is_paused && name != DEFAULT_GROUP {
            self.forget_group(log, name);
        }
    }

    /// Whether the messages of `stream` are next to each other on the disk, so that a consumer can read many at once. In a log
    /// that all named streams share, they are not.
    fn has_log_of_its_own(&self, stream: &StreamId) -> bool {
        stream.is_default() || self.shared_wal.is_none()
    }

    /// What a group reads of `stream` if a consumer subscribes like this.
    fn part_to_read(
        &self,
        stream: &StreamId,
        to: &Subscription<'_>,
    ) -> Result<StreamPart, EngineError> {
        self.check_available(to.stream)?;
        if !self.stream_exists(to.stream) {
            return Err(EngineError::UnknownStream {
                name: to.stream.to_string(),
            });
        }
        let unsupported = |reason| Err(unsupported(to, reason));
        let count = self.partitioned.get(stream).map(PartitionedStream::count);
        if to.streaming == Streaming::Only {
            if count.is_some() {
                return unsupported(
                    "groups cannot stream if there are partitions or priority levels",
                );
            }
            if !self.has_log_of_its_own(stream) {
                return unsupported(
                    "groups cannot stream if the streams of the broker share a log",
                );
            }
            if to.filter.is_some() {
                return unsupported(NO_STREAMING_WITH_A_FILTER);
            }
        }
        let has_levels = self.priority_streams.contains(stream);
        let part = match (count, to.partition) {
            (None, None) => return Ok(StreamPart::Whole),
            (None, Some(_)) => return unsupported("it has no partitions"),
            (Some(_), None) if has_levels => StreamPart::Levels,
            (Some(_), Some(_)) if has_levels => {
                return unsupported("a consumer reads all of its priority levels");
            }
            (Some(_), None) => {
                return unsupported("a consumer has to say which partition it reads")
            }
            (Some(count), Some(partition)) if partition < count.get() => {
                StreamPart::Partition(partition)
            }
            (Some(_), Some(_)) => return unsupported("it does not have that many partitions"),
        };
        if to.is_ephemeral {
            return unsupported(
                "groups cannot be ephemeral if there are partitions or priority levels",
            );
        }
        if to.filter.is_some() {
            return unsupported(
                "groups cannot have a filter if there are partitions or priority levels",
            );
        }
        Ok(part)
    }

    /// `member` is no consumer of the group `group` of `stream` any more. Nothing happens if it was not.
    ///
    /// What it has not confirmed goes to others when its time for it is over. The filter and the streaming mode end with the
    /// last consumer, and so does an ephemeral group.
    pub fn unsubscribe(&mut self, stream: &str, group: &str, member: MemberId) {
        let Ok(log) = LogId::whole(stream) else {
            return;
        };
        let now = self.log.now_monotonic();
        let Some(g) = self.group_at_mut(&log, group) else {
            return;
        };
        if !g.subscribers.remove(&member) {
            return;
        }
        g.last_activity = now;
        g.backlog.leave(member);
        if g.subscribers.is_empty() {
            g.streaming = false;
            g.set_filter(None);
            let is_blank = g.is_blank() && group != DEFAULT_GROUP;
            if g.ephemeral {
                self.drop_ephemeral_group(&log, group);
            } else if is_blank {
                self.forget_group(&log, group);
            }
        }
        self.wake(&log, group);
    }

    /// Takes the group `name` of `log` out of memory. What the disk says about it stays.
    pub(super) fn forget_group(&mut self, log: &LogId, name: &str) {
        let group = match self.groups_of_mut(log) {
            Some((groups, _)) => groups.remove(name),
            None => None,
        };
        if let Some(group) = group.filter(|_| log.stream.is_default()) {
            self.note_only_on_disk(name, group.last_activity);
        }
        self.dead_letters.forget_group(log, name);
        self.wake(log, name);
    }

    /// The first position in `log` that one of its [readers](Engine::readers_of) still needs, or `head`, its end, if there is none.
    /// Retention only deletes messages before it.
    ///
    /// The groups of other tenants that read this stream do not count (#1170). Otherwise, they could fill the disk of the
    /// tenant that the stream belongs to. Their names say who they belong to, but only if tenants share streams. On any
    /// other broker, `/` is an ordinary character.
    pub(super) fn first_needed(&self, log: &LogId, head: u64) -> u64 {
        let has_guests = self.cross_tenant_sharing_active && !log.stream.is_default();
        let is_guest =
            |group: &str| has_guests && is_foreign_importer_group(log.stream.name(), group);
        self.readers_of(log)
            .filter(|(name, _)| !is_guest(name))
            .map(|(_, reader)| reader.committed())
            .min()
            .unwrap_or(head)
    }

    /// The groups that somebody reads `log` with, or has read it with before and may come back, by name.
    pub(super) fn readers_of(&self, log: &LogId) -> impl Iterator<Item = (&str, Reader<'_>)> {
        let of_log = self.groups_of(log);
        let in_memory = of_log.into_iter().flat_map(|(groups, _)| groups);
        let in_memory = in_memory
            .filter(|(_, group)| group.is_in_use())
            .map(|(name, group)| (name.as_str(), Reader::InMemory(group)));
        let on_disk = of_log.into_iter().flat_map(|(groups, saved)| {
            let is_in_use = move |name: &str| groups.get(name).is_some_and(WorkGroup::is_in_use);
            saved.iter().filter(move |(name, _)| !is_in_use(name))
        });
        in_memory.chain(on_disk.map(|(name, at)| (name.as_str(), Reader::OnDisk(*at))))
    }

    /// How many consumers the group `group` of `stream` has.
    #[must_use]
    pub fn subscriber_count_in_stream(&self, stream: &str, group: &str) -> usize {
        self.group_of(stream, group)
            .map_or(0, |g| g.subscribers.len())
    }

    /// Whether the group `group` of `stream` is ephemeral.
    #[must_use]
    pub fn is_ephemeral_in_stream(&self, stream: &str, group: &str) -> bool {
        self.group_of(stream, group).is_some_and(|g| g.ephemeral)
    }

    /// Whether anybody has looked for messages in the group `group` of the default stream.
    #[cfg(test)]
    pub(crate) fn has_been_read(&self, group: &str) -> bool {
        self.groups.get(group).is_some_and(|g| g.touched)
    }

    /// The group `group` of `stream`, if it is in memory.
    fn group_of(&self, stream: &str, group: &str) -> Option<&WorkGroup> {
        self.group_at(&LogId::whole(stream).ok()?, group)
    }

    /// The group `group` of `stream`, to give it a mode. It is created if there is none.
    fn group_to_set(&mut self, log: &LogId, group: &str) -> Result<&mut WorkGroup, EngineError> {
        let now = self.log.now_monotonic();
        self.group_in(log, group, now)
    }

    /// Says which groups share keys, in every stream: those with these names. A group does so from the time on when the next
    /// consumer subscribes to it.
    pub fn set_configured_key_shared_groups<I>(&mut self, groups: I)
    where
        I: IntoIterator<Item = String>,
    {
        self.key_shared_groups = groups.into_iter().collect();
    }

    /// Says whether the group `group` of `stream` shares keys. It is created if there is none. If it shares keys already, it
    /// keeps its consumers, and knows which keys are busy.
    ///
    /// # Errors
    /// [`EngineError::InvalidStreamName`], [`EngineError::UnknownStream`], [`EngineError::InvalidGroupName`],
    /// [`EngineError::TooManyGroups`], or a storage error from opening the stream.
    pub fn set_key_ordering_in_stream(
        &mut self,
        stream: &str,
        group: &str,
        ordering: KeyOrdering,
    ) -> Result<(), EngineError> {
        let g = self.group_to_set(&LogId::whole(stream)?, group)?;
        match ordering {
            KeyOrdering::KeyShared => g.share_keys(),
            KeyOrdering::None => g.backlog.stop_sharing_keys(),
        }
        Ok(())
    }

    /// Whether the group `group` of `stream` shares keys.
    #[must_use]
    pub fn key_ordering_in_stream(&self, stream: &str, group: &str) -> KeyOrdering {
        match self.router_of(stream, group) {
            Some(_) => KeyOrdering::KeyShared,
            None => KeyOrdering::None,
        }
    }

    fn router_of(&self, stream: &str, group: &str) -> Option<&KeyRouter> {
        self.group_of(stream, group)?.backlog.router()
    }

    /// From now on, messages with some of the keys go to `member`, if the group `group` of `stream` shares keys. Returns
    /// whether this is new.
    pub fn join_member_in_stream(&mut self, stream: &str, group: &str, member: MemberId) -> bool {
        let log = LogId::whole(stream).ok();
        let g = log.and_then(|log| self.group_at_mut(&log, group));
        g.is_some_and(|g| g.backlog.join(member))
    }

    /// The messages with the keys of `member` go to others from now on. But first, it must have settled those that it holds,
    /// or its time for them must be over. Returns whether it had any keys.
    pub fn leave_member_in_stream(&mut self, stream: &str, group: &str, member: MemberId) -> bool {
        let Ok(log) = LogId::whole(stream) else {
            return false;
        };
        let g = self.group_at_mut(&log, group);
        let has_left = g.is_some_and(|g| g.backlog.leave(member));
        if has_left {
            self.wake(&log, group);
        }
        has_left
    }

    /// How many keys are busy in the group `group` of `stream`, because a consumer holds a message with one.
    #[must_use]
    pub fn busy_keys_in_stream(&self, stream: &str, group: &str) -> usize {
        self.router_of(stream, group)
            .map_or(0, KeyRouter::busy_keys)
    }

    /// Whether the message at `offset`, which has the key `key`, can go to `member` now. `None` if the group `group` of
    /// `stream` does not share keys.
    #[must_use]
    pub fn route_decision_in_stream(
        &self,
        stream: &str,
        group: &str,
        member: MemberId,
        key: &[u8],
        offset: Offset,
    ) -> Option<RouteDecision> {
        let router = self.router_of(stream, group)?;
        Some(router.decide(member, key, offset))
    }

    /// Says whether the group `group` of the default stream is a broadcast one. It is created if there is none, and
    /// retention keeps all messages for it, also before its first consumer comes. A broadcast group does not share keys.
    ///
    /// # Errors
    /// - [`EngineError::BroadcastGroupNotNamed`] for the group without a name. It has consumers that the broker does not
    ///   know, so there can be more than one.
    /// - [`EngineError::BroadcastGroupBusy`] if the group has more than one consumer, or has given out messages. One consumer
    ///   could confirm those of another.
    /// - [`EngineError::InvalidGroupName`], [`EngineError::TooManyGroups`], or a storage error from reading what the disk
    ///   says about the group.
    pub fn set_broadcast_in(&mut self, group: &str, broadcast: bool) -> Result<(), EngineError> {
        if broadcast && group == DEFAULT_GROUP {
            return Err(EngineError::BroadcastGroupNotNamed {
                group: group.to_string(),
            });
        }
        let g = self.group_to_set(&LogId::root(), group)?;
        let has_leases = g.backlog.leases().in_flight() != 0;
        let has_gaps = !g.backlog.cursor().ahead_ranges().is_empty();
        if broadcast && (has_leases || has_gaps || g.subscribers.len() > 1) {
            return Err(EngineError::BroadcastGroupBusy {
                group: group.to_string(),
            });
        }
        g.broadcast = broadcast;
        if broadcast {
            g.touched = true;
            g.backlog.stop_sharing_keys();
        }
        Ok(())
    }

    /// Whether the group `group` of the default stream is a broadcast one.
    #[must_use]
    pub fn is_broadcast_in(&self, group: &str) -> bool {
        self.groups.get(group).is_some_and(|g| g.broadcast)
    }

    /// Says whether the group `group` of `stream` is a streaming one. It is created if there is none.
    ///
    /// # Errors
    /// - A storage error for a named stream if all of them share one log: many messages of one stream cannot be read at once
    ///   there.
    /// - Otherwise, as [`Engine::set_key_ordering_in_stream`].
    pub fn set_streaming_in_stream(
        &mut self,
        stream: &str,
        group: &str,
        streaming: bool,
    ) -> Result<(), EngineError> {
        let log = LogId::whole(stream)?;
        if self.shared_wal.is_some() && !log.stream.is_default() {
            return Err(shared_mode_unsupported(
                "the Tier-S streaming consume mode on a named stream (#544)",
            ));
        }
        self.group_to_set(&log, group)?.streaming = streaming;
        Ok(())
    }

    /// Whether the group `group` of `stream` is a streaming one. It is not as long as it has a filter.
    #[must_use]
    pub fn is_streaming_in_stream(&self, stream: &str, group: &str) -> bool {
        self.group_of(stream, group)
            .is_some_and(|g| g.streaming && g.filter.is_none())
    }

    /// Gives the group `group` of `stream` the filter `pattern`, or takes its filter away. It is created if there is none.
    ///
    /// # Errors
    /// As [`Engine::set_key_ordering_in_stream`], and
    ///
    /// - [`EngineError::InvalidSubject`] if this is no pattern.
    /// - A storage error if all named streams share one log. The messages have no subjects then.
    pub fn set_subject_filter_in_stream(
        &mut self,
        stream: &str,
        group: &str,
        pattern: Option<&str>,
    ) -> Result<(), EngineError> {
        let log = LogId::whole(stream)?;
        // This is asked first, so that a refusal never creates a group.
        self.check_filter(&log, pattern)?;
        self.group_to_set(&log, group)?.set_filter(pattern);
        self.wake(&log, group);
        Ok(())
    }

    /// Whether a group that reads `log` can have the filter `pattern`.
    fn check_filter(&self, log: &LogId, pattern: Option<&str>) -> Result<(), EngineError> {
        let Some(pattern) = pattern else {
            return Ok(());
        };
        SubjectPattern::parse(pattern).map_err(EngineError::InvalidSubject)?;
        if self.shared_wal.is_some() && !log.stream.is_default() {
            // A message in the shared log has the name of its stream where others have their subject.
            return Err(shared_mode_unsupported(
                "a per-subject filtered subscription on a named stream (#594)",
            ));
        }
        Ok(())
    }

    /// The filter of the group `group` of `stream`, if it has one.
    #[must_use]
    pub fn subject_filter_in_stream(&self, stream: &str, group: &str) -> Option<&str> {
        self.group_of(stream, group)?.filter.as_deref()
    }
}
