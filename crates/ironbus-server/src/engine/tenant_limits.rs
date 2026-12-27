// SPDX-License-Identifier: MIT OR Apache-2.0
//! The limits of a tenant (#765) for its streams: how many it has, and how much the messages in them take up.
//!
//! A stream belongs to the tenant that its name begins with. What an operator or another tenant publishes there counts,
//! too, because it is in the tenant's stream.
//!
//! The streams are counted when a new one is created. To count the bytes for each message would take too long, so there
//! is an upper bound for them, which each message raises. Only when the bound reaches the limit, the bytes are counted.

use super::numbered::max_txn_mark_len;
use super::{Engine, EngineError};
use crate::tenant::{owner_of, TenantId, TenantQuotas};
use ironbus_core::clock::Clock;
use ironbus_core::format::AEAD_TAG_LEN;
use ironbus_core::partition::PartitionIndex;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, Log};
use ironbus_storage::segment::frame_len;
use ironbus_storage::shared_wal::SharedWal;
use ironbus_storage::streamset::StreamId;
use ironbus_storage::txn::TxnStore;
use std::collections::{BinaryHeap, HashMap};

/// How long the messages of a tenant without space are refused before the next look for some, unless messages are
/// deleted in the meantime. A look goes through all of its logs.
const PAUSE_NANOS: u64 = 1_000_000_000;

/// The limits of a tenant, and what is known about its use of them.
#[derive(Debug)]
pub(super) struct TenantLimits {
    quotas: TenantQuotas,
    /// What counts toward the limit for the bytes is not more than this. The highest number means that it has not been
    /// counted yet.
    pub(super) bytes_at_most: u64,
    /// How many bytes went to dead letters since the start. Nothing is ever deleted from their logs.
    pub(super) side_bytes: u64,
    /// When to look for space again, on the monotonic clock.
    resumes_at: u64,
}

/// The messages of a tenant in one log. The one with the most of them is the greatest.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct TenantLog {
    bytes: u64,
    id: StreamId,
    partition: Option<u32>,
}

fn body_len(message: &Append<'_>) -> usize {
    message.key.len() + message.headers.len() + message.payload.len()
}

fn sum_of(logs: &[TenantLog]) -> u64 {
    logs.iter().map(|log| log.bytes).sum()
}

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Sets the limits of the tenants. Until then, there are none.
    pub fn set_tenant_quotas(&mut self, quotas: &HashMap<TenantId, TenantQuotas>) {
        let limits = quotas.iter().map(|(tenant, quotas)| {
            let limits = TenantLimits {
                quotas: *quotas,
                bytes_at_most: u64::MAX,
                side_bytes: 0,
                resumes_at: 0,
            };
            (tenant.as_str().to_string(), limits)
        });
        self.tenant_limits = limits.collect();
        let streams = self.known_named_streams.iter();
        let streams = streams.chain(self.partitioned.keys()).cloned();
        for id in streams.collect::<Vec<_>>() {
            self.limit_tenant_segments(&id);
        }
    }

    /// The limit for the bytes of the tenant that the stream `id` belongs to.
    fn max_tenant_bytes(&self, id: &StreamId) -> Option<u64> {
        let limits = self.tenant_limits.get(owner_of(id.name()))?;
        limits.quotas.max_storage_bytes
    }

    /// Lets no segment of the stream `id` have more than a quarter of what its tenant may store, as with the size limit
    /// of a log. So the first ones can be deleted while consumers still read the last one. This must be called for each
    /// log that is opened.
    ///
    /// The segments of a shared log are for all tenants, so they stay as they are.
    pub(super) fn limit_tenant_segments(&mut self, id: &StreamId) {
        let Some(max) = self.max_tenant_bytes(id) else {
            return;
        };
        if let Some(log) = self.streams.get_mut(id) {
            log.limit_segments(max / 4);
        }
        for idx in 0..self.partitioned.get(id).map_or(0, |s| s.count().get()) {
            if let Some(log) = self.partition_log_mut(id, PartitionIndex::new(idx)) {
                log.limit_segments(max / 4);
            }
        }
    }

    /// Refuses a new stream with `logs` logs, one for each partition, if its tenant may not have so many more
    /// ([`TenantQuotas::max_streams`]).
    pub(super) fn check_tenant_streams(&self, id: &StreamId, logs: u32) -> Result<(), EngineError> {
        let tenant = owner_of(id.name());
        let limits = self.tenant_limits.get(tenant);
        let Some(max) = limits.and_then(|limits| limits.quotas.max_streams) else {
            return Ok(());
        };
        let used = self.count_logs(|stream| owner_of(stream) == tenant) as u64;
        if used.saturating_add(logs.into()) > max {
            return Err(EngineError::TooManyTenantStreams);
        }
        Ok(())
    }

    /// Counts a message that takes up `bytes` in the stream `id`, now or once its transaction is committed, toward the limit
    /// of the tenant ([`TenantQuotas::max_storage_bytes`]), or refuses it if there is no room for it.
    ///
    /// Before that, this deletes messages that all consumers have read, as far as retention allows it. That otherwise
    /// happens after a message is stored, and a tenant at its limit stores none.
    pub(super) fn reserve_tenant_bytes(
        &mut self,
        id: &StreamId,
        bytes: u64,
    ) -> Result<(), EngineError> {
        let tenant = owner_of(id.name());
        let Some(limits) = self.tenant_limits.get_mut(tenant) else {
            return Ok(());
        };
        let Some(max) = limits.quotas.max_storage_bytes else {
            return Ok(());
        };
        let at_most = limits.bytes_at_most.saturating_add(bytes);
        if at_most <= max {
            limits.bytes_at_most = at_most;
            return Ok(());
        }
        let now = self.log.now_monotonic();
        let is_paused = now < limits.resumes_at;
        let mut apart = limits.side_bytes;
        if !is_paused {
            apart = apart.saturating_add(self.open_transaction_bytes(tenant));
        }
        // How much may be in the streams, so that there is room for the message. For some there never is.
        let target = max.checked_sub(apart.saturating_add(bytes));
        if let Some(target) = target.filter(|_| !is_paused) {
            if self.known_named_streams.contains(id) {
                // The message could be waiting for what this very stream has to give.
                self.ensure_named_stream_open(id)?;
            }
            let stored = self.free_tenant_bytes(tenant, target);
            let fits = stored <= target;
            if let Some(limits) = self.tenant_limits.get_mut(tenant) {
                limits.bytes_at_most = stored.saturating_add(apart);
                if fits {
                    limits.bytes_at_most = limits.bytes_at_most.saturating_add(bytes);
                } else {
                    limits.resumes_at = now.saturating_add(PAUSE_NANOS);
                }
            }
            if fits {
                return Ok(());
            }
        }
        if let Some(held_back) = self.log_throttles.tenant_storage.admit(now) {
            tracing::warn!(
                tenant,
                stream = id.name(),
                max_storage_bytes = max,
                held_back,
                "refusing new messages of a tenant that has reached its limit"
            );
        }
        Err(EngineError::TenantStorageFull)
    }

    /// Notes that messages of `stream` were deleted, so there can be space again for its tenant. In a shared log, they
    /// can have been those of any tenant.
    pub(super) fn end_tenant_pause(&mut self, stream: &str) {
        if self.shared_wal.is_some() {
            for limits in self.tenant_limits.values_mut() {
                limits.resumes_at = 0;
            }
        } else if let Some(limits) = self.tenant_limits.get_mut(owner_of(stream)) {
            limits.resumes_at = 0;
        }
    }

    /// Counts `bytes` toward the limit of the tenant of the stream `id` that went to its dead letters.
    pub(super) fn count_side_bytes(&mut self, id: &StreamId, bytes: u64) {
        if let Some(limits) = self.tenant_limits.get_mut(owner_of(id.name())) {
            limits.side_bytes = limits.side_bytes.saturating_add(bytes);
            limits.bytes_at_most = limits.bytes_at_most.saturating_add(bytes);
        }
    }

    /// How many bytes `message` takes up in the named stream `id`, at most. A partitioned stream does not store the
    /// subject.
    pub(super) fn stored_len(&self, id: &StreamId, message: &Append<'_>, subject: &[u8]) -> u64 {
        self.stored_len_of(id.name(), body_len(message), subject)
    }

    /// The same for the message of a transaction once it is committed.
    pub(super) fn committed_len(&self, txn_id: &[u8], stream: &str, message: &Append<'_>) -> u64 {
        self.stored_len_of(stream, body_len(message) + max_txn_mark_len(txn_id), b"")
    }

    fn stored_len_of(&self, stream: &str, body_len: usize, subject: &[u8]) -> u64 {
        let len = if self.log.is_at_rest_encrypted() {
            frame_len(body_len + AEAD_TAG_LEN, b"")
        } else if self.shared_wal.is_some() {
            frame_len(body_len, stream.as_bytes())
        } else {
            frame_len(body_len, subject)
        };
        len as u64
    }

    /// How many bytes the messages of the open transactions for streams of `tenant` will take up there.
    fn open_transaction_bytes(&self, tenant: &str) -> u64 {
        let open = self.txn.iter().flat_map(TxnStore::messages);
        open.filter(|(_, half)| owner_of(&half.stream) == tenant)
            .map(|(txn_id, half)| self.committed_len(txn_id, &half.stream, &half.message()))
            .sum()
    }

    /// The logs with messages of `tenant` that are open, and those that are closed. A shared log counts as one for each
    /// stream.
    fn tenant_logs(&self, tenant: &str) -> (Vec<TenantLog>, Vec<TenantLog>) {
        let is_own = |id: &&StreamId| owner_of(id.name()) == tenant;
        let named = self.known_named_streams.iter().filter(is_own);
        let named = named.map(|id| TenantLog {
            bytes: match &self.shared_wal {
                Some(wal) => wal.stored_bytes(id),
                None => self.streams.stored_bytes(id),
            },
            id: id.clone(),
            partition: None,
        });
        let (mut open, closed): (Vec<_>, Vec<_>) =
            named.partition(|log| self.shared_wal.is_some() || self.streams.is_open(&log.id));
        for (id, stream) in self.partitioned.iter().filter(|(id, _)| is_own(id)) {
            open.extend((0..stream.count().get()).map(|idx| {
                let log = stream.partition(PartitionIndex::new(idx));
                TenantLog {
                    bytes: log.map_or(0, Log::durable_record_bytes),
                    id: id.clone(),
                    partition: Some(idx),
                }
            }));
        }
        (open, closed)
    }

    /// How many bytes the messages in the streams of `tenant` have. If that is more than `target`, this first deletes
    /// messages that no consumer needs until it is not, as far as retention allows it. What is in closed streams stays
    /// until they are used again.
    fn free_tenant_bytes(&mut self, tenant: &str, target: u64) -> u64 {
        let (open, closed) = self.tenant_logs(tenant);
        let closed = sum_of(&closed);
        let mut stored = closed.saturating_add(sum_of(&open));
        if stored <= target || closed > target {
            return stored;
        }
        if self.shared_wal.is_some() {
            self.reap_shared(SharedWal::reap_with_active);
            return sum_of(&self.tenant_logs(tenant).0);
        }
        // One segment at a time, and always from the log with the most messages. So the logs keep about as much as each
        // other, and little more is deleted than necessary. That little is there so that not every single message has to
        // look for space.
        let enough = target - target / 64;
        let mut open = BinaryHeap::from(open);
        while stored > enough {
            let Some(mut log) = open.pop() else {
                break;
            };
            let freed = self.reap_tenant_log(&log);
            if freed > 0 {
                stored = stored.saturating_sub(freed);
                log.bytes = log.bytes.saturating_sub(freed);
                open.push(log);
            }
        }
        stored
    }

    /// Deletes messages of a log that no consumer needs, as far as retention allows it, and returns how many bytes they
    /// had. If there is a bound for the size of a log, that is one segment. The bound is for one log, but a tenant can
    /// have many, and all together can have more than the tenant may store before one of them reaches it.
    fn reap_tenant_log(&mut self, log: &TenantLog) -> u64 {
        let mut bounds = self.retention;
        bounds.max_bytes = bounds.max_bytes.min(log.bytes.saturating_sub(1));
        let id = &log.id;
        let (protect_below, log) = match log.partition.map(PartitionIndex::new) {
            None => (
                self.min_committed_offset_named(id),
                self.streams.get_mut(id),
            ),
            Some(idx) => (
                self.min_committed_offset_partition(id, idx),
                self.partition_log_mut(id, idx),
            ),
        };
        let done = log.map(|log| log.reap_with_active(bounds, protect_below));
        done.map_or(0, |done| self.record_housekeeping(id.name(), done))
    }
}
