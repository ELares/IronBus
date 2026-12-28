// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions (#640): messages that no consumer gets before their producer says so.
//!
//! A producer *prepares* a transaction with a message, does something of its own, and then *commits* it or *rolls it back*. If
//! it does neither, the broker asks the producers of its group what became of it, and rolls it back itself in the end
//! ([`ironbus_core::txn`]).
//!
//! A commit has two steps, because there are two logs:
//!
//! 1. The message goes to its stream. It says there which transaction it belongs to: it is number 0 of a producer that only
//!    this transaction has ([`super::numbered`]).
//! 2. The store of the transactions notes that this one is committed, and where its message is.
//!
//! The first step is on the disk before the second one begins. So if the broker ends in between, the next start finds the
//! message in its stream, and only does the second step. The message is there once, and the transaction can never be rolled
//! back. Section 9 of `docs/RECOVERY.md` says for which streams and durability levels this is true.

use super::logs::LogId;
use super::{
    is_refused_for_space, numbered, DedupRequest, Destination, Engine, EngineError, Target,
};
use ironbus_core::clock::Clock;
use ironbus_core::partition::PartitionIndex;
use ironbus_core::txn::{PrepareDecision, TxnConfig, TxnError, TxnOutcome, TxnState};
use ironbus_core::types::Offset;
use ironbus_proto::message::TxnCheckDecision;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::{Append, Log};
use ironbus_storage::segment::StorageError;
use ironbus_storage::streamset::StreamId;
use ironbus_storage::txn::{TxnStore, TXN_SUBDIR};

/// How many transactions the broker ends at once, and about how many it asks at once.
const MAX_AT_ONCE: usize = 256;

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// Sets the limits for transactions. The time of those that are open begins anew.
    pub fn set_txn_config(&mut self, config: TxnConfig) {
        self.txn_config = config;
        if let Some(store) = &mut self.txn {
            store.set_config(config);
        }
    }

    /// The limits for transactions.
    #[must_use]
    pub fn txn_config(&self) -> TxnConfig {
        self.txn_config
    }

    /// How many transactions are open.
    #[must_use]
    pub fn open_transactions(&self) -> usize {
        self.txn
            .as_ref()
            .map_or(0, |store| store.table().open_count())
    }

    /// The store of the transactions. It does not exist before the first one is prepared.
    fn txn_store(&mut self) -> Result<&mut TxnStore<F, C>, EngineError> {
        let store = self.txn.as_mut();
        store.ok_or(EngineError::Txn(TxnError::UnknownTxn))
    }

    /// Why the log of the transactions has stopped, that is, takes nothing until the next start ([`Log::freeze_reason`]).
    pub(super) fn why_transactions_stopped(&self) -> Option<&str> {
        self.txn.as_ref()?.log().freeze_reason()
    }

    /// Refuses what has to be written down if the log of the transactions has stopped.
    ///
    /// # Errors
    /// [`EngineError::LogStopped`]. Unlike the error of the log, it does not end the connection of the producer, because
    /// everything else goes on.
    fn check_transactions_go_on(&self) -> Result<(), EngineError> {
        let Some(reason) = self.why_transactions_stopped() else {
            return Ok(());
        };
        Err(EngineError::LogStopped {
            what: "transactions",
            reason: reason.to_string(),
        })
    }

    /// What a producer hears if something about a transaction could not be written down because of `error`. If that has stopped
    /// the log of the transactions, it hears the same as all others after it.
    fn transactions_failed(&self, error: EngineError) -> EngineError {
        self.check_transactions_go_on().err().unwrap_or(error)
    }

    /// How far a transaction is.
    fn txn_state(&self, txn_id: &[u8]) -> Result<TxnState, EngineError> {
        let store = self.txn.as_ref();
        let state = store.and_then(|store| store.table().state(txn_id));
        state.ok_or(EngineError::Txn(TxnError::UnknownTxn))
    }

    /// Prepares the transaction `txn_id` with a message for `stream`: stores the message where no consumer gets it. If the
    /// producer does not end the transaction, the broker asks those of `group`. If this is empty, it asks nobody.
    ///
    /// A producer that has got no answer can do the same again.
    ///
    /// # Errors
    /// [`EngineError::Txn`] if the id belongs to another transaction, or if there are too many open ones. An error of the
    /// stream if the commit could not deliver the message, for example because the stream is damaged. A storage error if the
    /// message cannot be stored.
    pub fn txn_prepare(
        &mut self,
        txn_id: &[u8],
        stream: &str,
        message: &Append<'_>,
        group: &[u8],
    ) -> Result<(), EngineError> {
        // Everybody could read the message in the directory of the transactions.
        if self.log.is_at_rest_encrypted() {
            return Err(EngineError::EncryptedTxnUnsupported);
        }
        self.check_available(stream)?;
        let id = match stream {
            "" => StreamId::default_stream(),
            name => StreamId::named(name)?,
        };
        // This can make room for a new one.
        self.end_overdue_transactions();
        if self.txn.is_none() {
            let (fs, clock) = (self.log.filesystem(), self.log.clock_clone());
            let store = TxnStore::open(fs, clock, self.txn_log_config, self.txn_config)?;
            self.txn = Some(store);
        }
        let decision = self.txn_store()?.check_prepare(txn_id, stream, message);
        let decision = decision.map_err(|refusal| {
            if let TxnError::TooManyPrepared { .. } | TxnError::TooManyPreparedBytes { .. } =
                refusal
            {
                self.log_refused(stream, &refusal);
            }
            EngineError::Txn(refusal)
        })?;
        if decision == PrepareDecision::Repeated {
            let store = self.txn_store()?;
            store.restart_time(txn_id);
            if !group.is_empty() {
                // The producer can be in another group now.
                store.set_group(txn_id, group);
            }
            return Ok(());
        }
        // The commit would be refused for these reasons, and then it is too late: its producer has done its own part already.
        self.check_no_mirror(stream)?;
        self.with_due_time(message.headers)?;
        self.check_transactions_go_on()?;
        self.check_tenant_transactions(txn_id)?;
        if !self.stream_exists(stream) {
            self.check_stream_cap(&id)?;
        }
        self.reserve_tenant_bytes(&id, self.committed_len(txn_id, stream, message))?;
        let message = &self.with_a_time(message);
        let stored = self.store_prepared(txn_id, &id, message, group);
        stored.map_err(|error| {
            let error = self.append_failed(&LogId::of(id), error);
            self.transactions_failed(error)
        })?;
        self.count_tenant_transaction(txn_id, true);
        self.refused_for_space_at = None;
        Ok(())
    }

    /// Stores the message of a new transaction. If there is no space for it, its stream makes some, as for a message that is
    /// published there ([`Engine::append_making_room`]).
    fn store_prepared(
        &mut self,
        txn_id: &[u8],
        id: &StreamId,
        message: &Append<'_>,
        group: &[u8],
    ) -> Result<(), StorageError> {
        let store = |engine: &mut Self| match &mut engine.txn {
            Some(store) => store.prepare(txn_id, group, id.name(), message),
            None => Err(StorageError::WriterFrozen),
        };
        let stored = self.check_memory(message).and_then(|()| store(self));
        if !is_refused_for_space(&stored) {
            return stored;
        }
        let is_shared = self.shared_wal.is_some();
        if self.known_named_streams.contains(id) && !is_shared {
            // Nothing can be deleted from a closed stream. If this fails, the message stays refused.
            let _ = self.ensure_named_stream_open(id);
        }
        let partitions = self.partitioned.get(id).and_then(|stream| {
            let all = (0..stream.count().get()).map(PartitionIndex::new);
            all.max_by_key(|idx| stream.partition(*idx).map_or(0, Log::durable_record_bytes))
        });
        let target = match partitions {
            Some(largest) => Target::Partition(id, largest),
            None if id.is_default() => Target::Default,
            None if is_shared => Target::Shared,
            None => Target::Named(id),
        };
        self.append_making_room(target, message, store)
    }

    /// Commits a transaction: consumers get its message from now on. This returns where the message is in its stream.
    ///
    /// A producer that has got no answer can do the same again, and gets the same one. If this has failed, the next commit goes
    /// on with the step that has not worked.
    ///
    /// # Errors
    /// [`EngineError::Txn`] if the transaction is unknown or rolled back. An error of the stream or a storage error if the
    /// message cannot be stored, or if the result cannot be written down.
    pub fn txn_commit(&mut self, txn_id: &[u8]) -> Result<Offset, EngineError>
    where
        F: Clone,
    {
        let offset = match self.txn_state(txn_id)? {
            TxnState::Ended(TxnOutcome::Committed(offset)) => return Ok(offset),
            TxnState::Ended(outcome) => {
                return Err(EngineError::Txn(TxnError::AlreadyResolved { outcome }));
            }
            TxnState::Stored(offset) => offset,
            TxnState::Open => {
                // Its producer has decided. If this fails now, the producer gets as much time again to repeat it.
                self.txn_store()?.restart_time(txn_id);
                self.store_txn_message(txn_id)?
            }
        };
        self.end_transactions(&[txn_id.to_vec()], TxnOutcome::Committed(offset))?;
        Ok(offset)
    }

    /// The first step of a commit: stores the message of an open transaction in its stream.
    fn store_txn_message(&mut self, txn_id: &[u8]) -> Result<Offset, EngineError>
    where
        F: Clone,
    {
        // If a sync has failed there, the next start could find that the transaction is rolled back.
        self.check_transactions_go_on()?;
        let half = self.txn_store()?.message(txn_id).cloned();
        let half = half.ok_or(EngineError::Txn(TxnError::UnknownTxn))?;
        let producer_id = numbered::producer_of_txn(txn_id);
        let number = DedupRequest {
            producer_id: &producer_id,
            // The id can have been that of an older transaction, too.
            epoch: half.prepared_at.get(),
            msg_id: b"",
            seq: Some(0),
        };
        let to = Destination {
            stream: &half.stream,
            ..Destination::default()
        };
        self.is_committing = true;
        let outcome = self.publish(&to, &half.message(), Some(number));
        self.is_committing = false;
        let outcome = outcome?;
        // It is never refused: there is only one number, and nobody has a higher epoch.
        let offset = outcome.offset();
        let offset = offset.ok_or(EngineError::Txn(TxnError::UnknownTxn))?;
        self.txn_store()?.set_stored(txn_id, offset);
        Ok(offset)
    }

    /// Rolls a transaction back: nobody ever gets its message. A producer that has got no answer can do the same again.
    ///
    /// # Errors
    /// [`EngineError::Txn`] if the transaction is unknown or committed. If a commit has failed so that nobody can say now
    /// whether the message is stored, the error that says why. A storage error if the result cannot be written down.
    pub fn txn_rollback(&mut self, txn_id: &[u8]) -> Result<(), EngineError> {
        let looked = self.finish_commit(txn_id);
        match self.txn_state(txn_id)? {
            TxnState::Open => {
                looked?;
                self.end_transactions(&[txn_id.to_vec()], TxnOutcome::RolledBack)
            }
            TxnState::Ended(TxnOutcome::RolledBack) => Ok(()),
            TxnState::Stored(offset) | TxnState::Ended(TxnOutcome::Committed(offset)) => {
                let outcome = TxnOutcome::Committed(offset);
                Err(EngineError::Txn(TxnError::AlreadyResolved { outcome }))
            }
        }
    }

    /// The transactions that the producers of `group` have to be asked about now. They are not asked about them again for a
    /// while.
    pub fn txn_questions(&mut self, group: &[u8]) -> Vec<Vec<u8>> {
        let store = self.txn.as_mut();
        store.map_or_else(Vec::new, |store| store.questions(group, MAX_AT_ONCE))
    }

    /// Does what a producer of `group` has answered to [`Engine::txn_questions`]. If it does not know the transaction, it is
    /// asked again later, or another one is.
    ///
    /// # Errors
    /// [`EngineError::TxnCheckUnauthorized`] if the transaction is open and belongs to another group. The others are those of
    /// [`Engine::txn_commit`] and [`Engine::txn_rollback`].
    pub fn txn_answer(
        &mut self,
        txn_id: &[u8],
        decision: TxnCheckDecision,
        group: &[u8],
    ) -> Result<(), EngineError>
    where
        F: Clone,
    {
        // What became of one that has ended is no secret, and cannot change.
        let is_open = !matches!(self.txn_state(txn_id), Ok(TxnState::Ended(_)) | Err(_));
        if is_open && self.txn_store()?.table().group_of(txn_id) != Some(group) {
            return Err(EngineError::TxnCheckUnauthorized);
        }
        match decision {
            TxnCheckDecision::Commit => self.txn_commit(txn_id).map(|_| ()),
            TxnCheckDecision::Rollback => self.txn_rollback(txn_id),
            TxnCheckDecision::Unknown => Ok(()),
        }
    }

    /// Does what is due for the transactions without a request: ends those whose time is over, and deletes what nobody needs any
    /// more ([`TxnStore::clean`]). This must not happen in the middle of a request: that could be the commit of a transaction
    /// that is ended here.
    pub(super) fn look_after_transactions(&mut self) {
        self.end_overdue_transactions();
        let cleaned = self.txn.as_mut().map_or(Ok(()), TxnStore::clean);
        if let Err(error) = cleaned {
            self.housekeeping_failures.transactions += 1;
            self.log_housekeeping_failure(TXN_SUBDIR, "transactions", &error);
        }
    }

    /// Rolls back the transactions that nobody has ended in time ([`TxnConfig::timeout_ms`]). Those that are committed, only
    /// that this could not be written down before, get another try.
    pub(super) fn end_overdue_transactions(&mut self) {
        let store = self.txn.as_mut();
        let overdue = store.map_or_else(Vec::new, |store| store.overdue(MAX_AT_ONCE));
        if overdue.is_empty() {
            return;
        }
        let abandoned = self.finish_commits(overdue);
        let Some(message) = abandoned
            .first()
            .and_then(|txn_id| self.txn.as_ref()?.message(txn_id))
        else {
            return;
        };
        let stream = message.stream.clone();
        let before = self.open_transactions();
        let result = self.end_transactions(&abandoned, TxnOutcome::RolledBack);
        let ended = before - self.open_transactions();
        let timeouts = &mut self.counters.transactions_timed_out;
        *timeouts = timeouts.saturating_add(ended as u64);
        let now = self.log.now_monotonic();
        if ended > 0 {
            if let Some(held_back) = self.log_throttles.abandoned.admit(now) {
                tracing::warn!(
                    transactions = ended,
                    stream,
                    timeout_ms = self.txn_config.timeout_ms,
                    held_back,
                    "transactions are rolled back because nobody has ended them in time"
                );
            }
        }
        if let Err(error) = result {
            self.log_unfinished(abandoned.len() - ended, &error);
        }
    }

    /// Finishes the commits that the end of the broker has interrupted. Otherwise, these transactions would count as open, and
    /// would be rolled back in the end, although consumers can have their messages.
    pub(super) fn finish_interrupted_commits(&mut self) {
        let store = self.txn.as_ref();
        let open = store.into_iter().flat_map(|store| store.table().open_ids());
        let open = open.map(<[u8]>::to_vec).collect();
        self.finish_commits(open);
    }

    /// Finishes the commits of those of these open transactions whose messages are in their streams already, and returns the
    /// others. Those of which nobody can say it now stay open, and are in neither.
    fn finish_commits(&mut self, mut txn_ids: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
        // One stream after the other: maybe not all of them can be open at the same time.
        txn_ids.sort_by_cached_key(|txn_id| {
            let message = self.txn.as_ref().and_then(|store| store.message(txn_id));
            message.map(|message| message.stream.clone())
        });
        let mut failures = Vec::new();
        txn_ids.retain(|txn_id| {
            let is_committed = self.finish_commit(txn_id);
            matches!(
                is_committed.map_err(|error| failures.push(error)),
                Ok(false)
            )
        });
        if let Some(error) = failures.first() {
            self.log_unfinished(failures.len(), error);
        }
        txn_ids
    }

    /// Whether the message of an open transaction is in its stream already. In that case, this writes down that the transaction
    /// is committed.
    ///
    /// # Errors
    /// If nobody can say it now ([`Engine::where_stored`]), or if it cannot be written down.
    fn finish_commit(&mut self, txn_id: &[u8]) -> Result<bool, EngineError> {
        let offset = match self.txn_state(txn_id) {
            Ok(TxnState::Open) => self.where_stored(txn_id)?,
            Ok(TxnState::Stored(offset)) => Some(offset),
            Ok(TxnState::Ended(_)) | Err(_) => None,
        };
        let Some(offset) = offset else {
            return Ok(false);
        };
        self.txn_store()?.set_stored(txn_id, offset);
        self.end_transactions(&[txn_id.to_vec()], TxnOutcome::Committed(offset))?;
        Ok(true)
    }

    /// Writes down what became of open transactions, and forgets what was only needed until then. If this fails, some of them
    /// can have ended all the same.
    fn end_transactions(
        &mut self,
        txn_ids: &[Vec<u8>],
        outcome: TxnOutcome,
    ) -> Result<(), EngineError> {
        self.check_transactions_go_on()?;
        let store = self.txn_store()?;
        let message = txn_ids.iter().map(|txn_id| store.message(txn_id));
        let streams = message.map(|message| message.map(|message| message.stream.clone()));
        let streams: Vec<Option<String>> = streams.collect();
        let (ended, result) = store.end(txn_ids, outcome);
        for (txn_id, stream) in ended.iter().zip(streams) {
            let stream = stream.unwrap_or_default();
            self.count_tenant_transaction(txn_id, false);
            self.forget_number(txn_id, &stream);
            // If it is rolled back, there is room for another message.
            self.end_tenant_pause(&stream);
        }
        result.map_err(|error| self.transactions_failed(error.into()))
    }

    fn log_unfinished(&mut self, transactions: usize, error: &EngineError) {
        let now = self.log.now_monotonic();
        if let Some(held_back) = self.log_throttles.unfinished.admit(now) {
            tracing::warn!(
                transactions,
                %error,
                held_back,
                "transactions stay open for now, because the broker cannot find out or write down what became of them"
            );
        }
    }
}
