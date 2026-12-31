// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the broker sends on its own initiative, and how a client waits for it. This client and the async one have it in common.
//! There is no IO here.
//!
//! The broker writes such a frame after a reply, on whichever request happens to come next, so any request can meet one. They
//! answer nothing, and must never be counted as a reply. So a client sets them aside until the caller asks for them. If it waits
//! for one, it has to send requests, such as a `Ping`: otherwise the broker writes nothing at all.

use crate::{ClientError, ConfirmOutcome, TxnDecision, TxnId};
use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{
    decode_produce_confirm, decode_txn_resolve, encode_txn_check_result, produce_confirm_status,
    TxnCheckResultBody,
};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// The most entries [`Notices`] keeps of each kind, so a caller that never asks for them cannot make the
/// client grow without bound.
const MAX_NOTICES: usize = 1024;

/// How long a call that waits for one of the [`Notices`] pauses before it asks again: at first, and at
/// most after doubling the pause each time. See [`Polls`].
const POLL_PAUSE: (Duration, Duration) = (Duration::from_millis(1), Duration::from_millis(32));

/// How long answers to transaction checks are held back to go out together. A broker of version 0.1.0 hangs up
/// on a client it has not heard from for 30 seconds, so many slow answers must not wait for each other.
pub const TXN_ANSWER_DELAY: Duration = Duration::from_millis(100);

/// The frames that the broker has sent on its own initiative.
#[derive(Debug, Default)]
pub struct Notices {
    /// Level-2 `ProduceConfirm`s (#497), oldest first, for a later [`Client::produce_confirmed`](crate::Client::produce_confirmed)
    /// whose produce resolves to the same offset.
    confirms: VecDeque<(u64, ConfirmOutcome)>,
    /// The ids of the transactions the broker asked about (`TxnCheck`, #640), oldest first and without
    /// repeats, for the next [`Client::run_transaction_listener`](crate::Client::run_transaction_listener).
    txn_checks: VecDeque<Vec<u8>>,
}

impl Notices {
    /// Sets the frame aside if it is a notice, and says whether it was one.
    ///
    /// # Errors
    /// [`ClientError::BadResponse`] if it is one that cannot be read.
    pub fn set_aside(&mut self, ty: FrameType, body: &[u8]) -> Result<bool, ClientError> {
        match ty {
            FrameType::ProduceConfirm => {
                let confirm = decode_produce_confirm(body).map_err(|_| {
                    ClientError::BadResponse("produce-confirm body was not nine bytes")
                })?;
                if self.confirms.len() == MAX_NOTICES {
                    self.confirms.pop_front();
                }
                self.confirms
                    .push_back((confirm.offset, confirm_outcome(confirm.status)));
                Ok(true)
            }
            FrameType::TxnCheck => {
                let check = decode_txn_resolve(body)
                    .map_err(|_| ClientError::BadResponse("malformed txn-check body"))?;
                // The broker asks again about one that does not fit, but only a few times before it rolls the
                // transaction back.
                if self.txn_checks.len() < MAX_NOTICES
                    && !self.txn_checks.iter().any(|id| id == check.txn_id)
                {
                    self.txn_checks.push_back(check.txn_id.to_vec());
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Sets aside the notices at the front of `buf`, which came with the last reply. The broker flushes them together with it, so
    /// they are usually buffered already. Any that are not are met by the next read.
    ///
    /// # Errors
    /// As [`Notices::set_aside`].
    pub fn set_aside_buffered(&mut self, buf: &mut Vec<u8>) -> Result<(), ClientError> {
        while let Ok(FrameDecode::Frame {
            type_tag,
            body,
            consumed,
        }) = decode_frame(buf)
        {
            match FrameType::from_u8(type_tag) {
                Some(ty) if self.set_aside(ty, body)? => {
                    buf.drain(..consumed);
                }
                _ => break,
            }
        }
        Ok(())
    }

    /// Removes and returns the confirmation for `offset`, if it has arrived.
    pub fn take_confirm(&mut self, offset: u64) -> Option<ConfirmOutcome> {
        let at = self.confirms.iter().position(|&(o, _)| o == offset)?;
        self.confirms.remove(at).map(|(_, outcome)| outcome)
    }

    /// Removes and returns the ids of all transactions that the broker has asked about.
    pub fn take_txn_checks(&mut self) -> VecDeque<Vec<u8>> {
        std::mem::take(&mut self.txn_checks)
    }

    /// All transactions that the broker has asked about, the oldest question first. The questions stay here until
    /// [`Notices::forget_txn`].
    #[must_use]
    pub fn txn_checks(&self) -> Vec<TxnId> {
        let ids = self.txn_checks.iter();
        ids.map(|id| TxnId::new(id.clone())).collect()
    }

    /// Drops the question about a transaction, because it is answered, or because the producer has ended the transaction itself.
    pub fn forget_txn(&mut self, txn_id: &[u8]) {
        self.txn_checks.retain(|id| id != txn_id);
    }
}

/// Adds the answer to a question about a transaction to `wire`.
///
/// # Errors
/// [`ClientError::Body`] or [`ClientError::Frame`] if it cannot be sent, which no id from the broker is too long for.
pub fn answer_txn_check(
    txn_id: &[u8],
    decision: TxnDecision,
    wire: &mut Vec<u8>,
) -> Result<(), ClientError> {
    let decision = decision.to_wire();
    let mut body = Vec::new();
    encode_txn_check_result(&TxnCheckResultBody { txn_id, decision }, &mut body)
        .map_err(ClientError::Body)?;
    encode_frame(FrameType::TxnCheckResult, &body, wire).map_err(ClientError::Frame)
}

/// Accepts the reply to a `Ping`.
///
/// # Errors
/// [`ClientError::Unexpected`] if it is another one.
pub fn expect_pong(ty: FrameType, _body: &[u8]) -> Result<(), ClientError> {
    match ty {
        FrameType::Pong => Ok(()),
        other => Err(ClientError::Unexpected(other)),
    }
}

/// Maps a wire `ProduceConfirm` status byte (#497) to a client [`ConfirmOutcome`]. An unknown future
/// status decodes to [`ConfirmOutcome::Unknown`] (forward-compatible: the codec already tolerated it),
/// never an error.
fn confirm_outcome(status: u8) -> ConfirmOutcome {
    match status {
        produce_confirm_status::CONSUMED => ConfirmOutcome::Consumed,
        produce_confirm_status::TIMED_OUT => ConfirmOutcome::TimedOut,
        produce_confirm_status::DEAD_LETTERED => ConfirmOutcome::DeadLettered,
        other => ConfirmOutcome::Unknown(other),
    }
}

/// Paces a call that can only ask the broker again and again until something has happened. Without a pause
/// between two rounds, a long wait would keep a core busy on both sides.
#[derive(Debug)]
pub struct Polls {
    /// When the call gives up.
    pub deadline: Instant,
    /// Zero before the first round, which starts at once.
    pause: Duration,
}

impl Polls {
    /// Rounds until `deadline`.
    #[must_use]
    pub fn until(deadline: Instant) -> Polls {
        Polls {
            deadline,
            pause: Duration::ZERO,
        }
    }

    /// How long to wait before the next round, or `None` if the deadline has passed. A pause ends at the
    /// deadline at the latest and a round follows it, so nothing that arrives during a pause is missed.
    pub fn next_pause(&mut self) -> Option<Duration> {
        let mut pause = self.pause;
        if !pause.is_zero() {
            let time_left = self.deadline.saturating_duration_since(Instant::now());
            if time_left.is_zero() {
                return None;
            }
            pause = pause.min(time_left);
        }
        self.pause = (self.pause * 2).clamp(POLL_PAUSE.0, POLL_PAUSE.1);
        Some(pause)
    }

    /// Makes the next pause a short one, because more may follow soon.
    pub fn go_on(&mut self) {
        self.pause = POLL_PAUSE.0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_proto::message::{
        encode_produce_confirm, encode_txn_resolve, ProduceConfirmBody, TxnResolveBody,
    };

    fn confirmation(offset: u64) -> (FrameType, Vec<u8>) {
        let mut body = Vec::new();
        let status = produce_confirm_status::CONSUMED;
        encode_produce_confirm(&ProduceConfirmBody { offset, status }, &mut body);
        (FrameType::ProduceConfirm, body)
    }

    fn check(txn_id: &[u8]) -> (FrameType, Vec<u8>) {
        let mut body = Vec::new();
        encode_txn_resolve(&TxnResolveBody { txn_id }, &mut body).unwrap();
        (FrameType::TxnCheck, body)
    }

    #[test]
    fn notices_nobody_asks_for_stay_bounded() {
        let mut notices = Notices::default();
        for n in 0..=MAX_NOTICES as u64 {
            let id = n.to_le_bytes();
            // The broker repeats a question until it is answered.
            for (ty, body) in [confirmation(n), check(&id), check(&id)] {
                assert!(notices.set_aside(ty, &body).unwrap());
            }
        }
        // The oldest confirmation makes room for the newest. A question that does not fit is dropped,
        // since the broker asks again.
        let newest = MAX_NOTICES as u64;
        assert_eq!(notices.take_confirm(0), None);
        assert_eq!(notices.take_confirm(newest), Some(ConfirmOutcome::Consumed));
        assert_eq!(notices.confirms.len(), MAX_NOTICES - 1);
        let kept: Vec<_> = (0..newest).map(|n| n.to_le_bytes().to_vec()).collect();
        assert_eq!(notices.take_txn_checks(), kept);
    }

    #[test]
    fn only_whole_notices_leave_the_buffer() {
        let (mut wire, mut rest) = (Vec::new(), Vec::new());
        for (ty, body) in [confirmation(7), check(b"a"), (FrameType::Pong, Vec::new())] {
            encode_frame(ty, &body, &mut wire).unwrap();
        }
        encode_frame(FrameType::Pong, &[], &mut rest).unwrap();
        let mut notices = Notices::default();
        notices.set_aside_buffered(&mut wire).unwrap();
        assert_eq!(wire, rest);
        assert_eq!(notices.take_confirm(7), Some(ConfirmOutcome::Consumed));
        assert_eq!(notices.take_txn_checks(), [b"a"]);

        // The end of this one has not arrived yet.
        let (ty, body) = confirmation(8);
        let mut wire = Vec::new();
        encode_frame(ty, &body, &mut wire).unwrap();
        let end = wire.pop().unwrap();
        let begin = wire.clone();
        notices.set_aside_buffered(&mut wire).unwrap();
        assert_eq!((&wire, notices.take_confirm(8)), (&begin, None));
        wire.push(end);
        notices.set_aside_buffered(&mut wire).unwrap();
        assert!(wire.is_empty() && notices.take_confirm(8).is_some());
    }
}
