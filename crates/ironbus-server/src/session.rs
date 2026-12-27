// SPDX-License-Identifier: MIT OR Apache-2.0
//! The connection session: it frames the wire protocol onto the engine.
//!
//! A session reads frames from a connection's input buffer, dispatches each to the
//! [`Engine`], and writes response frames back. It is synchronous and buffer-driven: it
//! consumes only the complete frames at the front of the input (a partial trailing frame
//! is left for the next read) and never blocks, so the async TCP server can drive it from
//! a byte stream without owning any IO here. Request/response verbs only: produce (`Pub`),
//! acknowledge (`Ack`), the handshake (`Connect`/`Info`), and keepalive (`Ping`/`Pong`).
//! The streaming consumer-fetch path and capability negotiation are follow-ups.
//!
//! Response frames are self-describing per verb (#179): a `Pub` is answered by a `PubAck`
//! whose body is the 8-byte little-endian assigned offset; an `Ack`/`Nack`/`Term`/`Progress`
//! by an `AckStatus` whose body is a one-byte status; a `Flow` batch by a `FlowEnd` whose
//! body is the 4-byte little-endian delivered count; and `Err` carries a UTF-8 message. A
//! malformed frame envelope is unrecoverable for a length-prefixed stream, so it ends the
//! session.

use crate::actor::{
    ActorGone, EngineAccess, EngineHandle, OwnedAppend, OwnedDedup, ProduceOutcome,
    ProduceSubmission, TryTake,
};
use crate::cluster::dataplane::FollowerReadOutcome;
use crate::cluster::read_consistency::ReadTier;
use crate::engine::{
    is_reserved_producer, producer_of_importer, AppendOutcome, DamageGap, Destination, Engine,
    EngineError, GroupRef, Poll, Settled, Size, StreamBatch, StreamPart, StreamRawBatch,
    Subscription, Waiter, Window,
};
// The Linux `sendfile(2)` zero-copy Tier-S types (#1034 / #658). Gated on `target_os = "linux"` — the
// only target the splice path compiles on; every other target takes the userspace copy path and never
// references these (so the import would be unused there under `-D warnings`).
#[cfg(target_os = "linux")]
use crate::engine::{SpliceSource, StreamFdBatch};
use bytes::Bytes;
use ironbus_core::binding::{single_home, Resolution};
use ironbus_core::clock::Clock;
use ironbus_core::codec::BodyChecksums;
use ironbus_core::compress::{
    decompress_payload, read_descriptor, validate_descriptor_shape, NoDictionaries,
    DEFAULT_MAX_DECOMPRESSED_BYTES,
};
use ironbus_core::confirm::{ConfirmStatus, ReadyConfirm};
use ironbus_core::dedup::{MAX_MSG_ID_LEN, MAX_PRODUCER_ID_LEN};
use ironbus_core::keyshared::MemberId;
use ironbus_core::lease::LeaseToken;
use ironbus_core::producer_mark;
use ironbus_core::resolve_cache::ResolveCache;
use ironbus_core::subject::{Subject, SubjectPattern};
use ironbus_core::sublist::SublistSnapshot;
use ironbus_core::types::{Offset, RecordFlags};
use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameError, FrameType};
use ironbus_proto::message::{
    decode_ack, decode_bind_subject, decode_connect, decode_cumulative_ack, decode_fetch,
    decode_pause_group, decode_pub, decode_pub_subject, decode_pub_to, decode_stream_commit,
    decode_stream_declare, decode_stream_fetch, decode_stream_info, decode_sub, decode_sub_subject,
    decode_sub_to, decode_txn_check_result, decode_txn_listen, decode_txn_prepare,
    decode_txn_resolve, encode_dead_letter, encode_deliver_batch_frame_with, encode_deliver_frame,
    encode_gap_marker, encode_info, encode_not_leader, encode_produce_confirm, encode_pub_ack,
    encode_stream_info_response, encode_truncated, encode_txn_resolve, gap_reason,
    parse_connect_auth, produce_confirm_status, pub_ack_level, AckLevel, AckOp, ConsumeTier,
    CreditAdvert, DeadLetterBody, DeliverBatchHeader, DeliverBody, GapMarkerBody, InfoBody,
    NotLeaderBody, ProduceConfirmBody, PubAckBody, PubBody, PubDedup, StreamInfoResponseBody,
    TruncatedBody, TxnResolveBody, DEAD_LETTER_MAX_DELIVER, MAX_MESSAGE_LEN, PUB_WIRE_ONLY_FLAGS,
};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::log::Append;
use ironbus_storage::segment::{frame_len, OwnedRecord, RawByteRun, StorageError};
use ironbus_storage::streamset::StreamId;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// An id for the engine that no other connection of this process has or had.
pub(crate) fn next_member_id() -> MemberId {
    // Whoever chooses an id for [`Session::with_member_id`] takes a small one. So it is never one of these.
    static NEXT: AtomicU64 = AtomicU64::new(1 << 63);
    MemberId::new(NEXT.fetch_add(1, Ordering::Relaxed))
}

/// Who a connection is for the engine. Each default is another one, so two sessions are never the same by accident.
#[derive(Clone, Copy, Debug)]
struct ConnectionId(MemberId);

impl Default for ConnectionId {
    fn default() -> ConnectionId {
        ConnectionId(next_member_id())
    }
}

/// A session error that ends the connection.
#[derive(Debug)]
pub enum SessionError {
    /// The frame envelope was malformed (a zero or over-cap length prefix); a
    /// length-prefixed stream cannot resync, so the connection must close.
    BadFrame(FrameError),
    /// The engine hit a fatal, unrecoverable error (a frozen writer or a broken
    /// invariant): retrying is pointless, so the session ends. The real error is carried
    /// for the caller to log.
    EngineFatal(EngineError),
    /// The append actor is no longer running (it exited or panicked), so no engine command can
    /// be served: the session ends cleanly rather than hanging on a dead actor. This is the
    /// typed "actor gone" path (#177): a closed channel is an error, never a panic.
    ActorGone,
    /// An authentication or authorization failure on an auth-required broker (#631, V2-M7): the
    /// uniform "Authorization Violation" `Err` frame has ALREADY been written to the output buffer
    /// (so the client receives it), and the connection must now CLOSE — per the auth contract, every
    /// authn/authz failure replies the one uniform error and then closes. The variant carries no
    /// sub-reason on the wire (the `Err` body is the fixed message with no code), so it leaks no
    /// oracle; the trusted-side detail lives in the (future #635) audit log, never here.
    AuthViolation,
}

impl core::fmt::Display for SessionError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SessionError::BadFrame(e) => write!(f, "malformed frame, closing session: {e}"),
            SessionError::EngineFatal(e) => write!(f, "fatal engine error, closing session: {e}"),
            SessionError::ActorGone => {
                write!(f, "the append actor is gone, closing session")
            }
            SessionError::AuthViolation => {
                write!(f, "authorization violation, closing session")
            }
        }
    }
}

impl From<ActorGone> for SessionError {
    fn from(_: ActorGone) -> Self {
        SessionError::ActorGone
    }
}

impl std::error::Error for SessionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SessionError::BadFrame(e) => Some(e),
            SessionError::EngineFatal(e) => Some(e),
            _ => None,
        }
    }
}

/// The result of one [`Session::process`] pass over a connection's input buffer: how much was
/// consumed and the minimum buffer length before the next pass can make progress on the partial
/// trailing frame. The `needed` hint is what lets the connection loop avoid the O(n^2) re-decode of
/// a trickled near-cap frame (#176): it only re-calls `process` once the buffer reaches `needed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// The number of input bytes consumed (the complete frames at the front were dispatched).
    pub consumed: usize,
    /// The minimum length the POST-DRAIN buffer (after `consumed` bytes are drained) must reach
    /// before another `process` pass can make progress on the trailing partial frame. `0` if this pass
    /// has ended early because its answers are long ([`Portions::pass`]). There can be more complete
    /// frames then, and the last answer can go on, so the next pass should follow as soon as this one's answers are sent.
    pub needed: usize,
    /// Whether this pass processed any frame that may have advanced a work-group's committed cursor
    /// (an `Ack`/`Flow`), so the caller knows whether the interval checkpoint is worth running. It is
    /// `false` for a ping-only (or connect-only) pass, which is what keeps a ping off the actor's
    /// checkpoint path entirely: a ping never triggers a `maybe_checkpoint` command, so a stalled
    /// produce fsync on another connection cannot head-of-line-block it (invariant 4, #177).
    pub committed_progress: bool,
}

/// One ordered `sendfile(2)` splice to interleave into a `process` pass's response bytes (#1034 / #658):
/// a `DeliverBatch` frame whose fixed header was written into `out` up to `out_pos`, but whose BODY
/// (`len` bytes at `file_offset` in a sealed segment) is NOT in `out` — the server writer splices it from
/// the page cache straight to the socket at `out_pos`, then resumes writing `out`. The `holder` keeps the
/// segment fd OPEN for the whole splice (a fresh owned reader, so a concurrent compaction retire cannot
/// close it), and is dropped only after the `sendfile` completes. Ordered by `out_pos` (a Flow can drain
/// several batches per pass), so the writer walks them front-to-back. Linux-only (carries a raw fd).
#[cfg(target_os = "linux")]
pub(crate) struct SpliceDirective {
    /// The position in `out` up to which the writer must `write_all` before this splice: the byte just
    /// PAST this `DeliverBatch` frame's fixed header (and any frames before it), where the spliced body
    /// belongs.
    pub(crate) out_pos: usize,
    /// Keeps the segment reader (and thus its fd) alive across the whole splice; exposes the raw fd via
    /// [`SpliceSource::splice_raw_fd`]. Type-erased so the filesystem type does not enter this struct.
    pub(crate) holder: Box<dyn SpliceSource>,
    /// The absolute byte offset in the segment file where the spliced run's first frame begins.
    pub(crate) file_offset: u64,
    /// The run's on-disk byte length: exactly the `DeliverBatch` body, spliced verbatim.
    pub(crate) len: usize,
}

#[cfg(target_os = "linux")]
impl std::fmt::Debug for SpliceDirective {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The `Box<dyn SpliceSource>` holder is not `Debug`; surface its raw fd instead, which is all a
        // reader of a `Session` dump needs (the derived `Session` `Debug` requires this field be `Debug`).
        f.debug_struct("SpliceDirective")
            .field("out_pos", &self.out_pos)
            .field("fd", &self.holder.splice_raw_fd())
            .field("file_offset", &self.file_offset)
            .field("len", &self.len)
            .finish()
    }
}

/// Why a client may not have sent anything for a while ([`Session::why_silent`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Silence {
    /// It has not logged in yet.
    NotLoggedIn,
    /// It should have sent something, because others have to wait for it ([`Engine::patience_with`]).
    ///
    /// [`Engine::patience_with`]: crate::engine::Engine::patience_with
    HoldsUpOthers,
    /// It is working on messages, and still has time left for at least one of them.
    AtWork,
    /// It has nothing to do.
    Idle,
}

/// A CONTIGUOUS run of leased Tier-W records staged for ONE zero-copy `DeliverBatch` (#546, M1-I8).
///
/// The batched Tier-W delivery path drains records through the SAME per-record [`Session::poll_next`]
/// the unbatched path uses. So every lease, ack/nack, visibility timeout, redelivery, `MaxDeliver`/DLQ,
/// and `key_shared` routing stays as it is. It
/// stages each `Poll::Message` here instead of framing a `Deliver` immediately. A run only ever holds
/// records with CONTIGUOUS offsets (`first_offset + i`), so the batch frame can carry them positionally;
/// a non-contiguous delivery (a `key_shared` skip, a competing peer's interleave, an acked hole) flushes
/// the current run and starts a fresh one. On flush a run of >= 2 records is resealed to ONE shared lease
/// generation and shipped as a single `DeliverBatch` (its sealed prefix zero-copy); a length-1 run ships
/// as a single per-record `Deliver`, byte-for-byte the unbatched path. For the engine, this consumer
/// already holds the staged records; flushing only reseals their generation and frames them.
#[derive(Debug)]
struct StagedRun {
    /// The log offset of the FIRST staged record; the i-th staged record has offset `first_offset + i`.
    first_offset: u64,
    /// The lease generation the whole run is resealed to on flush — the FIRST staged record's own
    /// claim generation (every later record's distinct generation is overwritten to this).
    shared_generation: u64,
    /// The decoded records in offset order, held for the per-record tail / length-1 emit (the sealed
    /// prefix ships zero-copy from `read_range_raw`, so those decoded copies are simply dropped).
    records: Vec<OwnedRecord>,
    /// So many bytes the records have together, as they are stored.
    bytes: usize,
    /// The run's STAGED generation set (#1168), parallel to `records`: `generations[i]` is the claim
    /// generation THIS session was granted when it staged the record at `first_offset + i`. The
    /// flush-time engine reseal is GATED on it — an offset is resealed to `shared_generation` ONLY
    /// while its current lease generation is still exactly the one staged here — so the reseal can
    /// never clobber a competing consumer's newer mid-drain reclaim (see [`Engine::reseal_batch_in`]).
    ///
    /// [`Engine::reseal_batch_in`]: crate::engine::Engine::reseal_batch_in
    generations: Vec<u64>,
}

impl StagedRun {
    fn new() -> StagedRun {
        StagedRun {
            first_offset: 0,
            shared_generation: 0,
            records: Vec::new(),
            bytes: 0,
            generations: Vec::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// The offset the NEXT record must carry to extend this run (one past the last staged record).
    fn next_offset(&self) -> u64 {
        self.first_offset.saturating_add(self.records.len() as u64)
    }

    /// Begins a fresh run anchored at `offset` under `generation` (the caller flushed any prior run
    /// first). Reuses the vecs' capacity (they were cleared on the prior flush).
    fn begin(&mut self, offset: u64, generation: u64) {
        self.first_offset = offset;
        self.shared_generation = generation;
        self.clear();
    }

    /// Stages `record` (claimed under `generation`) at the run's tail. The staged generation set
    /// extends in LOCKSTEP with the records, so `generations[i]` always names the claim generation of
    /// the record at `first_offset + i` (#1168).
    fn push(&mut self, record: OwnedRecord, generation: u64) {
        let len = record.encoded_len();
        self.bytes = self.bytes.saturating_add(len);
        // Each message comes from a read of its own. There can be thousands in a batch, so the short ones must not keep what
        // was read together with them.
        let is_short = len < 4096;
        self.records
            .push(if is_short { record.detached() } else { record });
        self.generations.push(generation);
    }

    /// Empties the run after a flush. The records AND the staged generation set clear in lockstep, so
    /// a stale staged generation can never leak into a later run's reseal gate (#1168).
    fn clear(&mut self) {
        self.records.clear();
        self.bytes = 0;
        self.generations.clear();
    }
}

/// What a client wants with a Flow or a Fetch.
#[derive(Debug)]
struct Wanted {
    /// At most this many messages and notices.
    messages: u32,
    /// No further message once the answer has this many bytes. 0 is no limit.
    bytes: u64,
    /// No further message from this time on. It is a time of the engine's monotonic clock.
    deadline: Option<u64>,
    /// How long the answer can wait for messages if there are none.
    patience: Duration,
}

/// What it can get.
#[derive(Debug)]
struct Grant {
    /// At most this many messages and notices.
    messages: u32,
    /// No further message once the answer has this many bytes.
    bytes: u64,
    /// The client wants everything that its window has room for. If it gets that, the window grows (#552).
    fills_window: bool,
}

/// How much of the answers is put together before it is sent.
#[derive(Clone, Copy, Debug)]
struct Portions {
    /// With this many bytes of answers, a pass over the requests of a client ends, so that the answers are sent before the
    /// next requests are looked at. Otherwise, a client could send many requests at once and make the broker hold the answers
    /// to all of them. One answer to a consumer can also be that long. Then the pass ends in the middle of it ([`Answer`]).
    /// It also ends once something is to be sent with `sendfile`, because that keeps a file open.
    pass: usize,
    /// At most this many bytes of messages are read for a consumer before they are added to its answer, unless it is one
    /// message.
    part: usize,
}

impl Default for Portions {
    fn default() -> Self {
        Portions {
            pass: 64 * 1024,
            // Each part takes a trip to the engine. With smaller parts, these would take a large share of the time.
            part: 1024 * 1024,
        }
    }
}

impl Portions {
    /// The same as [`Portions::part`], but not more than a quarter of the budget that a connection has (#275), of which 0 is
    /// no limit. Until a batch is sent, it can take this memory three times: as messages, as it is stored, and as a frame.
    fn part_within(self, budget: u64) -> usize {
        if budget == 0 {
            return self.part;
        }
        // Even smaller parts would only take time.
        let least = self.part.min(16 * 1024);
        let quarter = usize::try_from(budget / 4).unwrap_or(usize::MAX);
        quarter.clamp(least, self.part)
    }
}

/// Why a search for messages has ended.
enum Drained {
    /// There is nothing, and this is how the client can wait for something.
    Nothing(Waiter),
    /// There is enough to send. After that, the answer goes on.
    Paused,
    /// The client gets no more with this answer, although there can be more.
    Enough,
    /// The messages cannot be read. The client has been told, so its answer is complete.
    Failed,
}

/// An answer to a consumer that goes on with the next pass.
///
/// It can have as many bytes as the budget of the connection (#275). The broker does not put all of that together before it
/// sends anything. So a pass ends once there is enough to send ([`Portions::pass`]), and the next one goes on with the answer
/// before it looks at the next request.
#[derive(Debug)]
enum Answer {
    /// To a Flow or a Fetch.
    Group(GroupAnswer),
    /// To a streaming fetch.
    Stream(StreamAnswer),
}

/// The answer to a Flow or a Fetch, as far as it has come.
#[derive(Debug)]
struct GroupAnswer {
    wanted: Wanted,
    grant: Grant,
    /// So many messages and notices were found for it. This includes the messages that could not be sent to this client.
    found: u32,
    /// So many messages are in it.
    delivered: u32,
    /// So many bytes the messages have together.
    bytes: u64,
    /// The messages that are to be sent as one batch.
    run: StagedRun,
    /// The answer does not go on from this time on ([`Engine::end_of_answer`]). `None` before its first part is sent.
    until: Option<u64>,
}

/// The answer to a streaming fetch, as far as it has come.
#[derive(Debug)]
struct StreamAnswer {
    /// What the client can still get. `None` if the answer is complete.
    rest: Option<Window>,
    /// The client wants no messages from this offset on (#772).
    end: Option<Offset>,
    /// At most this many bytes. Each message counts as its record does, but with the payload that the client gets, and
    /// without the mark of a numbered message (#638). The window counts the record as it is stored.
    max_bytes: Option<usize>,
    /// With this many messages, the answer fills the window of the connection, and that grows (#552).
    full_at: Option<u32>,
    /// Whether the messages come from this node's copy of a partition that another node leads (#735). Before the first
    /// read, this only says that they can.
    is_from_copy: bool,
    /// So many messages are in it.
    delivered: u32,
    /// So many bytes these messages have together.
    bytes: usize,
    /// The answer ends before the message with this offset, because it cannot be sent to this client.
    unsent: Option<(u64, NotSent)>,
}

/// Why a message cannot be sent to a client.
#[derive(Clone, Copy, Debug)]
enum NotSent {
    /// It is compressed, the client cannot read that, and the broker cannot decompress it.
    Compressed,
    /// It has more than [`MAX_MESSAGE_LEN`] bytes. Such messages are not accepted any more, but a stream can have old ones.
    TooLarge,
}

impl StreamAnswer {
    /// Whether the client can get this many bytes more. The first message can have any size.
    fn has_room_for(&self, bytes: usize) -> bool {
        let fits = |max| self.bytes.saturating_add(bytes) <= max;
        self.delivered == 0 || self.max_bytes.map_or(true, fits)
    }

    fn add(&mut self, messages: u32, bytes: usize) {
        self.delivered = self.delivered.saturating_add(messages);
        self.bytes = self.bytes.saturating_add(bytes);
    }

    /// Ends the answer. Its last part begins at `began` in `out`.
    fn finish(&self, began: usize, out: &mut Vec<u8>) {
        match self.unsent {
            // There is nothing else in the answer. Without an error, the client would take this for the end of the stream.
            Some((offset, why)) if self.delivered == 0 && out.len() == began => {
                let why = match why {
                    NotSent::Compressed => {
                        "is compressed, and the broker cannot decompress it for this client"
                    }
                    NotSent::TooLarge => "is too large to be delivered",
                };
                reply_err(out, &format!("message {offset} {why}"));
            }
            _ => reply(out, FrameType::FlowEnd, &self.delivered.to_le_bytes()),
        }
    }
}

/// A stored message for a client that can read it as it is.
fn deliver_body(record: &OwnedRecord, offset: u64, generation: u64) -> DeliverBody<'_> {
    DeliverBody {
        offset,
        generation,
        flags: record.flags.bits(),
        timestamp_ms: record.timestamp_ms,
        key: &record.key,
        headers: &record.headers,
        payload: &record.payload,
    }
}

/// A stored message for a streaming consumer, and how many bytes it has as a record. It has no lease, and so no generation:
/// the consumer commits by offset.
fn streamed(record: &OwnedRecord) -> (DeliverBody<'_>, usize) {
    let message = deliver_body(record, record.offset.get(), 0);
    (message, record.encoded_len_without_producer())
}

/// The same for the messages in a raw run, up to the first damaged one.
fn messages_in(run: &RawByteRun) -> impl Iterator<Item = (DeliverBody<'_>, usize)> {
    let mut rest = &run.bytes[..];
    let mut next = run.first_offset.get();
    std::iter::from_fn(move || {
        let (record, subject, stream_tag, len) =
            ironbus_core::codec::decode_with_names(rest).ok()?;
        rest = &rest[len..];
        let offset = next;
        next = next.saturating_add(1);
        let (flags, headers, _) = producer_mark::split(record.flags, record.headers);
        let message = DeliverBody {
            offset,
            generation: 0,
            flags: flags.bits(),
            timestamp_ms: record.timestamp_ms,
            key: record.key,
            headers,
            payload: record.payload,
        };
        // A record never has both.
        let name = if subject.is_empty() {
            stream_tag
        } else {
            subject
        };
        let body_len = record.key.len() + headers.len() + record.payload.len();
        Some((message, frame_len(body_len, name)))
    })
}

/// Per-connection session state over a shared [`Engine`].
///
/// # Per-consumer credit (refs #65, #275, #9, #10)
///
/// Each session has its own standing in-flight credit: a connection may hold at most
/// `credit_ceiling` un-acked messages at once (the ceiling comes from
/// [`Engine::consumer_credit`], read once on the first Flow and cached, default 64, NOT 65535).
/// The session does not count them itself, so the count can never drift from true ownership: the engine
/// knows which connection holds which message (#175), and each Flow and Fetch asks it
/// ([`Engine::held_by`]). A message whose time is over does not count.
///
/// A parallel per-consumer BYTE budget (#275) caps the un-acked PAYLOAD bytes a connection may hold,
/// the RAM-side companion to the message count (the ceiling comes from
/// [`Engine::consumer_credit_bytes`], read once on the first Flow and cached, default 8 MiB, `0` =
/// unlimited). The engine counts the bytes together with the messages. The EFFECTIVE per-Flow credit is
/// `min(message credits remaining, byte credits remaining)`, with a hard floor of ONE message: a
/// single message larger than the whole byte budget is still delivered (so an over-budget message
/// never wedges the consumer), but no further message is sent until bytes free up.
///
/// A Flow or a Fetch (see [`Session::deliver`]) delivers at most
/// `min(requested_credit, message credits remaining, byte credits remaining, whatever the group
/// makes available)` (subject to the floor of one), so the EFFECTIVE bound is the MIN of the
/// producer-side group window ([`crate::engine::EngineConfig::max_in_flight`]), this per-consumer
/// message ceiling, and this per-consumer byte budget. Each delivery occupies one message slot and its
/// bytes. BOTH are free again after an ack or a successful nack/term, and when the time for the message is
/// over (redelivery accounting). At zero remaining message credit OR a full byte budget a Flow delivers
/// nothing (beyond the floor of one) until a slot is free, even if the group has messages and other
/// consumers are draining.
///
/// ## Per-consumer isolation
///
/// Because the credit is per CONNECTION, one stuck consumer that fills its ceiling and stops acking pins
/// ONLY its own slots; it never touches the remaining credit of another connection, so it cannot reduce a
/// peer's available deliveries. When the per-group window is the binding constraint instead, both
/// consumers share the same group backpressure, which is the intended behavior.
///
/// ## Redelivery accounting
///
/// When the time for one of this session's messages is over, the engine redelivers it to whoever next
/// polls (the same or another consumer), under a fresh generation. A message that is overdue does not count
/// any more, which FREES this consumer's slot and the message's bytes. The consumer still holds it until
/// somebody has got the message again, so until then, a late ack still counts. The redelivery is counted
/// against the credit of THAT consumer to which it goes. No message is lost or double-counted, and
/// at-least-once is preserved (the message will redeliver until acked).
// Each bool is an INDEPENDENT piece of per-connection protocol state (handshake done, key_shared
// membership, broadcast registration, gap-marker capability), not a set of related options that
// would read better as one enum/bitset, so the four-bool count is intentional rather than a smell.
/// A work-group name held cheaply for per-op hand-off to the engine actor (#487). Wraps an
/// `Arc<str>` so each clone is an atomic refcount bump (no per-op heap allocation) and derefs to
/// `str`, so the engine's `BTreeMap<String, _>` lookup still receives a plain `&str`. The manual
/// `Default` (an empty name selects the default group) keeps the broker's 1.78 MSRV, since
/// `Arc<str>: Default` only exists from Rust 1.80.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GroupName(Arc<str>);

impl Default for GroupName {
    fn default() -> Self {
        GroupName(Arc::from(""))
    }
}

impl std::ops::Deref for GroupName {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl From<&str> for GroupName {
    fn from(s: &str) -> Self {
        GroupName(Arc::from(s))
    }
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default)]
pub struct Session {
    connected: bool,
    /// The pass-scoped LEVEL-0 (no-ack / fire-and-forget) produce batch (#11 fast path): Level-0
    /// produces decoded from one socket read accumulate here and are handed to the actor as ONE
    /// `produce_no_reply_batch` send at the flush boundary, instead of one channel send per message —
    /// the broker-side twin of the client's coalescing `FireForgetProducer`, cutting the per-message
    /// session->actor handoff that caps QoS-0 ingest. It is FLUSHED (so the actor observes this
    /// connection's single total order) before any Level-1 produce or non-produce job and at the end of
    /// every pass, so it never holds state across passes. Empty (the `Default`) for a connection that
    /// never publishes Level-0, so a non-publishing or at-least-once-only connection is unchanged.
    level0_pending: Vec<OwnedAppend>,
    /// The PERSISTENT pipelined at-least-once produce window (#450, #1045): produces SUBMITTED to the
    /// append actor whose acks have not yet been released, kept ACROSS passes (unlike the pass-scoped
    /// `Vec` this used to be). Each pass parks new produces at the BACK and releases only the READY
    /// FRONT PREFIX ([`ProduceSubmission::try_take`], non-blocking) — it never block-awaits an
    /// un-fsync'd produce at the pass boundary anymore. That is what lets ONE connection keep reading
    /// and submitting the NEXT batch while the actor group-commits the CURRENT one (closing the
    /// single-connection ceiling #1045): the `Vec`-scoped drain used to stall the pass on batch N's
    /// fdatasync, starving batch N+1. A [`VecDeque`] so front-prefix release (`pop_front`) and back
    /// park (`push_back`) are both O(1). FIFO submission order is the wire ack order (#917): the front
    /// prefix is released strictly in order and a not-ready front stops the release (the rest are also
    /// not ready). Bounded at [`MAX_PARKED_PRODUCES`] (the connection block-drains the front when acks
    /// lag arrivals). Empty (the `Default`) for a connection that never at-least-once-publishes.
    parked: VecDeque<ParkedPub>,
    /// The answer that the next pass goes on with, if the last one has ended in the middle of it.
    unfinished: Option<Answer>,
    portions: Portions,
    /// The work-group this connection is subscribed to, set by SUB and cleared by UNSUB.
    /// Empty selects the default group (#9), so an unsubscribed consumer behaves exactly as
    /// before. FLOW fetches and ACKs route to this group.
    ///
    /// Held as `Arc<str>` (#487): every consume op (ack/poll/cumulative-ack) hands the group name
    /// to the engine actor by VALUE because the job closure is `'static` (it crosses the actor
    /// channel), so the name must be owned, not borrowed. Cloning an `Arc<str>` is an atomic
    /// refcount bump with NO heap allocation, where cloning a `String` would allocate a fresh
    /// buffer per op — one allocation per delivered message on the FLOW hot path. The engine still
    /// receives a plain `&str` (the `Arc<str>` derefs), so its `BTreeMap<String, _>` lookup is
    /// unchanged. Empty (`Arc::default()`) selects the default group, exactly as the empty `String`
    /// did.
    subscription: GroupName,
    /// The per-CONSUMER (per-connection) in-flight credit ceiling (#65), the NEGOTIATED value for this
    /// connection (#292). `None` until it is fixed; once set it never changes for the life of the
    /// connection. It is
    /// fixed at the FIRST of two points: at `Connect` time, to `min(client request, server cap)` when
    /// the client's `Connect` body requested a credit (the #292 negotiation); otherwise lazily on the
    /// first Flow, to the engine default ([`Engine::consumer_credit`]), exactly the pre-#292 behavior
    /// (so an old client that sends an empty `Connect` still gets the server default). The engine is the
    /// source of truth for the cap (a `serve` flag sets it once for every connection), and a session is
    /// created before it has an engine handle, so the default cannot be read at construction.
    credit_ceiling: Option<u32>,
    /// The per-CONSUMER (per-connection) in-flight BYTE budget (#275), the NEGOTIATED value for this
    /// connection (#292), fixed alongside `credit_ceiling` at `Connect` time (clamped to the server
    /// cap) or lazily on the first Flow (the engine default). `None` until fixed; once set it never
    /// changes. `0` means UNLIMITED (the byte budget is off, only the message credit binds).
    credit_ceiling_bytes: Option<u64>,
    /// The per-consumer message credit the client REQUESTED in its `Connect` body (#292), `None` if it
    /// requested nothing (an old client, or a deliberate defer-to-default). Held so the clamp against
    /// the server cap can be applied LAZILY on the first Flow if the engine could not be read at
    /// `Connect` time (a transiently unavailable actor): `credit_ceiling` is normally fixed at Connect,
    /// but if that read fails this request is honored the next time the ceiling is computed. Never an
    /// unbounded value (the wire has no `request(MAX)`).
    requested_credit: Option<u32>,
    /// The per-consumer byte budget the client requested in its `Connect` body (#292), the byte-side
    /// companion to `requested_credit`. Same lazy-clamp fallback.
    requested_credit_bytes: Option<u64>,
    /// The per-consumer AUTO-TUNING credit window (#552): the message-count flow-control window that
    /// GROWS from the historical floor (64) toward the negotiated `credit_ceiling` as this consumer
    /// keeps draining, and BACKS OFF under backpressure (a would-block at a near-full in-flight set, or
    /// a nack). It reuses the egress [`ironbus_core::backpressure::CreditAutotuner`] (AIMD) so a
    /// fast/loopback consumer fills the pipe instead of being pinned at 64/RTT (the #464/#532 floor),
    /// while the byte budget (`credit_ceiling_bytes`) stays the FIRM RAM bound the count grows UNDER.
    ///
    /// `None` until the first Flow/Fetch fixes it (it needs the negotiated `credit_ceiling`, which is
    /// the auto-tune's ceiling); once set its CEILING never changes for the life of the connection,
    /// though its current window moves with keep-up / back-off. A consumer whose negotiated ceiling is
    /// at or below the floor never grows past its own cap (so an explicit small `--consumer-credit` is
    /// byte-for-byte the historical fixed window). At-least-once is untouched: the window only paces how
    /// many records may be in flight, never which are leased / acked / redelivered.
    credit_autotune: Option<ironbus_core::backpressure::CreditAutotuner>,
    /// Who this connection is for the engine. No other connection has the same id.
    ///
    /// The engine notes for each message which connection has got it. Only this one can settle the message (#175), and
    /// it takes one of its places (#65). In a `key_shared` group, the id also decides which keys go to it (#64).
    member_id: ConnectionId,
    /// Whether this connection has subscribed to the group that it reads ([`Engine::subscribe`]). Before that, it reads its
    /// default group, and the engine does not know it.
    is_subscribed: bool,
    /// Whether this consumer negotiated the consumer-visible `GapMarker` frame (#346): set at
    /// `Connect` time when the client advertised [`ironbus_proto::message::CONNECT_FLAG_WANTS_GAP_MARKER`].
    /// When `true`, a skipped span is surfaced as a `GapMarker` (tag 21, the richer `[from, to)` +
    /// `bytes_skipped` + reason marker); when `false` (an old client, or one that opted out) the
    /// SAME gap is surfaced as the legacy `Truncated` advisory (tag 18), so the two NEVER
    /// double-signal and an old consumer that would error on an unknown frame is never sent the new
    /// tag. Default `false` (backward-compatible).
    gap_marker_enabled: bool,
    /// Whether this connection negotiated the streaming consume tier (Tier-S, #543, V2-M1): set at
    /// `Connect` time when the client advertised
    /// [`ironbus_proto::message::CONNECT_FLAG_UNDERSTANDS_STREAMING`]. When `true`, the connection may be
    /// served Tier-S — including honoring a Tier-S `default_tier` so an unmarked SUB streams. When
    /// `false` (an old client, or one that opts out) the connection is ALWAYS Tier-W and any Tier-S
    /// default is ignored, so a pre-streaming client is never moved onto a tier it cannot follow.
    /// Default `false` (backward-compatible).
    streaming_enabled: bool,
    /// This connection's negotiated DEFAULT consume tier (#543, V2-M1): the tier a SUBSCRIPTION adopts
    /// when it does not explicitly pick one. Fixed at `Connect` time from the client's `default_tier`
    /// request, folded via [`ironbus_proto::message::ConsumeTier::from_u8`], and gated by
    /// `streaming_enabled` — a Tier-S default is only honored when the capability bit was also set, so it
    /// is forced back to [`ConsumeTier::Work`] otherwise. [`ConsumeTier::Work`] by default (an old
    /// client, or no request), so an unmarked SUB stays on the work-queue tier exactly as before. An
    /// explicit per-subscription tier selection (#544) still overrides this default.
    default_tier: ConsumeTier,
    /// Whether this connection negotiated the raw-framed `DeliverBatch` frame (tag 26, #541, M1-I5): set
    /// at `Connect` time when the client advertised
    /// [`ironbus_proto::message::CONNECT_FLAG_UNDERSTANDS_DELIVER_BATCH`]. When `true`, the server MAY ship
    /// a contiguous Tier-S run as ONE `DeliverBatch` (the records' on-disk frame bytes, decoded
    /// client-side) instead of N per-record `Deliver` frames. When `false` (an old client, or one that
    /// opts out) the server ALWAYS sends per-record `Deliver` frames — byte-for-byte today's behavior —
    /// and never sends the new tag, so a pre-batch client is never sent a frame it cannot decode. Default
    /// `false` (backward-compatible).
    deliver_batch_enabled: bool,
    /// Whether this connection negotiated the stream-ADDRESSED wire verbs (#588, M2-I10): set at
    /// `Connect` time when the client advertised
    /// [`ironbus_proto::message::CONNECT_FLAG_UNDERSTANDS_STREAMS`]. When `true`, the connection may
    /// declare / publish-to / subscribe-to a NAMED stream by id (`StreamDeclare` / `StreamInfo` /
    /// `PubTo` / `SubTo`, tags 28-31), each routed to the engine's id-routed entry points (#676/#679);
    /// the server confirms it in `Info` ([`ironbus_proto::message::INFO_FLAG_STREAMS`]). When `false`
    /// (an old client, or one that opts out) those verbs are REFUSED with a typed `Err` and the
    /// connection uses ONLY the default-stream verbs (`Pub`/`Sub`/`Flow`/`Fetch`), which target the
    /// default stream `""` — byte-for-byte today's behavior. Default `false` (backward-compatible).
    streams_enabled: bool,
    /// Whether this consumer negotiated COMPRESSED delivery (#1066): set at `Connect` time when the
    /// client advertised [`ironbus_proto::message::CONNECT_FLAG2_COMPRESSED_DELIVERY`]. When `true`, a
    /// stored-COMPRESSED record (a `--compression` broker's `descriptor + codec-stream` payload with the
    /// `COMPRESSED` record flag) is delivered VERBATIM — the codec bytes and the flag pass through, the
    /// broker's zero-CPU passthrough, which a #430+ client decodes. When `false` (an old client, one that
    /// opts out, or the empty `Connect` body) a stored-COMPRESSED record is DECOMPRESSED before delivery
    /// and the `COMPRESSED` bit is cleared, so a pre-#430 consumer that would mis-decode the descriptor
    /// bytes receives the plain produced payload instead — the ONE silent-wrong-data path is closed.
    /// UNCOMPRESSED records are unaffected either way (identity passthrough). Default `false`
    /// (backward-compatible): the safe choice for an unmarked consumer even on a `--compression lz4`
    /// broker.
    compressed_delivery_enabled: bool,
    /// Whether this connection negotiated per-subject FILTERED consume (#594, V2-M2): set at `Connect`
    /// time when the client advertised [`ironbus_proto::message::CONNECT_FLAG2_WANTS_SUBJECT_FILTER`].
    /// When `true`, a `SubSubject` with `filter_mode = 1` is honored (the subject pattern is bound as
    /// the work-group's filter). When `false` (an old client, one that opts out, or the empty `Connect`
    /// body) the server FAIL-CLOSED rejects a filtered `SubSubject` with a typed error — an old client
    /// can never be silently placed in filtered mode and shown a subset of the stream. Default `false`.
    subject_filter_enabled: bool,
    /// Whether this connection negotiated EPHEMERAL consumer groups (#771, V2-M1): set at `Connect`
    /// time when the client advertised
    /// [`ironbus_proto::message::CONNECT_FLAG2_WANTS_EPHEMERAL_GROUPS`], and echoed back via the
    /// `Info` `flags2` confirmation ([`ironbus_proto::message::INFO_FLAG2_EPHEMERAL_GROUPS`]). When
    /// `true`, a `SubTo` carrying the ephemeral subscribe flag is honored (the bound group keeps no
    /// durable state and is reaped on last-subscriber departure). When `false` (an old client, one
    /// that opts out, or the empty `Connect` body) the server FAIL-CLOSED rejects an ephemeral
    /// `SubTo` with a typed error — a subscription is never silently made ephemeral. Default `false`.
    ephemeral_enabled: bool,
    /// Whether this connection's CURRENT registered subscription is an EPHEMERAL one (#771): set by
    /// a successful ephemeral `SubTo`, cleared on any rebind/unsub. It exists so the repeated-
    /// `Connect` re-negotiation (which resets the stream binding) can deregister an ephemeral
    /// subscription FIRST — otherwise the reset would orphan the engine-side membership and the
    /// group would never reap (the disconnect cleanup routes by the CURRENT stream binding).
    ephemeral_subscription: bool,
    /// The NAMED stream this connection's consume path is bound to (#588, M2-I10), `""` (the default
    /// stream) until a `SubTo` binds a named one. A `SubTo` sets BOTH this and `subscription` (the
    /// work-group within the stream); a plain `Sub`/`Unsub` resets it to the default stream, which an OLD
    /// client (which never sends `SubTo`) always consumes. Held as `Arc<str>` (#487) so handing the name to
    /// the engine job by value across the actor channel is a refcount bump, not an allocation, exactly like
    /// `subscription`.
    stream: GroupName,
    /// What this connection reads of its stream: one of its partitions (#693), all of its priority levels (#553), or
    /// everything, if the stream has neither.
    part: StreamPart,
    /// Whether this connection has EVER published a Level-2 (server+client-ack) produce (#497): set
    /// when an L2 publish is registered for confirmation, and NEVER cleared. It is the gate that keeps
    /// the per-pass `ProduceConfirm` drain off the actor for a connection that never opted into Level 2
    /// — CRITICALLY a ping-only or pure-consumer connection, which must answer a `Ping` WITHOUT touching
    /// the actor so a stalled produce fsync on another connection cannot head-of-line-block it (#177,
    /// invariant 4). Only a connection that actually produced an L2 publish ever routes the confirm
    /// drain through the actor, and such a connection opted into the L2 protocol (its
    /// `produce_confirmed` already tolerates the wait), so the head-of-line property holds for every
    /// connection that did not. `false` by default, so an L0/L1-only connection is byte-for-byte
    /// unchanged.
    produced_l2: bool,
    /// A Level-2 confirm that is ready while the cluster still WITHHOLDS the ack of its produce (#719). It
    /// can only be one, because a produce is registered for its confirm when it is at the front of
    /// `parked`, and only the front waits for the replicas.
    early_confirm: Option<ReadyConfirm>,
    /// The transaction-LISTENER group this connection registered (#640 part 2, via `TxnListen`), or
    /// `None` if it never registered one. When `Some`, the connection has opted into back-checking: it
    /// drives the periodic back-check scan and drains any `TxnCheck`s the broker routed to it on its own
    /// pass — exactly the `produced_l2` discipline, so a connection that never registers a listener
    /// never touches the back-check path and is byte-for-byte unchanged (a ping-only/consumer connection
    /// answers a `Ping` without the scan). It is ALSO the group every `TxnPrepare` on this connection
    /// records as the half message's back-check owner, so the broker can route a `TxnCheck` to this
    /// producer's listener even after a reconnect. `None` by default.
    txn_listener_group: Option<Vec<u8>>,
    /// The per-connection, generation-guarded subject-resolve cache (#585, M2-I9): caches a literal
    /// subject's single-home resolution (the bound [`StreamId`]) so a hot publisher to the same subject
    /// routes in O(1) — a hash lookup, no trie walk — after the first publish. It is consulted INSIDE
    /// the actor job (where the engine's wait-free routing snapshot lives) and moved back out, so the
    /// cache state stays per-connection while the resolve runs against the shared, lock-free trie. A
    /// bind change advances the snapshot generation; this cache's generation-guard drops its stale
    /// answer on the next resolve (one O(1) compare — no global flush, the beat over NATS's per-change
    /// Sublist-cache flush). EMPTY until this connection publishes/subscribes BY SUBJECT, so a
    /// connection that never uses subject addressing costs nothing here. Bounded (LRU), so a firehose of
    /// distinct subjects can never grow it without bound.
    subject_cache: ResolveCache<StreamId>,
    /// The connection-scoped AUTHORIZATION authority pinned at `Connect` time (#631, V2-M7): the
    /// resolved identity's scope set, bound to the connection for its entire lifetime. A verb is
    /// authorized against THIS set, never against anything the client asserts in a later frame, so a
    /// client cannot escalate by re-sending a scope. On a broker with NO auth configured (the
    /// zero-config loopback-dev mode), the scope gate is BYPASSED entirely (see `authenticated`), so
    /// the empty default here is never consulted and the dev experience is byte-for-byte unchanged.
    /// On an auth-required broker it is the empty set until a successful `Connect` pins the identity's
    /// scopes; a verb attempted before that (or after a failed auth) is an Authorization Violation.
    scopes: crate::auth::ScopeSet,
    /// Whether THIS connection has completed a successful authenticating `Connect` (#631). Distinct
    /// from `connected` (which means "the Connect handshake ran"): on an auth-required broker a
    /// `connected` connection is only `authenticated` after the credential verified, and a verb is
    /// gated on `authenticated && scopes.has(required)`. On a no-auth broker the gate is bypassed
    /// (the broker has no identities, so there is nothing to authenticate against). Default `false`.
    authenticated: bool,
    /// The broker's connection-scoped auth table (#631), shared immutably across connections via
    /// `Arc` (a clone is a refcount bump, no per-connection deep copy of the identity table). `None`
    /// is the zero-config loopback-dev broker: no identities, the scope gate is bypassed, and the
    /// dev experience is byte-for-byte unchanged. `Some(_)` is an auth-required broker: the `Connect`
    /// handshake must authenticate and every scope-gated verb is checked against `scopes`.
    auth_config: Option<std::sync::Arc<crate::auth::AuthConfig>>,
    /// The verified mTLS peer certificate's resolved SAN identity (#631), if the connection presented
    /// one at the TLS layer. `None` until the TLS handshake (the FLAGGED follow-up) extracts and
    /// verifies a client certificate; consulted ONLY by the mTLS mechanism at `Connect`. In this PR it
    /// is always `None`, so an mTLS-mechanism connect fails closed (no verified cert) until TLS lands —
    /// the safe behavior, never a default-scope grant.
    peer_san: Option<String>,
    /// This connection's TENANT (account), pinned at a successful `Connect` from the AUTHENTICATED
    /// identity (#765, V2-M7). `None` is the single-tenant default: no name prefixing, byte-for-byte
    /// the pre-tenant broker. `Some(_)` binds every client-supplied resource name under `<tenant>/…`
    /// (streams/groups) or `<tenant>.…` (subjects) at the session→engine boundary, so a connection is
    /// STRUCTURALLY unable to name another tenant's resource. Derived ONLY from the credential (via
    /// [`crate::auth::AuthOutcome`]) — never from anything the client asserts — so it is non-spoofable.
    tenant: Option<crate::tenant::TenantId>,
    /// The broker's shared per-tenant quota registry (#765), if configured. `None` disables the
    /// connection ceiling (isolation via `tenant` above is independent of it). Consulted at `Connect` to
    /// fail-closed a tenant that hit it. The other ceilings are the engine's business
    /// ([`Engine::set_tenant_quotas`]). A cheap `Arc` clone.
    tenants: Option<std::sync::Arc<crate::tenant::TenantRegistry>>,
    /// The RAII connection reservation (#765): held for the connection's lifetime so the tenant's
    /// fleet-wide concurrent-connection count is decremented on drop (connection close). `None` on a
    /// single-tenant / no-registry connection.
    conn_guard: Option<crate::tenant::ConnGuard>,
    /// The broker's cross-tenant sharing (import/export) registry (#1163, multi-tenant phase-2), if
    /// configured. `None` (the default, and every single-tenant broker) means EVERY resource name
    /// resolves in the caller's OWN tenant — byte-for-byte the phase-1 isolated broker. When `Some(_)`,
    /// each subscribe/publish seam first consults it: a name that matches one of this tenant's import
    /// aliases resolves (ONLY with a matching export) to the EXPORTER's prefixed resource, and any name
    /// that is not an alias stays in this tenant's own namespace. This is the ONE controlled path
    /// across the otherwise-absolute tenant boundary. A cheap `Arc` clone, shared across connections.
    sharing: Option<std::sync::Arc<crate::tenant::SharingRegistry>>,
    /// The shared connection-signal ("connz") metric (#572), if the server wired one in. `None` for a
    /// session that does not report connz (every test, and a `serve` overload built with the legacy
    /// un-scraped metric). When `Some(_)`, the session records the AUTHED-FLIP (a successful `Connect`
    /// handshake) on it; accept/close/refuse are recorded by the accept loop / slot guard, not here. A
    /// cheap `Arc`-clone reference, never per-connection deep state.
    connz: Option<std::sync::Arc<crate::connz::ConnectionMetrics>>,
    /// The pre-auth `DoS` guard (#633) and this connection's source IP, if the server wired one in.
    /// `None` when no `DoS` defense is configured (the byte-identical historical path — no failed-auth
    /// lockout bookkeeping, no `rejected_total{reason="auth_failed"}`). When `Some((guard, ip))`, the
    /// `Connect` handshake reports its auth OUTCOME to the guard: a failure feeds the per-IP lockout
    /// (and bumps the auth-failed counter), a success clears the IP's failed window. The IP is the
    /// only per-connection datum here; it is NEVER a metric label (the guard keeps it internal), so the
    /// metric surface stays low-cardinality.
    preauth: Option<(
        std::sync::Arc<crate::preauth::PreAuthGuard>,
        std::net::IpAddr,
    )>,
    /// The structured security audit-event emitter (#635, V2-M7). The connect-time auth OUTCOME
    /// (success/failure) and every per-verb SCOPE DENIAL are emitted through it, carrying the identity
    /// NAME (never a credential). `None` is the default for a session that does not audit (every test
    /// that does not assert on the stream, and a serve built with no audit sink); when present it is a
    /// cheap `Arc`-clone of the broker's single emitter, shared across connections so the sequence is
    /// one monotonic space. A `None` emitter, or an emitter over the `Null` sink, is the zero-cost path.
    audit: Option<crate::audit::AuditEmitter>,
    /// The resolved identity NAME pinned at a successful `Connect` (#635), used as the audit subject for
    /// a later scope denial. Empty until authenticated; never a credential. Only meaningful on an
    /// auth-required broker (a no-auth broker never authenticates and never denies a scope).
    identity_name: String,
    /// The half-open (accepted-but-not-yet-authenticated) slot (#633, #880): held from accept until the
    /// `Connect` handshake RESOLVES, then dropped here (decrementing the global half-open count) so the
    /// `--max-preauth-connections` cap measures connections still mid-handshake, NOT authenticated
    /// long-lived ones. `None` when no half-open cap is wired, or once the handshake has resolved. A
    /// slowloris that never sends a well-formed `Connect` keeps it until the connection times out.
    half_open_slot: Option<crate::preauth::HalfOpenSlot>,
    /// How long the answer to a `Flow` or a `Fetch` can wait if there are no messages, in milliseconds
    /// ([`crate::engine::EngineConfig::consume_longpoll_ms`]). With 0, it does not wait. See [`Session::deliver`].
    consume_longpoll_ms: u64,
    /// Whether this connection may use the Linux `sendfile(2)` zero-copy Tier-S delivery path (#1034 /
    /// #658): set once at connection setup to a plaintext wire on a Linux build with the operator's
    /// zero-copy toggle on. When `false` (a TLS wire, a non-Linux build, or the operator kill-switch) the
    /// session emits NO splice directives and every `DeliverBatch` is framed body-and-all into `out`, so
    /// the server writes it with today's exact `write_all(&out)`. Linux-only: the whole zero-copy wiring
    /// is gated on `target_os = "linux"`.
    #[cfg(target_os = "linux")]
    splice_enabled: bool,
    /// The ORDERED `sendfile(2)` splice directives this pass's `DeliverBatch` frames produced (#1034):
    /// each names where a batch header ends in `out` and the segment byte range whose body the server
    /// SPLICES there (the body is NOT in `out`). Appended to during `process` and DRAINED by the server
    /// writer immediately after (`take_splices`), so a directive never spans passes. Only ever non-empty
    /// when `splice_enabled`. Linux-only (a directive holds a raw fd).
    #[cfg(target_os = "linux")]
    pending_splices: Vec<SpliceDirective>,
}

/// #1163: the outcome of resolving a client resource name (stream or subject) through the cross-tenant
/// import/export layer at a subscribe/publish seam. The engine-ready name is already computed for the
/// two proceed-cases; the session applies it.
enum Resolved {
    /// The name is in the caller's OWN tenant — the own-scoped engine name (phase-1 behavior, and the
    /// single-tenant identity). The overwhelming common case.
    Local(String),
    /// An import alias resolved (with a matching export) to the EXPORTER's resource: the owning
    /// tenant plus the exporter-scoped engine name.
    Cross {
        /// The exporter (owner of the resolved resource).
        owner: crate::tenant::TenantId,
        /// The exporter-scoped engine name, ready for the engine.
        name: String,
    },
    /// The name matched an import alias but NO export authorizes it in this direction — a typed
    /// reject. The caller replies `ERR_IMPORT_NOT_GRANTED` and never touches the exporter's data.
    Denied,
}

impl Session {
    /// A new, not-yet-handshaked session.
    #[must_use]
    pub fn new() -> Session {
        Session::default()
    }

    /// A new session with a given id for the engine. No other session may have the same one: the engine goes by it to
    /// decide who can settle a message (#175), and which keys go to whom (#64).
    #[must_use]
    pub fn with_member_id(member_id: MemberId) -> Session {
        Session {
            member_id: ConnectionId(member_id),
            ..Session::default()
        }
    }

    /// A new session bound to an AUTH-REQUIRED broker (#631, V2-M7): the explicit member identity plus
    /// the shared (immutable, `Arc`-clone) auth table and the verified mTLS peer SAN identity (if the
    /// TLS layer presented one — `None` until the FLAGGED TLS handshake lands). On a session built this
    /// way the `Connect` handshake MUST authenticate against the table and every scope-gated verb is
    /// checked against the pinned scope set. A no-auth (loopback-dev) connection uses
    /// [`Session::with_member_id`] instead and is byte-for-byte unchanged.
    #[must_use]
    pub fn with_member_id_and_auth(
        member_id: MemberId,
        auth_config: std::sync::Arc<crate::auth::AuthConfig>,
        peer_san: Option<String>,
    ) -> Session {
        // Pick up the per-tenant quota registry (#765) and the cross-tenant sharing registry (#1163)
        // from the same auth config, so the whole existing accept path wires tenancy for free (no
        // serve-signature change).
        let tenants = auth_config.tenants();
        let sharing = auth_config.sharing();
        Session {
            member_id: ConnectionId(member_id),
            auth_config: Some(auth_config),
            peer_san,
            tenants,
            sharing,
            ..Session::default()
        }
    }

    /// Attaches the shared connz metric (#572) to this session so a successful `Connect` handshake
    /// records the AUTHED-FLIP on it. A builder-style setter (rather than a new constructor) so every
    /// existing `Session::new` / `with_member_id` / `with_member_id_and_auth` call site is unchanged
    /// and only the server's live accept path opts in. Takes a cheap `Arc` clone.
    #[must_use]
    pub fn with_connz(mut self, connz: std::sync::Arc<crate::connz::ConnectionMetrics>) -> Session {
        self.connz = Some(connz);
        self
    }

    /// SERVER-APPLIES this connection's pinned tenant to a client-supplied STREAM id (#765). A
    /// single-tenant connection (`tenant` is `None`) returns the name unchanged (`Cow::Borrowed`), so
    /// the on-disk/wire image is byte-for-byte the pre-tenant broker; a multi-tenant connection nests
    /// the name under its tenant (`Cow::Owned`). Applied at every session→engine seam where a client
    /// stream id enters, so the engine only ever sees an already-tenant-scoped name.
    fn tenant_stream<'a>(&self, client_name: &'a str) -> std::borrow::Cow<'a, str> {
        match &self.tenant {
            None => std::borrow::Cow::Borrowed(client_name),
            Some(t) => std::borrow::Cow::Owned(t.scope_stream(client_name)),
        }
    }

    /// SERVER-APPLIES this connection's pinned tenant to a client-supplied SUBJECT or bind pattern
    /// (#765), as an implicit leading token. Single-tenant is byte-identical (`Cow::Borrowed`).
    fn tenant_subject<'a>(&self, client_subject: &'a str) -> std::borrow::Cow<'a, str> {
        match &self.tenant {
            None => std::borrow::Cow::Borrowed(client_subject),
            Some(t) => std::borrow::Cow::Owned(t.scope_subject(client_subject)),
        }
    }

    /// SERVER-APPLIES this connection's pinned tenant to a client-supplied GROUP name for the one
    /// group-only routing seam (the transaction back-check listener group, #765). Every other group
    /// is already isolated by its paired (scoped) stream, so this is used only there.
    fn tenant_group(&self, client_group: &[u8]) -> Vec<u8> {
        match &self.tenant {
            None => client_group.to_vec(),
            Some(t) => t
                .scope_group(&String::from_utf8_lossy(client_group))
                .into_bytes(),
        }
    }

    /// SERVER-APPLIES this connection's pinned tenant to a client-chosen TRANSACTION id (#765). The
    /// `txn_id` is an opaque, client-controlled key into a GLOBAL keyspace (the engine's txn-owner map,
    /// the dedup prefix), so without scoping a tenant that learned another tenant's opaque id could
    /// commit / rollback / squat that transaction — a cross-tenant WRITE. Prefixing the id byte string
    /// with `<tenant>/` (the tenant token can never contain `/`) makes the keyspace injective per tenant
    /// and disjoint across tenants, so TxnPrepare/Commit/Rollback/CheckResult all resolve strictly
    /// within the caller's tenant. Single-tenant (`tenant` is `None`) returns the id unchanged.
    fn tenant_txn_id(&self, client_txn_id: &[u8]) -> Vec<u8> {
        match &self.tenant {
            None => client_txn_id.to_vec(),
            Some(t) => {
                let mut scoped = Vec::with_capacity(t.as_str().len() + 1 + client_txn_id.len());
                scoped.extend_from_slice(t.as_str().as_bytes());
                scoped.push(b'/');
                scoped.extend_from_slice(client_txn_id);
                scoped
            }
        }
    }

    /// The effective DEFAULT stream name for this connection: the empty string (`""`, the root log)
    /// for a single-tenant connection — byte-for-byte the historical default stream — or the tenant's
    /// own named stream (the bare tenant id) for a multi-tenant connection, so two tenants' "default"
    /// streams are distinct isolated logs. Used wherever the session binds/reset the default stream.
    fn default_stream(&self) -> String {
        match &self.tenant {
            None => String::new(),
            Some(t) => t.scope_stream(""),
        }
    }

    /// What an empty group name stands for on the default stream. The root log has a group without a name. A tenant's
    /// default stream is a named one, and a group there needs a name, so the tenant gets one that no client can ask
    /// for, because it has a `/`.
    fn default_group(&self) -> String {
        match &self.tenant {
            None => String::new(),
            Some(t) => t.scope_group(""),
        }
    }

    /// The group that a client means by `group` on its default stream.
    fn own_group(&self, group: &str) -> String {
        match group {
            "" => self.default_group(),
            group => group.to_string(),
        }
    }

    /// The group that a client means by `group` on the stream that this connection reads. In a stream of another tenant
    /// it is scoped, so that it is not a group of that tenant. An empty name stands for the [`Session::default_group`].
    fn group_here(&self, group: &str) -> String {
        match &self.tenant {
            Some(t) if group.is_empty() || !t.owns_stream(&self.stream) => t.scope_group(group),
            _ => group.to_string(),
        }
    }

    /// Takes this connection back to its default stream and the default group there, where it was before it
    /// subscribed to anything. Whoever calls this has left the subscription before.
    ///
    /// Everything that reads or confirms messages goes by `self.stream`, and the empty name is the root log. So this is
    /// the only place that may reset it.
    fn bind_default_stream(&mut self) {
        self.stream = GroupName::from(self.default_stream().as_str());
        self.subscription = GroupName::from(self.default_group().as_str());
        self.part = StreamPart::Whole;
        self.ephemeral_subscription = false;
    }

    /// #1163: resolves a client-supplied STREAM id through the cross-tenant import/export layer for
    /// the given access direction. Returns the engine-ready name (own-scoped OR the exporter's) plus,
    /// for a cross-tenant hit, the OWNING (exporter) tenant.
    /// When no sharing is configured (or the name is not an import alias) it is exactly
    /// [`Session::tenant_stream`] — byte-for-byte the phase-1 path.
    fn resolve_stream_for(&self, client_name: &str, access: crate::tenant::Access) -> Resolved {
        match (&self.tenant, &self.sharing) {
            (Some(t), Some(reg)) => match reg.resolve_stream(t, client_name, access) {
                crate::tenant::Resolution::Own => Resolved::Local(t.scope_stream(client_name)),
                crate::tenant::Resolution::Crossed { owner, scoped } => Resolved::Cross {
                    owner,
                    name: scoped,
                },
                crate::tenant::Resolution::Denied => Resolved::Denied,
            },
            _ => Resolved::Local(self.tenant_stream(client_name).into_owned()),
        }
    }

    /// #1163: resolves a client-supplied SUBJECT (a concrete subject for a publish, or a pattern for
    /// a subscribe) through the cross-tenant import/export layer. Own-namespace by default (exactly
    /// [`Session::tenant_subject`]); a cross-tenant hit yields the exporter-scoped subject + owner.
    fn resolve_subject_for(&self, client_subject: &str, access: crate::tenant::Access) -> Resolved {
        match (&self.tenant, &self.sharing) {
            (Some(t), Some(reg)) => match reg.resolve_subject(t, client_subject, access) {
                crate::tenant::Resolution::Own => Resolved::Local(t.scope_subject(client_subject)),
                crate::tenant::Resolution::Crossed { owner, scoped } => Resolved::Cross {
                    owner,
                    name: scoped,
                },
                crate::tenant::Resolution::Denied => Resolved::Denied,
            },
            _ => Resolved::Local(self.tenant_subject(client_subject).into_owned()),
        }
    }

    /// #1163: scopes a consumer-GROUP name under THIS connection's own tenant. Used ONLY on a
    /// cross-tenant SUBSCRIBE, so the importer's cursor on the exporter's shared stream is keyed by
    /// `(<exporter>/stream, <importer>/group)` and can NEVER collide with — or advance — the
    /// exporter's own consumer-group cursors on that stream. A single-tenant connection returns the
    /// group unchanged (it is never reached on the cross path).
    fn scope_group_under_self(&self, group: &str) -> String {
        match &self.tenant {
            Some(t) => t.scope_group(group),
            None => group.to_string(),
        }
    }

    /// Establishes a multi-tenant connection's tenant state at `Connect` (#765): the per-tenant
    /// CONNECTION ceiling and the tenant's own default stream. A no-op
    /// (returns `Ok(())`) for a single-tenant connection, so the pre-tenant path is byte-for-byte
    /// unchanged. Idempotent under a repeated `Connect`: the connection reservation is taken once
    /// (`conn_guard`) and the declare is idempotent.
    ///
    /// # Errors
    /// Replies the typed [`crate::codes::ErrorCode::ERR_TENANT_MAX_CONNECTIONS`] /
    /// `ERR_TENANT_MAX_STREAMS` and returns [`SessionError::AuthViolation`] (closing the connection)
    /// when the tenant is at its connection or (default-stream) stream ceiling; a fatal storage error
    /// while declaring the default stream ends the session as [`SessionError::EngineFatal`].
    fn establish_tenant<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let Some(tenant) = self.tenant.clone() else {
            return Ok(());
        };
        // The per-tenant CONNECTION ceiling, counted across the whole fleet (distinct from the
        // per-connection #633 cap). Taken exactly once per connection: a repeated `Connect` finds the
        // guard already held and does not re-charge.
        if self.conn_guard.is_none() {
            if let Some(reg) = self.tenants.clone() {
                let Some(guard) = reg.acquire_connection(&tenant) else {
                    let code = crate::codes::ErrorCode::ERR_TENANT_MAX_CONNECTIONS;
                    reply_err_coded(out, code.as_str(), "tenant connection quota exceeded");
                    return Err(SessionError::AuthViolation);
                };
                self.conn_guard = Some(guard);
            }
        }
        // Ensure the tenant's default stream exists (it counts against the stream ceiling) so a
        // consumer that subscribes BEFORE anyone produces still binds a real, isolated log.
        let name = tenant.scope_stream("");
        // #811 C2: a named stream's log is materialized on `shard_of(name)`, so declaring the tenant's
        // own default stream routes to that stream's shard — parity with declare-on-first-produce, which
        // already routes to `shard_of(stream)`. Byte-for-byte `with` at K = 1 (a named tenant → shard 0).
        let shard = crate::actor::shard_of(&name, engine.shard_count());
        match engine.with_on_shard(shard, move |e| e.declare_stream(&name))? {
            Ok(_) => {}
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                return Err(SessionError::EngineFatal(e));
            }
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                return Err(SessionError::AuthViolation);
            }
        }
        Ok(())
    }

    /// Lets the answer to a `Flow` or a `Fetch` wait up to this many milliseconds if there are no messages
    /// ([`crate::engine::EngineConfig::consume_longpoll_ms`]). Without this, it does not wait.
    #[must_use]
    pub fn with_consume_longpoll_ms(mut self, consume_longpoll_ms: u64) -> Session {
        self.consume_longpoll_ms = consume_longpoll_ms;
        self
    }

    /// Enables (or disables) the Linux `sendfile(2)` zero-copy Tier-S delivery path for THIS connection
    /// (#1034 / #658). The server sets it once at connection setup — a plaintext wire on a Linux build with
    /// the operator's zero-copy toggle on — so a TLS wire, a non-Linux build, or the operator kill-switch
    /// leaves it `false` and the connection serves every `DeliverBatch` through the unchanged userspace
    /// copy path. A builder-style setter (like [`with_connz`](Session::with_connz)) so
    /// every existing call site is unchanged. On a non-Linux build the zero-copy wiring does not exist, so
    /// this is a no-op that keeps the serve signature identical across targets.
    #[must_use]
    // On a non-Linux build the zero-copy field does not exist, so `self` is returned unmutated and the
    // `enabled` argument is inert — the receiver's `mut` and the parameter are then genuinely unused.
    #[cfg_attr(not(target_os = "linux"), allow(unused_mut, unused_variables))]
    pub fn with_splice_enabled(mut self, enabled: bool) -> Session {
        #[cfg(target_os = "linux")]
        {
            self.splice_enabled = enabled;
        }
        self
    }

    /// Drains this pass's ORDERED `sendfile(2)` splice directives (#1034) for the server writer to
    /// interleave the spliced bodies between the buffered `out` frames. Called ONCE by the server
    /// immediately after `process`, so a directive never spans passes; on a pass with no `DeliverBatch`
    /// splice it returns empty (the writer then does a plain `write_all`). Linux-only.
    #[cfg(target_os = "linux")]
    pub(crate) fn take_splices(&mut self) -> Vec<SpliceDirective> {
        std::mem::take(&mut self.pending_splices)
    }

    /// Attaches the pre-auth `DoS` guard (#633) and this connection's source IP so the `Connect`
    /// handshake reports its auth outcome to the guard's per-IP failed-auth lockout. A builder-style
    /// setter (like [`with_connz`](Session::with_connz)) so every existing call site is unchanged and
    /// only the server's live accept path opts in. Takes a cheap `Arc` clone. When never called the
    /// handshake runs the byte-identical historical path (no lockout bookkeeping).
    #[must_use]
    pub fn with_preauth(
        mut self,
        guard: std::sync::Arc<crate::preauth::PreAuthGuard>,
        peer_ip: std::net::IpAddr,
    ) -> Session {
        self.preauth = Some((guard, peer_ip));
        self
    }

    /// Hands the connection's half-open (#633) RAII slot to the session, so it is dropped when the
    /// `Connect` handshake RESOLVES (a well-formed `Connect`, success or failure) rather than at
    /// connection teardown — making the `--max-preauth-connections` cap measure connections still
    /// mid-handshake, NOT authenticated long-lived ones (#880). A builder-style setter (like
    /// [`with_preauth`](Session::with_preauth)) so only the server's live accept path opts in; an inert
    /// slot (no half-open cap configured) is a harmless no-op on drop.
    #[must_use]
    pub fn with_half_open_slot(mut self, slot: crate::preauth::HalfOpenSlot) -> Session {
        self.half_open_slot = Some(slot);
        self
    }

    /// Attaches the shared security audit-event emitter (#635, V2-M7) so the `Connect` handshake emits
    /// the auth OUTCOME (success/failure) and every scope-gated verb emits a SCOPE DENIAL through it,
    /// carrying the identity NAME (never a credential). A builder-style setter (like
    /// [`with_connz`](Session::with_connz) / [`with_preauth`](Session::with_preauth)) so every existing
    /// call site is unchanged and only the server's live accept path opts in. Takes a cheap `Clone` of
    /// the broker's single emitter (a shared sequence + sink). When never called the handshake/gate run
    /// the byte-for-byte historical path (no audit emission).
    #[must_use]
    pub fn with_audit(mut self, audit: crate::audit::AuditEmitter) -> Session {
        self.audit = Some(audit);
        self
    }

    /// The work-group this connection is subscribed to (`""` is the default group). Used to
    /// route the connection's durable cursor checkpoint to the right group (#60).
    #[must_use]
    pub fn subscription(&self) -> &str {
        &self.subscription
    }

    /// The NAMED stream this connection's consume path is bound to (`""` is the default stream, #588).
    /// Paired with [`Session::subscription`] it routes the connection's durable cursor checkpoint to
    /// the right `(stream, group)` (#681): a named-stream consumer's committed position is checkpointed
    /// to that stream's own `cursor-<hex(group)>.ckpt` and resumed after a restart, exactly like the
    /// default stream's.
    #[must_use]
    pub fn stream(&self) -> &str {
        &self.stream
    }

    /// Whether this connection ever published a Level-2 (server+client-ack) produce (#497). The
    /// connection-cleanup path consults it so only an L2 producer routes the confirm-registry cleanup
    /// through the actor; an L0/L1-only or pure-consumer connection skips it entirely.
    #[must_use]
    pub fn produced_l2(&self) -> bool {
        self.produced_l2
    }

    /// Whether this connection registered a transaction-state LISTENER (#640 part 2, via `TxnListen`).
    /// The per-pass back-check scan + `TxnCheck` drain are GATED on this, so a connection that never
    /// registers a listener never touches the back-check path (byte-for-byte unchanged). The
    /// connection-cleanup path also consults it so only a back-checking connection routes the listener
    /// cleanup through the actor.
    #[must_use]
    pub fn registered_txn_listener(&self) -> bool {
        self.txn_listener_group.is_some()
    }

    /// Processes the complete frames at the front of `input`, dispatching each to the engine (via
    /// the append actor `engine`) and appending response frames to `out`. Returns a [`Progress`]:
    /// the number of input bytes consumed, plus the `needed` hint, the minimum TOTAL input length
    /// before the next call can make progress on the partial trailing frame. A partial trailing frame
    /// is not consumed and should be retried once more bytes arrive. If `needed` is `0`, the answers of
    /// this pass are long, and should be sent before the next call goes on with the rest of `input`.
    ///
    /// # The `needed` hint (#176 O(n^2) re-decode fix)
    ///
    /// Without the hint a connection re-runs `process` over its whole input buffer on every read,
    /// so a client trickling a near-cap frame byte-by-byte forces a full re-decode per byte: O(n^2)
    /// in the frame size. The `needed` value is the frame parser's [`FrameDecode::Incomplete`]
    /// hint, the total length the trailing frame needs; the caller skips re-calling `process` until
    /// the buffer has at least that many bytes, so each frame is decoded at most a constant number
    /// of times regardless of how it is trickled.
    ///
    /// # The pipelined produce window (#450)
    ///
    /// Within one pass, `Pub` frames are SUBMITTED to the append actor without awaiting their
    /// outcomes (the pending ack is PARKED), so a client that pipelines N PUBs into one buffer puts
    /// all N produces in front of the actor before the first ack is awaited; the actor drains them
    /// as ONE batch and covers it with one group-commit fsync instead of N. The parked acks are
    /// released in FIFO submission order BEFORE any non-produce frame's reply, at the
    /// [`MAX_PARKED_PRODUCES`] safety cap, and at the end of the pass, so the wire reply order is
    /// exactly the frame order (the per-connection ordering contract) and every non-fire-and-forget
    /// `Pub` still gets exactly one reply frame. I2 is untouched: the actor releases no produce
    /// reply before the covering `commit_batch`, so a parked ack can never precede its fsync.
    ///
    /// # Errors
    /// Returns [`SessionError::BadFrame`] if a frame envelope is malformed (the caller must then
    /// close the connection, a length-prefixed stream cannot resync), [`SessionError::EngineFatal`]
    /// on an unrecoverable engine error, or [`SessionError::ActorGone`] if the append actor exited.
    pub fn process<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        input: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<Progress, SessionError> {
        let mut consumed = 0;
        let mut committed_progress = false;
        let began = out.len();
        // This connection's stable id (#64), captured up front (it is `Copy`) so the parked-window
        // drain can register a Level-2 produce's confirm (#497) against this producer without
        // re-borrowing `self` while `handle_pub`/`dispatch` hold it.
        let member_id = self.member_id.0;
        // Resume the PERSISTENT pipelined window (#450, #1045): the produces submitted to the actor but
        // not yet acked, carried over from prior passes. Taken into a LOCAL so `handle_pub`/`dispatch`
        // can borrow `&mut self` without the borrow checker also seeing the field borrowed; it is stored
        // back into `self.parked` before this method returns (both the normal-exit and error-exit
        // paths), so a produce parked in one pass survives into the next. That persistence is the seam
        // the connection loop overlaps the NEXT batch through — the pass no longer block-awaits the
        // window at its end, so batch N's fdatasync no longer starves batch N+1 on one connection.
        let mut parked = std::mem::take(&mut self.parked);
        // Start this pass with an empty splice-directive list (#1034): the server drains it right after
        // every pass, so it is normally already empty; clearing defensively drops any stale fd holder
        // (closing its fd) that a prior pass's writer somehow did not take, so a directive never leaks
        // across passes.
        #[cfg(target_os = "linux")]
        self.pending_splices.clear();
        let result = loop {
            if self.has_enough_to_send(began, out) {
                break Ok(Progress {
                    consumed,
                    needed: 0,
                    committed_progress,
                });
            }
            if let Some(answer) = self.unfinished.take() {
                match self.go_on(engine, answer, out) {
                    Ok(c) => committed_progress |= c,
                    Err(e) => break Err(e),
                }
                continue;
            }
            match decode_frame(&input[consumed..]).map_err(SessionError::BadFrame) {
                Err(e) => break Err(e),
                // The trailing frame is partial: report how many bytes it needs so the caller does
                // not re-decode until at least that many have arrived (the #176 fix). `needed` is
                // relative to the UNCONSUMED remainder (`&input[consumed..]`): the caller drains the
                // `consumed` prefix, after which the partial frame sits at the front of its buffer
                // and needs exactly `needed` bytes there, so the threshold the caller compares its
                // post-drain buffer length against is this `needed` directly.
                Ok(FrameDecode::Incomplete { needed }) => {
                    break Ok(Progress {
                        consumed,
                        needed,
                        committed_progress,
                    });
                }
                Ok(FrameDecode::Frame {
                    type_tag,
                    body,
                    consumed: n,
                }) => {
                    // A fatal engine error ends the session AFTER its Err response is
                    // queued (the caller flushes `out`, then closes).
                    if matches!(FrameType::from_u8(type_tag), Some(FrameType::Pub)) {
                        // The produce path parks its pending ack (the pipelined window, #450)
                        // instead of awaiting it inline, so the actor can group-commit the whole
                        // window under one fsync. A produce never advances a COMMITTED cursor, so
                        // `committed_progress` is untouched, exactly as before.
                        if let Err(e) = self.handle_pub(engine, body, &mut parked, out) {
                            break Err(e);
                        }
                        // The Level-0 safety cap (#11 fast path): a buffer packed with tiny QoS-0 PUB
                        // frames cannot accumulate the no-ack batch without bound. At the cap, flush the
                        // batch to the actor in one send and start a fresh one, so memory stays bounded.
                        if self.level0_pending.len() >= MAX_PARKED_PRODUCES {
                            if let Err(e) = self.flush_level0(engine) {
                                break Err(e);
                            }
                        }
                        // Release any acks that are already ready (front prefix, NON-BLOCKING, #1045),
                        // so a saturating producer's window stays small and its acks flow WITHIN the
                        // pass instead of piling up. This does NOT block on an un-fsync'd produce — that
                        // is the whole point: the pass keeps parsing/submitting the next frames while the
                        // actor group-commits the batch already in flight.
                        if let Err(e) = release_ready_prefix(engine, member_id, &mut parked, out) {
                            break Err(e);
                        }
                        // The MAX_PARKED memory backstop (#450, #1045): if acks lag arrivals and the
                        // window is STILL at the cap after releasing the ready prefix, block-drain the
                        // front until it is bounded again (produce backpressure). The rare pathological
                        // path — the actor is a full window of fsyncs behind — not the steady state.
                        if parked.len() >= MAX_PARKED_PRODUCES {
                            if let Err(e) = enforce_parked_cap(engine, member_id, &mut parked, out)
                            {
                                break Err(e);
                            }
                        }
                    } else {
                        // Any non-produce frame first releases the parked acks, so the reply order
                        // on the wire is exactly the frame order (FIFO per connection). The
                        // actor-side ordering is also preserved: the actor flushes its pending
                        // produce batch before running any job, so an ack/flow/sub still observes
                        // every prior produce durable. A Level-0 batch accumulated BEFORE this
                        // non-produce frame must reach the actor FIRST too (single total order), so
                        // flush it before the ack drain + dispatch.
                        if let Err(e) = self.flush_level0(engine) {
                            break Err(e);
                        }
                        if let Err(e) = drain_parked(engine, member_id, &mut parked, out) {
                            break Err(e);
                        }
                        match self.dispatch(engine, type_tag, body, out) {
                            Ok(c) => committed_progress |= c,
                            Err(e) => break Err(e),
                        }
                    }
                    consumed += n;
                }
            }
        };
        // End of the pass. Flush any trailing Level-0 batch to the actor (#11 fast path) so the
        // connection's last QoS-0 produces are submitted before the pass returns.
        //
        // Then handle the still-parked at-least-once window (#1045). This is the crux of closing the
        // single-connection ceiling: on a NORMAL exit the pass releases only the READY front prefix
        // (non-blocking) and PERSISTS the rest in `self.parked` for the next pass / the connection
        // loop's drain-one — it does NOT block-await the window, so one connection keeps reading and
        // submitting the next batch while the actor group-commits the current one. On a CLOSING exit (a
        // malformed frame / fatal engine error / auth violation broke the loop) the connection is going
        // away, so block-drain the WHOLE remaining window FIFO — those produces already reached the
        // actor and their acks belong on the wire before the close (the invariant), and the first error
        // still wins (a drain error after a loop error is the same fatal engine event, subsumed).
        let level0_flushed = self.flush_level0(engine);
        let drained = if result.is_err() {
            drain_parked(engine, member_id, &mut parked, out)
        } else {
            release_ready_prefix(engine, member_id, &mut parked, out)
        };
        // Drain any READY Level-2 `ProduceConfirm`s for THIS producer connection onto the wire (#497),
        // so a producer awaiting a confirm receives it on its next pass. A confirm becomes ready when a
        // consumer in the designated group acks the record (or it dead-letters / force-reaps / times
        // out). The client's `produce_confirmed` drives these passes (it interleaves Pings while it
        // waits), so a confirm is delivered without any out-of-band server push (the thread-per-
        // connection server only writes a connection's socket from that connection's own pass). A no-op
        // for a connection with no outstanding L2 confirms, so L0/L1 producers and consumers are
        // byte-for-byte unchanged. Drained even on an error exit: the confirms belong on the wire before
        // the connection closes, exactly like the parked acks above.
        //
        // GATED on `produced_l2`: a connection that has NEVER published a Level-2 produce never routes
        // the drain through the actor, so a ping-only or pure-consumer connection answers a `Ping`
        // WITHOUT touching the actor and a stalled produce fsync elsewhere cannot head-of-line-block it
        // (#177, invariant 4). A connection that DID produce L2 opted into the protocol and its
        // `produce_confirmed` tolerates the wait, so the head-of-line property holds for everyone else.
        //
        // The confirm for the one produce whose ack the cluster WITHHOLDS (#719) stays here: its producer
        // could not place it before it has the ack. In the middle of an answer, no client expects anything else.
        let is_in_answer = self.unfinished.is_some();
        if self.produced_l2 && !is_in_answer {
            let withheld = match parked.front().map(|p| &p.waits_for) {
                Some(WaitsFor::Replicas(offset)) => Some(*offset),
                _ => None,
            };
            drain_produce_confirms(engine, member_id, withheld, &mut self.early_confirm, out);
        }
        // Drive the back-check scan + drain any routed `TxnCheck`s for THIS producer connection (#640
        // part 2), so a producer that registered a transaction listener (and is interleaving Pings via
        // its `transact`/listener loop) (a) advances the periodic in-doubt-txn scan and (b) receives any
        // `TxnCheck` the broker routed to its group on its own pass — the only place the
        // thread-per-connection server may write this socket, exactly like the L2 confirm drain above.
        // GATED on `registered_txn_listener`: a connection that never registered a listener never runs
        // the scan or the drain, so a ping-only/consumer/non-transactional connection is byte-for-byte
        // unchanged (no actor round-trip for the scan). The scan itself is a no-op when there are no
        // in-doubt txns, so even a back-checking broker with nothing prepared pays ~nothing.
        if self.registered_txn_listener() && !is_in_answer {
            drive_back_check(engine, member_id, self.tenant.as_ref(), out);
        }
        // Persist the (possibly non-empty) pipelined window back onto the session (#1045), so produces
        // parked but not yet acked survive into the next pass. Empty after a closing exit (the block
        // drain above emptied it) or when every parked ack was already released; otherwise it carries
        // the not-yet-committed tail the connection loop will drain-one or the next pass will release.
        self.parked = parked;
        match result {
            Err(e) => Err(e),
            Ok(progress) => level0_flushed.and(drained).map(|()| progress),
        }
    }

    /// Whether this connection has at-least-once produces PARKED in its pipelined window (#1045) whose
    /// acks have not yet been released. The connection loop consults it to choose its read mode: with a
    /// non-empty window it reads NON-BLOCKING (so a would-block means "no new bytes right now", the cue
    /// to release an ack a bounded-window client is waiting on) and, when empty, reads BLOCKING (an idle
    /// connection sleeps on the socket rather than spinning).
    #[must_use]
    pub(crate) fn has_parked(&self) -> bool {
        !self.parked.is_empty()
    }

    /// BLOCK-awaits the FRONT parked produce's ack (its covering group-commit fsync), writes its reply,
    /// pops it (FIFO #917), then releases any further now-ready prefix (non-blocking) — so a whole
    /// group-committed batch's acks flush in one call. For an ack that waits for the replicas of a cluster
    /// (#719) it waits only a moment, and may return with nothing: that can take long, and the caller must
    /// notice when the client hangs up. The connection loop calls this when a
    /// non-blocking read WOULD BLOCK while the window is non-empty: the socket has no new bytes, so a
    /// client that pipelined W produces and is waiting on their acks is unblocked by releasing the front
    /// ack (it can then send more). This is what keeps a bounded-window producer from deadlocking under
    /// the non-blocking pass. Preserves #719/#497: the release goes through the SAME gated write +
    /// confirm registration as every other drain path ([`release_parked_outcome`]).
    ///
    /// # Errors
    /// [`SessionError::EngineFatal`]/[`SessionError::ActorGone`] if the front produce's outcome is fatal
    /// or the actor exited — the connection then closes cleanly.
    pub(crate) fn drain_one_parked_blocking<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let member_id = self.member_id.0;
        release_front(engine, member_id, &mut self.parked, Wait::Briefly, out)?;
        // The front's siblings in the same group-commit batch are almost certainly ready now (they
        // share the fsync we just waited on): release them without blocking, so the whole batch's acks
        // go out in one write.
        release_ready_prefix(engine, member_id, &mut self.parked, out)
    }

    /// BLOCK-drains EVERY remaining parked ack onto `out` in FIFO order (#1045): the connection is
    /// closing on a clean EOF, so the whole window's acks belong on the wire before the socket goes
    /// away. For the replicas of a cluster it waits at most [`QUORUM_ACK_LIMIT_CLOSED`]. A no-op on an
    /// empty window.
    ///
    /// # Errors
    /// [`SessionError::EngineFatal`]/[`SessionError::ActorGone`] if a remaining produce's outcome is
    /// fatal or the actor exited.
    pub(crate) fn flush_all_parked_blocking<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let member_id = self.member_id.0;
        let wait = Wait::UpTo(QUORUM_ACK_LIMIT_CLOSED);
        while release_front(engine, member_id, &mut self.parked, wait, out)? {}
        Ok(())
    }

    /// The number of produces currently parked in the pipelined window (#1045). Test-only: the overlap
    /// and cap tests assert the persistent window accumulates across passes and stays bounded.
    #[cfg(test)]
    pub(crate) fn parked_len(&self) -> usize {
        self.parked.len()
    }

    /// Whether the answers that begin at `began` in `out` are to be sent before anything is added to them
    /// ([`Portions::pass`]).
    fn has_enough_to_send(&self, began: usize, out: &[u8]) -> bool {
        #[cfg(target_os = "linux")]
        if !self.pending_splices.is_empty() {
            return true;
        }
        out.len().saturating_sub(began) >= self.portions.pass
    }

    /// Goes on with an answer. What it returns has the same meaning as with [`Session::dispatch`].
    fn go_on<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        answer: Answer,
        out: &mut Vec<u8>,
    ) -> Result<bool, SessionError> {
        match answer {
            Answer::Group(answer) => {
                self.answer_group(engine, answer, out)?;
                Ok(self.unfinished.is_none())
            }
            Answer::Stream(answer) => self.answer_stream(engine, answer, out).map(|()| false),
        }
    }

    /// Dispatches one decoded frame, returning whether it may have advanced a work-group's committed
    /// cursor (so the caller knows whether to run the interval checkpoint). A `Ping`/`Connect`/`Pub`
    /// returns `false`: a ping changes no cursor (and must not reach the actor's checkpoint path, so a
    /// stalled produce fsync cannot block it, #177); a produce advances the durable head but not a
    /// COMMITTED cursor. An `Ack`/`Flow`/`Unsub` returns `true` (an ack commits, a flow can commit
    /// past a dead-letter, an unsub may evict a caught-up group).
    #[allow(clippy::too_many_lines)] // one match arm per wire verb; splitting it would obscure the dispatch
    fn dispatch<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        type_tag: u8,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<bool, SessionError> {
        match FrameType::from_u8(type_tag) {
            // The handshake: parse any negotiated credit request, clamp it to the server cap, and
            // reply the advertised Info (#292). A repeated Connect re-negotiates idempotently. It is
            // infallible (the caps are read LOCALLY off the handle, no actor round-trip, #177), so it
            // returns `false` directly (no committed-cursor progress).
            Some(FrameType::Connect) => {
                // Auth (#631) rides the Connect handshake: a failed authentication writes the uniform
                // Authorization Violation and returns `Err(AuthViolation)` so the connection closes,
                // exactly as the auth contract requires. A successful (or no-auth) connect returns
                // `false` (no committed-cursor progress), byte-for-byte the historical path.
                self.handle_connect(engine, body, out)?;
                Ok(false)
            }
            Some(FrameType::Ping) => {
                reply(out, FrameType::Pong, &[]);
                Ok(false)
            }
            // The un-pipelined produce path for a DIRECT dispatch call (the `process` loop
            // intercepts Pub frames before dispatch so it can park them across the pass, #450): a
            // one-entry window, submitted and immediately drained, byte-identical replies.
            Some(FrameType::Pub) => {
                let member_id = self.member_id.0;
                let mut parked = VecDeque::new();
                self.handle_pub(engine, body, &mut parked, out)?;
                // This one-off Pub path submits and immediately drains, so flush any Level-0 it batched
                // right away (no cross-frame accumulation here) — keeping the pass-scoped batch empty for
                // the main loop and preserving the single total order.
                self.flush_level0(engine)?;
                drain_parked(engine, member_id, &mut parked, out).map(|()| false)
            }
            // The consume/ack vocabulary all requires the `subscribe` scope (#631): a connection
            // without `subscribe` is refused with the uniform Authorization Violation, BEFORE the verb
            // runs, with no implication from any other scope it might hold (admin does NOT grant it).
            Some(FrameType::Ack) => {
                self.require_scope(crate::auth::Scope::Subscribe, "Ack", out)?;
                self.handle_ack(engine, body, out).map(|()| true)
            }
            // A cumulative ack commits the broadcast cursor (when accepted), so it returns `true` to
            // run the interval checkpoint, exactly like a per-message Ack (#288).
            Some(FrameType::CumulativeAck) => {
                self.require_scope(crate::auth::Scope::Subscribe, "CumulativeAck", out)?;
                self.handle_cumulative_ack(engine, body, out).map(|()| true)
            }
            Some(FrameType::Flow) => {
                self.require_scope(crate::auth::Scope::Subscribe, "Flow", out)?;
                self.handle_flow(engine, body, out)?;
                Ok(self.unfinished.is_none())
            }
            // The batch-pull FETCH (#489): the amortized twin of Flow. It runs the SAME per-record poll
            // loop bounded by max_records/max_bytes/expires/no_wait, so it returns `true` to run the
            // interval checkpoint exactly like Flow (it commits cursor progress the same way).
            Some(FrameType::Fetch) => {
                self.require_scope(crate::auth::Scope::Subscribe, "Fetch", out)?;
                self.handle_fetch(engine, body, out)?;
                Ok(self.unfinished.is_none())
            }
            // The Tier-S STREAMING fetch (#544): a consumer-managed-offset contiguous read. It grants
            // NO lease and writes NO cursor, so it never commits progress and there is nothing for the
            // interval checkpoint to flush — it returns `false`. Durability is the separate periodic
            // StreamCommit below.
            Some(FrameType::StreamFetch) => {
                self.require_scope(crate::auth::Scope::Subscribe, "StreamFetch", out)?;
                self.handle_stream_fetch(engine, body, out).map(|()| false)
            }
            // The Tier-S periodic CUMULATIVE COMMIT (#544): advances the streaming group's committed
            // cursor (when accepted), so it returns `true` to run the interval checkpoint, exactly like
            // the broadcast CumulativeAck.
            Some(FrameType::StreamCommit) => {
                self.require_scope(crate::auth::Scope::Subscribe, "StreamCommit", out)?;
                self.handle_stream_commit(engine, body, out).map(|()| true)
            }
            Some(FrameType::Sub) => {
                self.require_scope(crate::auth::Scope::Subscribe, "Sub", out)?;
                self.handle_sub(engine, body, out).map(|()| false)
            }
            // The stream-addressed verbs (#588, M2-I10): each is GATED on the negotiated
            // `streams_enabled` capability (a client that did not advertise `understands_streams` gets
            // a typed `Err`, never the new behavior), then routes to the engine's id-routed entry
            // points (#676/#679). A StreamDeclare/StreamInfo changes no committed cursor (`false`); a
            // SubTo only binds the subscription (`false`, like Sub); a PubTo never advances a COMMITTED
            // cursor (`false`, like Pub).
            // Stream/subject MANAGEMENT verbs that create a stream or mutate the routing trie
            // (StreamDeclare, BindSubject) require the `admin` scope (#631: "anything that mutates
            // retention, identities, or consumer state"). StreamInfo is a read of a stream's existence
            // and durable head — stored operational state — so it requires `subscribe` (a consumer
            // read), not anonymous. None is reachable from `publish` alone.
            Some(FrameType::StreamDeclare) => {
                self.require_scope(crate::auth::Scope::Admin, "StreamDeclare", out)?;
                self.handle_stream_declare(engine, body, out)
                    .map(|()| false)
            }
            Some(FrameType::StreamInfo) => {
                self.require_scope(crate::auth::Scope::Subscribe, "StreamInfo", out)?;
                self.handle_stream_info(engine, body, out).map(|()| false)
            }
            // Stream-addressed produce/consume require the same scopes as their default-stream twins:
            // PubTo needs `publish`, SubTo needs `subscribe`.
            Some(FrameType::PubTo) => {
                self.require_scope(crate::auth::Scope::Publish, "PubTo", out)?;
                self.handle_pub_to(engine, body, out).map(|()| false)
            }
            Some(FrameType::SubTo) => {
                self.require_scope(crate::auth::Scope::Subscribe, "SubTo", out)?;
                self.handle_sub_to(engine, body, out).map(|()| false)
            }
            // The subject-addressed verbs (#585, M2-I9): also GATED on the negotiated `streams_enabled`
            // capability (subject routing is the subjects half of the same streams story). A BindSubject
            // registers a binding (changes no committed cursor, `false`); a SubSubject only binds the
            // subscription (`false`, like Sub/SubTo); a PubSubject never advances a COMMITTED cursor
            // (`false`, like Pub/PubTo). BindSubject mutates the routing trie -> `admin`; PubSubject
            // produces -> `publish`; SubSubject consumes -> `subscribe`.
            Some(FrameType::BindSubject) => {
                self.require_scope(crate::auth::Scope::Admin, "BindSubject", out)?;
                self.handle_bind_subject(engine, body, out).map(|()| false)
            }
            Some(FrameType::PubSubject) => {
                self.require_scope(crate::auth::Scope::Publish, "PubSubject", out)?;
                self.handle_pub_subject(engine, body, out).map(|()| false)
            }
            Some(FrameType::SubSubject) => {
                self.require_scope(crate::auth::Scope::Subscribe, "SubSubject", out)?;
                self.handle_sub_subject(engine, body, out).map(|()| false)
            }
            // Consumer PAUSE/RESUME (#771, V2-M1): PauseGroup mutates a work-group's delivery
            // gate — consumer state — so like the other consumer-state mutators it requires the
            // `admin` scope (#631: "anything that mutates retention, identities, or consumer
            // state"). It changes no committed cursor, so it returns `false` (no interval
            // checkpoint).
            Some(FrameType::PauseGroup) => {
                self.require_scope(crate::auth::Scope::Admin, "PauseGroup", out)?;
                self.handle_pause_group(engine, body, out).map(|()| false)
            }
            // The TRANSACTIONAL half-message verbs (#640, V2-M8): a producer-side 2PC. Prepare/commit/
            // rollback all PRODUCE (or resolve a produce), so they require the `publish` scope, exactly
            // like Pub/PubTo. None advances a COMMITTED CONSUMER cursor (a commit appends to the real
            // stream, which is a produce, not a consumer-cursor commit), so each returns `false` (no
            // interval checkpoint). They route through the single-writer engine via `engine.with`.
            Some(FrameType::TxnPrepare) => {
                self.require_scope(crate::auth::Scope::Publish, "TxnPrepare", out)?;
                self.handle_txn_prepare(engine, body, out).map(|()| false)
            }
            Some(FrameType::TxnCommit) => {
                self.require_scope(crate::auth::Scope::Publish, "TxnCommit", out)?;
                self.handle_txn_commit(engine, body, out).map(|()| false)
            }
            Some(FrameType::TxnRollback) => {
                self.require_scope(crate::auth::Scope::Publish, "TxnRollback", out)?;
                self.handle_txn_rollback(engine, body, out).map(|()| false)
            }
            // The BACK-CHECK verbs (#640 part 2): TxnListen registers this connection as the listener
            // for a group (so the broker can route a TxnCheck to it), and TxnCheckResult answers a
            // broker back-check (resolving an in-doubt half message through the part-1 path). Both are
            // producer-side, so they require the `publish` scope. Neither advances a committed consumer
            // cursor, so each returns `false`.
            Some(FrameType::TxnListen) => {
                self.require_scope(crate::auth::Scope::Publish, "TxnListen", out)?;
                self.handle_txn_listen(engine, body, out).map(|()| false)
            }
            Some(FrameType::TxnCheckResult) => {
                self.require_scope(crate::auth::Scope::Publish, "TxnCheckResult", out)?;
                self.handle_txn_check_result(engine, body, out)
                    .map(|()| false)
            }
            Some(FrameType::Unsub) => {
                self.require_scope(crate::auth::Scope::Subscribe, "Unsub", out)?;
                self.handle_unsub(engine, out).map(|()| true)
            }
            // The standalone Nack frame type (a client sends a nack as an Ack frame with the
            // Nack op, handled above), or a response-only verb (Info/Pong/Ok/Err/Deliver) a
            // client should not send.
            Some(_) => {
                reply_err(out, "verb not supported on this connection");
                Ok(false)
            }
            // An unknown tag is forward-compatible at the envelope level but has no handler.
            None => {
                reply_err(out, "unknown frame type");
                Ok(false)
            }
        }
    }

    /// Handles a `Connect` (#292): decodes the (possibly empty) handshake body, NEGOTIATES the
    /// per-consumer credit as `min(client request, server cap)` (or the server default when the client
    /// requested nothing), fixes it for this connection, and replies an `Info` advertising the
    /// negotiated value plus the server cap.
    ///
    /// Backward-compat both directions:
    /// - An OLD client sends an EMPTY `Connect` body, which decodes to an all-absent request, so the
    ///   negotiated credit is the server default (exactly the pre-#292 behavior).
    /// - The reply is always a versioned `Info` body; an OLD client ignores the body and is unaffected,
    ///   and an OLD server (no #292) replies an empty `Info`, which a new client tolerates by keeping
    ///   its local credit (handled client-side).
    ///
    /// A malformed (non-empty but unparseable) `Connect` body is a typed reject (`Err` reply), never a
    /// panic, and the connection stays open so the client can re-handshake.
    // One cohesive handshake sequence (authenticate -> negotiate each capability -> advertise):
    // every step reads the negotiation state the previous one wrote, so splitting it would scatter
    // the one place the connection's capabilities are established.
    #[allow(clippy::too_many_lines)]
    fn handle_connect<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let req = match decode_connect(body) {
            Ok(req) => req,
            // A non-empty but malformed Connect body: surface a typed error and keep the connection
            // open. The credit is not fixed, so a subsequent valid Connect/Flow still negotiates. The
            // handshake is NOT resolved, so the half-open slot is intentionally KEPT — the client is
            // still mid-handshake and a slowloris must not be able to free its slot with garbage.
            Err(e) => {
                reply_err(out, &e.to_string());
                return Ok(());
            }
        };
        // AUTHENTICATE FIRST (#631, V2-M7), before any negotiation or `connected` flip. On an
        // auth-required broker (an identity table is configured) the `Connect` MUST carry a valid
        // credential; the resolved identity's scope set is PINNED to the connection for its lifetime. On
        // a no-auth broker (`auth_config` is `None`, the zero-config loopback-dev path) this is a no-op
        // and the handshake is byte-for-byte unchanged. Every auth failure replies the ONE uniform
        // Authorization Violation and closes — no oracle, no anonymous fallback on a configured-auth
        // broker.
        if let Some(auth) = self.auth_config.clone() {
            // Resolve the presented credential to a pinned scope set, or fall through to the single
            // uniform Authorization Violation. EVERY failure path — no credential (no anonymous
            // fallback), a malformed/unknown-mechanism auth section, or a bad/unmatched credential —
            // collapses to the SAME outcome, so there is no oracle, and the close happens after the
            // one uniform Err. A well-formed, verified credential pins the identity's scopes.
            // Parse the credential ONCE (the same single parse as the historical path), then derive
            // BOTH the audit mechanism handle and the auth resolution from it — so the audit wiring adds
            // no second parse and the no-audit path is byte-for-byte unchanged. The mechanism for the
            // audit event (#635) is the SAFE handle (`bearer` / `password` / `mtls` / `unknown`), never
            // the credential; `unknown` covers a missing/malformed section.
            let parsed_cred = parse_connect_auth(body);
            let mechanism = match &parsed_cred {
                Ok(Some(cred)) => audit_mechanism(cred.mechanism),
                Ok(None) | Err(_) => crate::audit::Mechanism::Unknown,
            };
            let resolved = match &parsed_cred {
                Ok(Some(cred)) => auth.authenticate(cred, self.peer_san.as_deref()).ok(),
                // No credential, a malformed section, or an unknown mechanism: all "no resolution",
                // which becomes the uniform violation below.
                Ok(None) | Err(_) => None,
            };
            let Some((_identity, outcome)) = resolved else {
                // Report the FAILED auth to the pre-auth `DoS` guard (#633): it feeds the per-IP
                // failed-auth lockout and bumps `rejected_total{reason="auth_failed"}`. A no-op when no
                // `DoS` defense is wired (the byte-identical path). No credential is passed — only the IP
                // the guard already holds — so nothing secret crosses here.
                if let Some((guard, ip)) = self.preauth.as_ref() {
                    guard.on_auth_failure(*ip);
                }
                // Emit the FAILED authn outcome to the audit stream (#635): the mechanism and the
                // `<unknown>` subject (a failed lookup never echoes attacker-supplied bytes), never the
                // presented credential. The wire still sees only the uniform Authorization Violation.
                self.emit_audit(&crate::audit::AuditEvent::AuthOutcome {
                    identity: crate::audit::UNKNOWN_IDENTITY.to_string(),
                    mechanism,
                    outcome: crate::audit::Outcome::Failure,
                });
                // The handshake has RESOLVED (auth FAILED, AFTER the memory-hard Argon2id verify above):
                // release the half-open slot (#880). Dropping it only AFTER the verify keeps the #633
                // half-open cap as the documented GLOBAL backstop on concurrent unauthenticated verifies
                // (preauth.rs §2) — a distributed flood must not be able to run more concurrent verifies
                // than the cap by freeing the slot before the verify.
                self.half_open_slot = None;
                reply_auth_violation(out);
                return Err(SessionError::AuthViolation);
            };
            // Pin the identity's scopes (and the identity NAME, for a later scope-denial audit subject)
            // for the connection lifetime, then flip the auth flag. The NAME is a safe handle; no
            // credential is retained. This is an IRREFUTABLE `let`: `authenticate` returns `Err` on every
            // failure (handled by the `else` above), so an `Ok` outcome is by construction `Authenticated`.
            // Binding here — rather than an `if let` with the flag flipped outside — couples the flag to
            // the scope-pinning: `self.authenticated` can never be set without a resolved identity, and if
            // a non-success variant is ever added to `AuthOutcome` this destructure fails to compile rather
            // than silently leaving an authenticated-but-no-scope connection (#889).
            let crate::auth::AuthOutcome::Authenticated {
                identity,
                scopes,
                tenant,
            } = &outcome;
            // A connection keeps its tenant. What it has registered and what it counts for belong to that one.
            if self.authenticated && self.tenant != *tenant {
                self.emit_audit(&crate::audit::AuditEvent::AuthOutcome {
                    identity: identity.clone(),
                    mechanism,
                    outcome: crate::audit::Outcome::Failure,
                });
                reply_err(
                    out,
                    "a connection cannot change its tenant (open a new one)",
                );
                return Err(SessionError::AuthViolation);
            }
            self.scopes = *scopes;
            // Pin the TENANT (#765) from the SAME irrefutable authentication outcome as the scopes, so
            // a connection's tenant is fixed at auth from its credential and can never be re-asserted by
            // a later frame. `None` keeps the single-tenant (byte-identical) path.
            self.tenant.clone_from(tenant);
            self.identity_name.clone_from(identity);
            self.authenticated = true;
            // Emit the SUCCESSFUL authn outcome to the audit stream (#635): the resolved identity NAME,
            // the mechanism, success — never the credential. Emitted AFTER the scopes are pinned, so a
            // success event always reflects a fully-authenticated connection.
            self.emit_audit(&crate::audit::AuditEvent::AuthOutcome {
                identity: self.identity_name.clone(),
                mechanism,
                outcome: crate::audit::Outcome::Success,
            });
            // Report the SUCCESSFUL auth to the pre-auth `DoS` guard (#633): it clears this IP's
            // failed-auth window so an occasional fat-fingered password before a correct one never
            // accumulates toward a lockout. A no-op when no `DoS` defense is wired.
            if let Some((guard, ip)) = self.preauth.as_ref() {
                guard.on_auth_success(*ip);
            }
            // Record the AUTHED-FLIP on the shared connz metric (#572): a `Connect` handshake that
            // successfully resolved a credential. Recorded ONLY on the auth-required path (a no-auth
            // broker authenticates nothing, so its authenticated total is honestly 0), off the engine
            // lock, a single relaxed atomic. `None` (a session with no wired connz) is a no-op.
            if let Some(connz) = self.connz.as_ref() {
                connz.record_authenticated();
            }
        }
        // The handshake has RESOLVED (authenticated, or a no-auth broker with nothing to verify): release
        // the half-open slot (#880) so an authenticated long-lived connection no longer pins it. Done
        // AFTER the auth block (the memory-hard Argon2id verify), so the #633 half-open cap stays the
        // documented GLOBAL backstop on concurrent unauthenticated verifies; a slowloris that never
        // reaches here keeps its slot until the connection times out. An inert / `None` slot is a no-op,
        // and a repeated Connect re-runs this idempotently (the slot is already released).
        self.half_open_slot = None;
        self.connected = true;
        // After a `Connect`, a connection is on its default stream, which for a tenant is the tenant's own one. A
        // repeated `Connect` leaves what it was subscribed to, except for a durable subscription of that stream.
        if self.ephemeral_subscription || *self.stream != *self.default_stream() {
            self.leave_group(engine)?;
            self.bind_default_stream();
        }
        // Establish the connection's TENANT (#765): enforce the per-tenant CONNECTION ceiling
        // (fail-closed, counted across the whole fleet) and ensure the tenant's default stream exists.
        // A single-tenant connection (`tenant` is `None`) is a no-op: this
        // returns `Ok(())` immediately and the historical default-stream path is byte-for-byte
        // unchanged. On the connection ceiling this replies the typed rejection and closes.
        self.establish_tenant(engine, out)?;
        // Record the client's request (re-recorded on a repeated Connect, which re-negotiates
        // idempotently). It is also used by the lazy `credit_ceiling` fallback for a session that never
        // ran a Connect through this handler (some tests inject `connected` directly).
        self.requested_credit = req.requested_credit;
        self.requested_credit_bytes = req.requested_credit_bytes;
        // Negotiate the consumer-visible gap marker (#346): the server always SUPPORTS it, so the
        // capability is active exactly when this consumer advertised it understands the frame. A
        // gap-marker consumer receives `GapMarker` (tag 21) for a skipped span; one that did not
        // advertise keeps the legacy `Truncated` (tag 18), so an old client is never sent the new tag.
        self.gap_marker_enabled = req.wants_gap_marker;
        // Negotiate the streaming consume tier (#543, V2-M1): the server always SUPPORTS Tier-S, so the
        // capability is active exactly when this consumer advertised it understands streaming. The
        // negotiated connection DEFAULT tier is the client's requested `default_tier` (folded from the
        // raw byte), but ONLY when the capability is active — a Tier-S default from a client that did
        // NOT advertise the capability is ignored and the connection stays Tier-W, so a pre-streaming
        // client can never be moved onto a tier it cannot follow. With the capability clear the default
        // is forced to Tier-W (today's behavior, byte-for-byte).
        self.streaming_enabled = req.understands_streaming;
        self.default_tier = if self.streaming_enabled {
            req.default_tier
                .map(ConsumeTier::from_u8)
                .unwrap_or_default()
        } else {
            ConsumeTier::Work
        };
        // Negotiate the raw-framed DeliverBatch frame (#541, M1-I5): the server always SUPPORTS it, so
        // the capability is active exactly when this consumer advertised it understands the frame. A
        // batch-capable consumer may receive a contiguous Tier-S run as ONE `DeliverBatch` (tag 26); one
        // that did not advertise keeps receiving per-record `Deliver` frames and is never sent the new
        // tag, so an old client that cannot decode the on-disk record layout is never broken.
        self.deliver_batch_enabled = req.understands_deliver_batch;
        // Negotiate the stream-ADDRESSED wire verbs (#588, M2-I10): the server always SUPPORTS named
        // streams, so the capability is active exactly when this client advertised it understands the
        // verbs. A streams-capable client may declare / publish-to / subscribe-to a NAMED stream; one
        // that did not advertise is REFUSED those verbs (a typed `Err`) and is never sent a streams
        // reply it did not ask for, so an old client uses only the default-stream verbs unchanged.
        self.streams_enabled = req.understands_streams;
        // Negotiate COMPRESSED delivery (#1066): the capability is active exactly when this consumer
        // advertised it can DECODE a compression-codec-encoded delivery. A capable consumer receives a
        // stored-COMPRESSED record VERBATIM (the codec bytes + `COMPRESSED` flag, the broker's zero-CPU
        // passthrough); one that did NOT advertise (an old client, or the empty `Connect`) has a
        // stored-COMPRESSED record DECOMPRESSED before delivery with the `COMPRESSED` bit cleared, so a
        // pre-#430 consumer that would mis-decode the descriptor bytes never receives them — even on a
        // `--compression lz4` broker. This is the silent-corruption fix: the safe default is uncompressed.
        self.compressed_delivery_enabled = req.understands_compressed_delivery;
        // The per-subject filtered-consume capability (#594): only a client that advertised this may
        // send a filtered `SubSubject`; otherwise a filtered subscribe is fail-closed rejected.
        self.subject_filter_enabled = req.wants_subject_filter;
        // The ephemeral-groups capability (#771): only a client that advertised this may bind an
        // ephemeral group; otherwise an ephemeral SubTo is fail-closed rejected. Confirmed back in
        // the Info flags2 echo below so the client knows the server honors the mode (its guard
        // against an OLD server that would silently bind a durable group).
        self.ephemeral_enabled = req.wants_ephemeral_groups;
        // The server caps, read LOCALLY off the handle (NO actor round-trip), so the handshake never
        // touches the actor's checkpoint/fsync path and a stalled produce on one connection cannot
        // head-of-line-block this Connect (invariant 4, #177). The caps are static engine config.
        let (cap_credit, cap_credit_bytes) = engine.consumer_credit_caps();
        // NEGOTIATE: min(client request, server cap), or the server default when nothing was requested.
        let negotiated_credit = negotiate_credit(req.requested_credit, cap_credit);
        let negotiated_credit_bytes =
            negotiate_credit_bytes(req.requested_credit_bytes, cap_credit_bytes);
        // Fix the negotiated values for this connection (the lazy `credit_ceiling` /
        // `credit_ceiling_bytes` accessors return these cached values without re-reading the engine).
        self.credit_ceiling = Some(negotiated_credit);
        self.credit_ceiling_bytes = Some(negotiated_credit_bytes);
        // Advertise the negotiated value plus the server cap, so the client adopts the negotiated
        // credit for its own flow control and learns the cap it can never exceed.
        let info = InfoBody {
            // Confirm the ephemeral-groups capability the server activated for this connection
            // (#771), the flags2 twin of the streaming/streams confirmations: AND-negotiated, so
            // it is `true` only when the client advertised it (the server always supports it).
            ephemeral_groups: self.ephemeral_enabled,
            credit: Some(CreditAdvert {
                negotiated: negotiated_credit,
                cap: cap_credit,
            }),
            credit_bytes: Some(CreditAdvert {
                negotiated: negotiated_credit_bytes,
                cap: cap_credit_bytes,
            }),
            // Confirm the gap-marker capability the server activated for this connection, so the
            // client knows whether to expect `GapMarker` (tag 21) or the legacy `Truncated` (#346).
            gap_marker: self.gap_marker_enabled,
            // #494 is PROTO/CODEC only: the server does not echo a connection-wide default ack level
            // yet (that is phase #497), so this stays `None` and the `Info` body is byte-for-byte the
            // pre-#494 layout.
            default_ack_level: None,
            // Confirm the streaming-tier capability the server activated for this connection (#543), so
            // the client learns whether it may consume at Tier-S, mirroring the gap-marker confirmation.
            streaming: self.streaming_enabled,
            // Echo the negotiated connection-default tier ONLY when it is Tier-S (the streaming-capable
            // case): a Tier-W default echoes nothing, so a connection that negotiated nothing keeps the
            // `Info` body byte-for-byte the pre-#543 layout (no tier byte) and an old/Tier-W client sees
            // no change. The echo is the value a tier-less subscription consumes at.
            default_tier: match self.default_tier {
                ConsumeTier::Streaming => Some(ConsumeTier::Streaming.as_u8()),
                ConsumeTier::Work => None,
            },
            // Confirm the DeliverBatch capability the server activated for this connection (#541), so the
            // client learns whether to expect `DeliverBatch` (tag 26) or only per-record `Deliver`,
            // mirroring the gap-marker / streaming confirmations.
            deliver_batch: self.deliver_batch_enabled,
            // Confirm the stream-ADDRESSED capability the server activated for this connection (#588),
            // so the client learns whether it may address named streams by id, mirroring the
            // gap-marker / streaming / deliver-batch confirmations. The negotiation is AND: this is
            // `true` only when the client advertised the verbs AND the server supports named streams.
            streams: self.streams_enabled,
        };
        let mut info_body = Vec::new();
        encode_info(&info, &mut info_body);
        reply(out, FrameType::Info, &info_body);
        Ok(())
    }

    /// The per-verb AUTHORIZATION gate (#631, V2-M7): on an auth-required broker, a verb is allowed
    /// only when this connection authenticated AND its pinned scope set grants the required scope, with
    /// NO implication between scopes (`admin` does NOT grant `publish` or `subscribe`). A denial writes
    /// the ONE uniform Authorization Violation (indistinguishable on the wire from an authn failure)
    /// and returns [`SessionError::AuthViolation`] so the caller closes the connection.
    ///
    /// On a NO-AUTH broker (`auth_config` is `None`, the zero-config loopback-dev path) this is a
    /// no-op `Ok(())`: the gate is bypassed and every verb behaves byte-for-byte as before, so the dev
    /// experience is unchanged. This is the single choke point every scope-gated verb funnels through,
    /// so the no-implication property lives in exactly one tested place.
    fn require_scope(
        &self,
        scope: crate::auth::Scope,
        verb: &'static str,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if self.scope_denied(scope) {
            // Emit the SCOPE DENIAL audit event (#635): the pinned identity NAME, the required scope,
            // and the verb. The wire still sees only the uniform Authorization Violation (no oracle);
            // the audit event, on the trusted side, distinguishes the denial for the operator.
            self.emit_audit(&crate::audit::AuditEvent::AuthzDenial {
                identity: self.identity_name.clone(),
                scope: scope.as_str(),
                verb,
            });
            reply_auth_violation(out);
            return Err(SessionError::AuthViolation);
        }
        Ok(())
    }

    /// Emits one security audit event (#635) through the attached emitter, or does nothing when no
    /// emitter is attached (the default; the byte-for-byte historical path). The emitter itself is also
    /// zero-cost over the `Null` sink, so this is cheap on both the no-emitter and no-sink paths. The
    /// event carries only safe handles (the identity NAME, the mechanism/scope/verb tags), never a
    /// credential — the type forecloses a leak.
    fn emit_audit(&self, event: &crate::audit::AuditEvent) {
        if let Some(audit) = self.audit.as_ref() {
            audit.emit(event);
        }
    }

    /// The pure (no side-effect) half of the scope gate: whether the named scope is DENIED for this
    /// connection (#631). `false` on a no-auth broker (the gate is inert, loopback-dev unchanged) and
    /// on an authenticated connection that holds the scope; `true` only on an auth-required broker
    /// where the connection did not authenticate OR its pinned scope set lacks the scope (with NO
    /// implication from any other scope). Used by the `Pub` path, which must drain its parked acks
    /// before writing the violation, so it needs the predicate without the write.
    fn scope_denied(&self, scope: crate::auth::Scope) -> bool {
        // No auth configured: never denied (loopback-dev, byte-for-byte unchanged).
        if self.auth_config.is_none() {
            return false;
        }
        // Auth-required: allowed only when authenticated AND holding exactly the named scope.
        !(self.authenticated && self.scopes.has(scope))
    }

    /// Handles a `Pub`: validates the wire body, then SUBMITS the produce to the actor and PARKS
    /// the pending ack in `parked` (the pipelined window, #450) instead of awaiting it inline. The
    /// caller releases the parked acks in FIFO submission order (see [`drain_parked`]); every
    /// immediate (pre-submit) reply below first drains `parked`, so a validation error's `Err`
    /// frame never overtakes an earlier produce's ack on the wire.
    #[allow(clippy::too_many_lines)] // one cohesive produce path + the #765 tenant redirect
    fn handle_pub<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        parked: &mut VecDeque<ParkedPub>,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        // Captured up front (it is `Copy`) so the pre-submit error-path drains can register a parked
        // Level-2 produce's confirm (#497) without re-borrowing `self`.
        let member_id = self.member_id.0;
        if !self.connected {
            drain_parked(engine, member_id, parked, out)?;
            reply_err(out, "not connected");
            return Ok(());
        }
        // The `publish` scope gate (#631), checked here (not only in `dispatch`) because the `process`
        // pipelined loop intercepts `Pub` frames and calls `handle_pub` DIRECTLY, bypassing `dispatch`
        // — so gating here is the single point that covers BOTH paths. A connection without `publish`
        // (with no implication from `admin`/`subscribe`) is refused with the uniform Authorization
        // Violation, after draining any parked acks so the wire order is preserved, then the connection
        // closes. On a no-auth broker the gate is inert (loopback-dev, byte-for-byte unchanged).
        if self.scope_denied(crate::auth::Scope::Publish) {
            // Emit the SCOPE DENIAL audit event (#635) for the direct `Pub` path (the pipelined loop
            // calls `handle_pub` directly, bypassing `dispatch`/`require_scope`, so the audit emission
            // lives here too). Identity NAME + scope + verb, never a credential.
            self.emit_audit(&crate::audit::AuditEvent::AuthzDenial {
                identity: self.identity_name.clone(),
                scope: crate::auth::Scope::Publish.as_str(),
                verb: "Pub",
            });
            // Drain the earlier produces' acks FIRST (so they reach the wire ahead of the close), then
            // write the uniform violation, then close — the same pre-submit error ordering as above.
            drain_parked(engine, member_id, parked, out)?;
            reply_auth_violation(out);
            return Err(SessionError::AuthViolation);
        }
        let Ok(msg) = decode_pub(body) else {
            drain_parked(engine, member_id, parked, out)?;
            reply_err(out, "malformed pub body");
            return Ok(());
        };
        // The per-publish produce ACK LEVEL (#494/#495): the server reads it from the decoded PUB
        // flags and routes the produce accordingly. `pub_ack_level` folds BOTH the canonical
        // fire-and-forget bit and the 2-bit ack-level field into one [`AckLevel`]:
        //
        // - LEVEL 1 (`AckLevel::ServerAck`) is TODAY's behavior EXACTLY: a `PubAck` after the covering
        //   group-commit fsync (I2). A pre-feature client sets NEITHER the faf bit NOR a level bit, so
        //   it decodes as Level 1 and its path below is byte-for-byte unchanged.
        // - LEVEL 0 (`AckLevel::NoAck`) is the no-ack fire-and-forget fast path (#495), the
        //   generalization of the historical `PUB_FLAG_FIRE_AND_FORGET` path (an old faf publish IS a
        //   Level-0 publish): it gets NO PubAck, allocates NO reply channel, parks NOTHING, and does not
        //   wait for the fsync. Routed to `produce_no_reply` below.
        // - LEVEL 2 (`AckLevel::ServerAndClientAck`, #497): accepted and made DURABLE exactly like
        //   Level 1 (the `PubAck` stays the DURABILITY ack, I2), AND the durable offset is registered
        //   in the engine's bounded confirm registry so that, when a CONSUMER in the designated group
        //   later acks it, a server->producer `ProduceConfirm{status = consumed}` fires. The Level-1
        //   `PubAck` and the Level-2 confirm are TWO acks: durable-then-consumed.
        let ack_level = pub_ack_level(msg.flags);
        // Whether this publish wants a Level-2 consumer-ack confirmation in addition to its durability
        // `PubAck` (#497). Only the at-least-once L2 level does; L0 (no reply) and L1 do not.
        let wants_confirm = matches!(ack_level, AckLevel::ServerAndClientAck);
        // Mark the connection as having opted into Level 2 (#497) so its passes drain confirms. Set at
        // parse time, BEFORE the produce is even submitted: it never clears, and it is what keeps the
        // per-pass confirm drain OFF the actor for an L0/L1-only or ping-only connection (#177).
        if wants_confirm {
            // A confirmation says at which offset the message is, but not in which stream. So there are only some for the
            // default stream of the broker, and a tenant would wait for one that never comes.
            if self.tenant.is_some() {
                drain_parked(engine, member_id, parked, out)?;
                reply_err(
                    out,
                    "a tenant's publish has no confirmation by a consumer (level 2), only server-ack (level 1)",
                );
                return Ok(());
            }
            self.produced_l2 = true;
        }
        // A LEVEL-0 publish is the generalized fire-and-forget: it gets no ack and is governed by the
        // fire-and-forget token bucket, REGARDLESS of which Level-0 encoding the producer used (the
        // canonical faf bit, where `msg.fire_and_forget` is already true, OR the level-bit value 1,
        // where it is not). Deriving the faf marker from the ack level here makes the level-bit and the
        // faf-bit Level-0 encodings behave identically downstream (one no-ack path). Level 1 and the
        // Level-2-as-Level-1 fallback are at-least-once, so `fire_and_forget` is false for them and the
        // existing parked-ack path is unchanged.
        let level0 = matches!(ack_level, AckLevel::NoAck);
        let fire_and_forget = level0;
        // CLUSTER `NOT_LEADER` PRODUCE REDIRECT (#735, half A): on a clustered serve, if this node holds a
        // replica role for the partition but is NOT its current leader, the produce must go to the leader
        // — redirect it BEFORE any local append/ack, so it is never acked by the wrong node (no
        // double-append, no false ack; the client retries to the leader where the #720 quorum gate
        // applies). SINGLE-NODE / no-cluster is BYTE-IDENTICAL: `cluster_produce_routing` returns
        // `Local` via a cheap default (no gate, no lock, no alloc), so this whole branch is skipped and
        // the produce path is byte-for-byte today's. NEVER a false `NOT_LEADER` on the leader (it returns
        // `Local`) or on a non-clustered / pre-bootstrap partition (also `Local`). The default-stream log
        // maps to the cluster default partition; multi-partition routing is the flagged #693 follow-up.
        // #765: a MULTI-TENANT connection's plain `Pub` targets the tenant's own NAMED default stream
        // (not the cluster default partition of the shared root), so the default-partition NOT_LEADER
        // redirect below is a single-tenant concern — skip it for a tenant connection (clustered
        // multi-tenant partition routing is a documented phase-1 follow-up).
        if self.tenant.is_none() {
            if let crate::cluster::client_ack::ClusterProduceRouting::Redirect { leader_hint } =
                engine.cluster_produce_routing(crate::cluster::client_ack::DEFAULT_PARTITION)
            {
                // Preserve the wire reply order: flush the earlier pipelined produces' acks FIRST (exactly
                // like every other pre-submit return in this function), THEN the redirect.
                drain_parked(engine, member_id, parked, out)?;
                // A LEVEL-0 (fire-and-forget) produce expects NO reply by contract: drop it silently (the
                // record is simply not appended on this wrong node — the QoS-0 producer accepts loss and will
                // re-fire to the leader on its own). An at-least-once produce gets the typed `NOT_LEADER` frame
                // carrying the leader hint so the client transparently reconnects/retries to the leader.
                if !fire_and_forget {
                    reply_not_leader(out, leader_hint);
                }
                return Ok(());
            }
        }
        // A message that no consumer could get is not stored (#438). The producer may have compressed it: bit 0
        // of the PUB flags is a REAL stored record flag that the wire legally carries (`PUB_WIRE_ONLY_FLAGS`
        // masks only the wire-only high bits), and the engine passes such a payload through untouched (#437).
        if let Some(reason) = reason_to_refuse(&msg) {
            // A failure is a typed, connection-preserving rejection exactly like the wire-boundary
            // rejections above; for a fire-and-forget produce it is a silent drop with NO frame (the
            // QoS-0 no-frame contract, #11) and no counter, matching the dedup-id-cap precedent.
            if !fire_and_forget {
                drain_parked(engine, member_id, parked, out)?;
                reply_err(out, &reason);
            }
            return Ok(());
        }
        // Hand the produce to the append actor as an OWNED payload (the wire body borrows the
        // connection's input buffer, which the actor cannot hold) and AWAIT its outcome. The reply
        // arrives only after the covering group-commit fsync, so the PubAck is ack-implies-durable
        // (I2): the actor never replies Appended before the fdatasync that made the record durable.
        // The codec already normalized the HAS_KEY bit and preserved unknown bits for forward
        // compatibility; the storage layer never acts on unknown bits.
        //
        // The opt-in dedup block (#33) rides along, and the WIRE-only flags do not: they are signals, not stored state.
        let append = OwnedAppend {
            // Offload the per-record body CRC32C (and xxh3-64 for a large body) onto THIS producing
            // connection thread (#830), so the single-writer actor stores the checksum instead of
            // computing it on its serialized path.
            body_checksums: Some(BodyChecksums::compute(msg.key, msg.headers, msg.payload)),
            ..owned_append(&msg, None, engine.now_monotonic_nanos())
        };
        // DISTRIBUTED-TRACING PRODUCER span (#770): emitted for an ACCEPTED produce (all pre-submit
        // rejections/redirects returned above), CONTINUING the client's trace when the produce carried
        // a W3C `traceparent` in its headers (else a new root); a malformed/absent context is treated
        // as absent and never rejects the produce. Head-sampled + bounded-lossy; a `None` sink (export
        // off) is a zero-cost no-op. Emitted BEFORE `append` moves into the submit below.
        emit_produce_span(engine.span_sink(), msg.headers);
        // #765: a MULTI-TENANT connection's plain `Pub` is produced SYNCHRONOUSLY to the tenant's OWN
        // default stream (`<tenant>`, ensured to exist at Connect), NOT the shared root log — so two
        // tenants' default-stream producers are fully isolated. This is the named-stream
        // Level-1-equivalent produce path; the pipelined root window is a single-tenant optimization. A
        // SINGLE-TENANT connection (`tenant` is `None`) takes the byte-for-byte historical root path below.
        if self.tenant.is_some() {
            return self.produce_to_tenant_default(engine, append, out);
        }
        // LEVEL 0 (no-ack fast path, #495): submit the produce with NO reply channel and return
        // immediately — do NOT park. The producer fired and forgot, so there is no PubAck to write, no
        // reply-channel allocation, and no fsync to wait for. The connection-thread byte-cap pre-check
        // (#476) inside `produce_no_reply` sheds an over-cap L0 here (counted in the fire-and-forget
        // shed metric), droppable under overload; an admitted L0 is appended into the actor's batch
        // (single-writer storage / single total order) but never acked. An old fire-and-forget publish
        // takes exactly this path (it decodes as Level 0).
        if level0 {
            // COALESCE into the pass-scoped Level-0 batch (#11 fast path): accumulate this no-ack
            // produce and hand the whole socket-read's worth to the actor in ONE
            // `produce_no_reply_batch` send at the flush boundary, instead of one channel send per
            // message. The batch is flushed before any Level-1 produce or non-produce job and at the end
            // of the pass, so the actor still observes this connection's single total order.
            self.level0_pending.push(append);
            return Ok(());
        }
        // LEVEL 1 / LEVEL 2 (at-least-once; L2 falls back to L1 this phase): SUBMIT the produce to the
        // actor WITHOUT awaiting (#450) and PARK the pending ack. The caller releases parked acks in
        // FIFO submission order, so the reply this produce eventually gets is byte-identical to the
        // awaited path's, only written later in the same pass. The submission still blocks on a FULL
        // actor channel (backpressure), and the actor still releases the reply only after the covering
        // group-commit fsync (I2). This path is unchanged from before the ack-level feature.
        //
        // A Level-0 batch accumulated BEFORE this at-least-once produce must reach the actor FIRST so the
        // single total order holds (the L0s decoded earlier are appended before this L1): flush it now.
        self.flush_level0(engine)?;
        let submission = engine.produce_submit(append)?;
        parked.push_back(ParkedPub {
            waits_for: WaitsFor::Outcome(submission),
            fire_and_forget,
            wants_confirm,
            submitted: engine.has_client_ack_gate().then(Instant::now),
        });
        Ok(())
    }

    /// Produces a MULTI-TENANT connection's plain `Pub` to the tenant's own default stream (#765),
    /// synchronously via the engine's id-routed produce (the named-stream Level-1-equivalent path a
    /// `PubTo` uses). Reached ONLY on a multi-tenant
    /// connection, so the single-tenant pipelined root path is byte-for-byte unchanged. A fire-and-
    /// forget (Level-0) publish still receives NO reply; an at-least-once publish gets its `PubAck`
    /// after the tenant stream's covering fsync. A message with a number from its producer or a `msg_id` is stored once.
    /// L0-batch is the same documented follow-up as on the `PubTo` named-stream path.
    fn produce_to_tenant_default<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        append: OwnedAppend,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let stream = self.default_stream();
        publish_and_answer(engine, &stream, b"", 0, append, out)
    }

    /// Flushes the pass-scoped Level-0 batch ([`Session::level0_pending`]) to the actor as ONE
    /// `produce_no_reply_batch` send (#11 fast path), draining it; a no-op when empty. Called before any
    /// Level-1 produce or non-produce job on this connection — so the actor observes the connection's
    /// single total order — and at the end of every pass (so it never holds state across passes).
    ///
    /// # Errors
    /// [`SessionError::ActorGone`] if the append actor exited before the batch could be enqueued.
    fn flush_level0<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
    ) -> Result<(), SessionError> {
        if self.level0_pending.is_empty() {
            return Ok(());
        }
        // Reuse ONE batch allocation across passes (#775): `mem::take` hands the drained batch to the
        // actor by value (the actor returns it to this connection's buffer pool once appended), then
        // REFILL `level0_pending` with a recycled buffer (its capacity retained, always cleared — see
        // `l0_buf_return`) so the next pass's appends never regrow from a zero-capacity `Vec`. The buffer
        // taken here is NEVER the one just sent (that one is owned by the actor until it drains it), so
        // there is no aliasing; a cold pool simply hands back a fresh empty `Vec` (today's behavior).
        let batch = std::mem::take(&mut self.level0_pending);
        self.level0_pending = engine.take_l0_buf();
        engine.produce_no_reply_batch(batch)?;
        Ok(())
    }

    /// Handles what a consumer does with a message that it got: an ack, a nack, a term, or progress. It
    /// works in the same way for every kind of stream.
    ///
    /// Acks are connection-scoped (#175): the engine knows which connection got which message, and an
    /// op whose `(offset, generation)` was not delivered to THIS session is fenced (status 0), so a
    /// second connection cannot commit or requeue a message destined for another consumer. The
    /// generation token still fences a stale op on an own-but-already-redelivered lease.
    fn handle_ack<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(ack) = decode_ack(body) else {
            reply_err(out, "malformed ack body");
            return Ok(());
        };
        let token = LeaseToken {
            offset: Offset::new(ack.offset),
            generation: ack.generation,
        };
        let member = self.member_id.0;
        let settled = self.with_group(engine, move |e, group| {
            e.settle(group, member, &token, ack.op, ack.delay_ms)
        })?;
        let settled = match settled {
            Ok(settled) => settled,
            // Generation exhaustion is fatal: it wedges every future claim and nack, so
            // end the session rather than let the client hammer a dead engine, exactly as
            // the produce path does, instead of masquerading it as a transient failure.
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                return Err(SessionError::EngineFatal(e));
            }
            // For example, there was no space for the copy of a rejected message. The consumer still
            // holds the message, so it can try again.
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                return Ok(());
            }
        };
        if ack.op == AckOp::Nack && settled == Settled::Done {
            // CREDIT AUTO-TUNE back-off (#552): a nack is the consumer signalling it could
            // NOT process the message (it is not draining what it already holds), so halve
            // the per-consumer credit window toward the floor (never below it, so forward
            // progress is guaranteed). This is the back-pressure half of the auto-tune: a
            // window grown for a keeping-up consumer is shed promptly once it stops draining,
            // so a non-draining consumer does not sit on a large in-flight set.
            self.credit_back_off();
        }
        let status = match settled {
            // The token was stale (the message was already redelivered or was acked), or it is one of another consumer.
            Settled::NotHeld => 0,
            Settled::Done => 1,
            // The lease will expire, and the message will be redelivered on schedule.
            Settled::NoMoreTime => 2,
        };
        reply(out, FrameType::AckStatus, &[status]);
        Ok(())
    }

    /// Lets the engine do `job` with the group that this connection gets its messages from.
    ///
    /// # Errors
    /// Returns [`ActorGone`] if the actor exited before that.
    fn with_group<F, C, E, R>(
        &self,
        engine: &E,
        job: impl FnOnce(&mut Engine<F, C>, &GroupRef<'_>) -> R + Send + 'static,
    ) -> Result<R, ActorGone>
    where
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
        R: Send + 'static,
    {
        // The job goes to the actor, so it needs its own copies of the names. They are cheap.
        let (stream, name) = (self.stream.clone(), self.subscription.clone());
        let part = self.stream_part();
        // #811 C2: the groups of a stream are on its shard.
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        engine.with_on_shard(shard, move |e| {
            let (stream, name) = (&*stream, &*name);
            job(e, &GroupRef { stream, part, name })
        })
    }

    /// Gets the next message for this consumer from what it reads, or what it has to know instead.
    ///
    /// Each poll is one round-trip to the actor, so others get their turn in between. It flushes any pending
    /// produce batch first, so it sees a consistent durable head. Usually, one is enough. But a poll can move the
    /// group past messages without anything to tell this consumer. Then the next one follows at once, because the
    /// consumer would take an empty answer to mean that there are no messages.
    ///
    /// This does not go on after `quiet_until`, so that no answer takes too long. Then the result is
    /// [`Poll::Passed`], and the consumer's next request goes on there. `None` stands for [`MAX_QUIET_NANOS`] from
    /// the first of these polls on.
    ///
    /// From `end` on, there is nothing. If there is nothing before that and the consumer `can_wait`, it also learns how
    /// ([`Engine::wait_for`]).
    ///
    /// # Errors
    /// Returns [`SessionError::ActorGone`] if the actor exited before the poll.
    fn poll_next<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &self,
        engine: &E,
        end: Option<u64>,
        quiet_until: &mut Option<u64>,
        can_wait: bool,
    ) -> Result<(Result<Poll, EngineError>, Option<Waiter>), SessionError> {
        let member = self.member_id.0;
        loop {
            let (poll, waiter, now) = self.with_group(engine, move |e, group| {
                let now = e.now_monotonic();
                if end.is_some_and(|end| now >= end) {
                    return (Ok(Poll::Idle), None, now);
                }
                let poll = e.poll_group(group, member);
                // In the same step, so that nothing can change in between.
                let waiter = match poll {
                    Ok(Poll::Idle) if can_wait => e.wait_for(group, member),
                    _ => None,
                };
                (poll, waiter, now)
            })?;
            let is_quiet = match &poll {
                Ok(Poll::Passed) => true,
                Ok(Poll::Compacted { .. }) => !self.gap_marker_enabled,
                Ok(Poll::Filtered { .. }) => !self.is_told_about_filtered(),
                _ => false,
            };
            if !is_quiet {
                return Ok((poll, waiter));
            }
            if now >= *quiet_until.get_or_insert(now.saturating_add(MAX_QUIET_NANOS)) {
                return Ok((Ok(Poll::Passed), None));
            }
        }
    }

    /// Whether this consumer gets a notice about the messages that the filter of its group keeps from it.
    fn is_told_about_filtered(&self) -> bool {
        self.gap_marker_enabled && self.subject_filter_enabled
    }

    /// What this connection reads of its stream.
    pub(crate) fn stream_part(&self) -> StreamPart {
        self.part
    }

    /// Handles a BROADCAST cumulative ack (the tag-19 `CumulativeAck` frame, #288): commits the
    /// named broadcast group's single cursor up to the body's exclusive `up_to` offset. The body
    /// carries its own group name (it does not depend on a prior SUB), so a broadcast consumer can
    /// drive the verb on any group it owns. The engine enforces the safety contract: only a group
    /// MARKED broadcast accepts the verb (a competing or `key_shared` group is rejected with the
    /// work-group error, unchanged from #63), `up_to` is validated against the durable head and the
    /// earliest-retained offset, and a re-ack is an idempotent no-op success. A success replies the
    /// generic `Ok`; a rejection replies a typed `Err` with the engine's reason; a fatal engine
    /// error ends the session, exactly like the produce and nack paths.
    fn handle_cumulative_ack<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        // #553: the offsets that a PRIORITY-bound consumer gets have the lane of the message in them, so one
        // of them says nothing about the messages in the other lanes. Such a consumer acks per message.
        if self.part == StreamPart::Levels {
            reply_err(
                out,
                "cumulative-ack is not supported on a priority-stream consumer (ack per message)",
            );
            return Ok(());
        }
        // #765 SECURITY: broadcast cumulative-ack (`cumulative_ack_in`) is a ROOT-default-stream-only
        // primitive — it targets the global broadcast-group map + root log keyed by the raw wire group,
        // with NO named-stream sibling. A consumer BOUND to a named stream (`self.stream` non-empty),
        // which INCLUDES every multi-tenant consumer (its bound stream is `<tenant>` or `<tenant>/…`),
        // must never reach it: doing so would let a tenant read the root log's durable_head /
        // earliest_retained via the out-of-range error and advance/corrupt a root broadcast cursor. So
        // reject it typed for any named-stream consumer (broadcast cumulative-ack on a named/tenant
        // stream is a phase-2 feature — it needs the named-stream broadcast machinery that does not yet
        // exist). The default (empty) stream path below is byte-for-byte unchanged. This also closes a
        // latent single-tenant `SubTo`-then-`CumulativeAck` hole onto the root broadcast cursor.
        if !self.stream.is_empty() {
            reply_err_coded(
                out,
                crate::codes::ErrorCode::ERR_CUMULATIVE_ACK_NOT_ALLOWED.as_str(),
                "cumulative-ack is not supported on a named-stream consumer (ack per message, or use \
                 StreamCommit for a Tier-S cursor)",
            );
            return Ok(());
        }
        let Ok(ack) = decode_cumulative_ack(body) else {
            reply_err(out, "malformed cumulative-ack body");
            return Ok(());
        };
        let Ok(group) = core::str::from_utf8(ack.group) else {
            reply_err(out, "cumulative-ack group name must be valid UTF-8");
            return Ok(());
        };
        // #1170 (ITEM 4): a `/` in a client group name is rejected at every group ingress, so a
        // cumulative ack can never target (nor lazily mint) a group colliding with a server key.
        if reject_delimited_group_name(group.as_bytes(), out) {
            return Ok(());
        }
        let group = group.to_string();
        let up_to = Offset::new(ack.up_to);
        match engine.with(move |e| e.cumulative_ack_in(&group, up_to))? {
            Ok(()) => {
                // A committed (or idempotent no-op) cumulative ack: the generic body-less success. The
                // group is done with the messages that it covers, so they do not count for the consumer
                // any more.
                reply(out, FrameType::Ok, &[]);
                Ok(())
            }
            // A fatal engine error (a frozen writer surfaced through a storage fault) wedges every
            // future op, so end the session rather than masquerade it as a transient rejection.
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                Err(SessionError::EngineFatal(e))
            }
            // The work-group reject (#63) and the out-of-range reject (#288) are both client-visible,
            // recoverable rejections: surface the engine's typed reason so the client learns why and
            // the connection stays open.
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                Ok(())
            }
        }
    }
    /// The per-CONSUMER (per-connection) in-flight credit ceiling (#65) for this session: the
    /// NEGOTIATED value (#292). Normally fixed at `Connect` time (to `min(client request, server cap)`)
    /// and returned from the cache here; if it was not fixed (an old client that never sent a Connect,
    /// or a Connect whose engine read failed), it is computed here on the first Flow by reading the
    /// engine cap and clamping the stored client request to it. The engine is the source of truth for
    /// the cap (a `serve` flag sets it once for every connection), already floored to at least 1.
    /// Reads through the actor at most once, then caches.
    ///
    /// # Errors
    /// Returns [`SessionError::ActorGone`] if the actor exited before the read.
    fn credit_ceiling<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
    ) -> Result<u32, SessionError> {
        if let Some(c) = self.credit_ceiling {
            return Ok(c);
        }
        // Not fixed at Connect: read the cap and clamp the stored request to it (the lazy half of the
        // #292 negotiation), so a client request honored late behaves exactly as if fixed at Connect.
        let cap = engine.with(|e| e.consumer_credit())?;
        let c = negotiate_credit(self.requested_credit, cap);
        self.credit_ceiling = Some(c);
        Ok(c)
    }

    /// The per-CONSUMER (per-connection) in-flight BYTE budget (#275) for this session: the NEGOTIATED
    /// value (#292), the byte-side companion to [`Session::credit_ceiling`]. Normally fixed at
    /// `Connect`; otherwise computed here on the first Flow by clamping the stored request to the
    /// engine cap. The engine is the source of truth (a `serve` flag sets it once for every
    /// connection). `0` means unlimited.
    ///
    /// # Errors
    /// Returns [`SessionError::ActorGone`] if the actor exited before the read.
    fn credit_ceiling_bytes<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
    ) -> Result<u64, SessionError> {
        if let Some(c) = self.credit_ceiling_bytes {
            return Ok(c);
        }
        let cap = engine.with(|e| e.consumer_credit_bytes())?;
        let c = negotiate_credit_bytes(self.requested_credit_bytes, cap);
        self.credit_ceiling_bytes = Some(c);
        Ok(c)
    }

    /// The CURRENT auto-tuned per-consumer message window (#552): the most un-acked messages this
    /// connection may hold in flight right now, BEFORE the byte budget intersects it. Lazily builds the
    /// [`ironbus_core::backpressure::CreditAutotuner`] from the negotiated `credit_ceiling` on the first
    /// call (the auto-tune's ceiling is the negotiated #292 cap, the same value the RAM guard charges),
    /// then returns its current window, which grows toward the ceiling as the consumer keeps up and
    /// halves under backpressure. A consumer that never keeps up sits at the floor (64, or its lower
    /// negotiated ceiling), so it is byte-for-byte the historical fixed window.
    ///
    /// # Errors
    /// Returns [`SessionError::ActorGone`] if the actor exited before the ceiling read.
    fn credit_window<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
    ) -> Result<u32, SessionError> {
        if self.credit_autotune.is_none() {
            let ceiling = self.credit_ceiling(engine)?;
            self.credit_autotune = Some(ironbus_core::backpressure::CreditAutotuner::with_ceiling(
                ceiling,
            ));
        }
        // Just-set above, so the unwrap is infallible; `expect` documents the invariant.
        Ok(self
            .credit_autotune
            .as_ref()
            .expect("credit_autotune set above")
            .window())
    }

    /// KEEP-UP signal to the credit auto-tune (#552): the consumer DRAINED its window without stalling
    /// (it took a full requested batch and never hit a would-block), so GROW the window toward the
    /// ceiling. A no-op before the auto-tuner is built (no Flow has run yet) or once the window is at
    /// the ceiling. This is the additive-increase half of the AIMD asymmetry; the back-off is on the
    /// would-block / nack paths.
    fn credit_keep_up(&mut self) {
        if let Some(a) = self.credit_autotune.as_mut() {
            a.keep_up();
        }
    }

    /// BACK-OFF signal to the credit auto-tune (#552): the consumer is not draining (a would-block at
    /// the window with a near-full in-flight set, or a nack), so multiplicatively DECREASE the window
    /// (halve, floored at the floor). A no-op before the auto-tuner is built. Forward progress is
    /// guaranteed: the window never collapses below the historical static floor.
    fn credit_back_off(&mut self) {
        if let Some(a) = self.credit_autotune.as_mut() {
            a.back_off();
        }
    }

    /// Gives back the memory that is kept for the next publishes of the client.
    pub(crate) fn trim<F: Filesystem + 'static, C: Clock + 'static>(
        &mut self,
        engine: &EngineHandle<F, C>,
    ) {
        self.level0_pending.shrink_to_fit();
        self.parked.shrink_to_fit();
        engine.drop_spares();
    }

    /// Whether another client of the same tenant needs the place of this one ([`crate::tenant::ConnGuard::is_needed`]).
    pub(crate) fn is_place_needed(&self) -> bool {
        self.conn_guard
            .as_ref()
            .is_some_and(crate::tenant::ConnGuard::is_needed)
    }

    /// Why the client may not have sent anything for `silence`.
    ///
    /// # Errors
    /// Returns [`SessionError::ActorGone`] if the actor exited.
    pub(crate) fn why_silent<F, C, E>(
        &mut self,
        engine: &E,
        silence: Duration,
    ) -> Result<Silence, SessionError>
    where
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    {
        if !self.connected {
            return Ok(Silence::NotLoggedIn);
        }
        let member = self.member_id.0;
        let is_subscribed = self.is_subscribed;
        let why = self.with_group(engine, move |e, group| {
            let patience = e.patience_with(group).filter(|_| is_subscribed);
            if patience.is_some_and(|patience| silence >= patience) {
                Silence::HoldsUpOthers
            } else if e.held_by(group, member).messages > 0 {
                Silence::AtWork
            } else {
                Silence::Idle
            }
        })?;
        Ok(why)
    }

    /// Whether THIS Flow/Fetch drain takes the batched + zero-copy Tier-W path (#546, M1-I8): the
    /// consumer negotiated `DeliverBatch` AND it is a ROOT-stream, non-partition, non-priority consume.
    /// Named/tenant streams, partition-addressed consumers, and priority-bound consumers keep the
    /// unbatched per-record path (their raw read routing / composite offsets are a documented follow-up),
    /// so those drains are byte-for-byte unchanged. `key_shared` and plain competing ROOT consumers DO
    /// batch (a `key_shared` consumer's non-contiguous runs simply flush as length-1 per-record frames).
    fn tierw_batchable(&self) -> bool {
        self.deliver_batch_enabled && self.stream.is_empty() && self.part == StreamPart::Whole
    }

    /// How long the payload of this message is for this client. The broker decompresses a compressed one for a client that
    /// cannot read it (#1066).
    fn payload_len_for_client(&self, message: &DeliverBody<'_>) -> usize {
        let is_compressed = RecordFlags::from_bits(message.flags).contains(RecordFlags::COMPRESSED);
        match read_descriptor(message.payload) {
            Ok((_, _, len, _)) if is_compressed && !self.compressed_delivery_enabled => {
                usize::try_from(len).unwrap_or(usize::MAX)
            }
            _ => message.payload.len(),
        }
    }

    /// Sends one message in a `Deliver` frame of its own. A client that cannot read compressed messages gets them
    /// decompressed (#1066). If the message cannot be sent, `out` stays as it was.
    fn send_message(&self, message: &DeliverBody<'_>, out: &mut Vec<u8>) -> Result<(), NotSent> {
        let Some((flags, payload)) = Self::deliver_encoding_for(
            self.compressed_delivery_enabled,
            message.flags,
            message.payload,
        ) else {
            return Err(NotSent::Compressed);
        };
        let message = DeliverBody {
            flags,
            payload: &payload,
            ..*message
        };
        encode_deliver_frame(&message, out).map_err(|_| NotSent::TooLarge)
    }

    /// Adds messages to a streaming answer, each in a frame of its own. `size` is what the answer has got from `window` before
    /// them.
    ///
    /// The answer ends before a message that cannot be sent to this client, and before one with which it would have too many
    /// bytes. The engine does not read more than the client can get, but decompressed messages are larger. They can also be
    /// too much for one part of the answer. Then the next part starts with the message that comes next, and reads it again.
    fn send_streamed<'m>(
        &self,
        answer: &mut StreamAnswer,
        window: Window,
        mut size: Size,
        messages: impl IntoIterator<Item = (DeliverBody<'m>, usize)>,
        out: &mut Vec<u8>,
    ) {
        let began = out.len();
        for (message, stored_len) in messages {
            if out.len() - began >= window.part_bytes {
                answer.rest = Some(window.without(size, Offset::new(message.offset)));
                return;
            }
            let without_payload = stored_len.saturating_sub(message.payload.len());
            let bytes = without_payload.saturating_add(self.payload_len_for_client(&message));
            if !answer.has_room_for(bytes) {
                answer.rest = None;
                return;
            }
            if let Err(why) = self.send_message(&message, out) {
                answer.unsent = Some((message.offset, why));
                answer.rest = None;
                return;
            }
            answer.add(1, bytes);
            size.messages += 1;
            size.bytes += stored_len;
        }
    }

    /// Flushes a staged CONTIGUOUS run (#546, M1-I8) and returns how many records it delivered. A
    /// multi-record (two-or-more) run ships as ONE `DeliverBatch`: the engine first reseals the run's
    /// leases to ONE shared generation, then the SEALED prefix ships zero-copy via `read_range_raw`
    /// ([`Engine::work_batch_raw_in`]) as the batch body and any ACTIVE-tail (or next-segment) remainder
    /// ships as per-record `Deliver`s from the records already decoded during the claim drain. A length-1
    /// run ships as a single per-record `Deliver`, byte-for-byte the unbatched path (no reseal needed —
    /// its lease already carries this generation). An at-rest-ENCRYPTED log yields an EMPTY raw run
    /// (fail-closed, never ciphertext), so the WHOLE batch ships as the decrypted per-record tail. On a
    /// raw-read error the run degrades to all-per-record from the decoded records, so no record is lost.
    ///
    /// The engine reseal is GATED on the run's STAGED generations (#1168): each offset is resealed ONLY
    /// while its current lease generation is exactly the one THIS session drew when it staged the record
    /// (`run.generations`), so the reseal can never clobber a COMPETING consumer's newer mid-drain
    /// reclaim (which takes a near-zero visibility window or a client that is very slow with the parts of
    /// its answer that came before). A gate-SKIPPED offset
    /// is still DELIVERED in place under the (now stale) shared generation rather than dropped from the
    /// run: the batch frame is POSITIONAL (one `first_offset`, one `generation`), so excising an
    /// interior record would split the frame for zero correctness gain, and the stale token is harmless
    /// — the competitor's lease stands, its ack lands, and THIS session's ack of that offset is fenced
    /// by the engine, the correct at-least-once outcome (the extra delivery became inevitable the moment
    /// the competitor reclaimed the offset).
    ///
    /// The batch body ships the stored bytes, but without the marks of numbered messages (#638). [`Session::drain`] only
    /// stages messages with a payload that this client can read as it is stored (#1066).
    fn flush_run<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        run: &mut StagedRun,
        out: &mut Vec<u8>,
    ) -> Result<u32, SessionError> {
        let count = run.records.len();
        if count == 0 {
            return Ok(0);
        }
        debug_assert_eq!(
            run.generations.len(),
            count,
            "the staged generation set tracks the staged records in lockstep (#1168)"
        );
        let first = run.first_offset;
        let generation = run.shared_generation;
        if count == 1 {
            let delivered = self.emit_work_run_tail(&run.records, 0, first, generation, out);
            run.clear();
            return Ok(delivered);
        }
        // Reseal every lease in [first, first+count) to the ONE shared generation, so the batch's
        // single-generation wire frame and the engine fence name the same generation for every offset. The
        // reseal is GATED per offset on the generation THIS session staged (#1168, see the doc above): an
        // offset a competitor reclaimed mid-drain is skipped, leaving the competitor's fence intact.
        let group = self.subscription.clone();
        let staged = std::mem::take(&mut run.generations);
        engine.with(move |e| e.reseal_batch_in(&group, Offset::new(first), &staged, generation))?;
        // #1175: on a splice-enabled plaintext Linux connection, deliver the SEALED prefix's BODY by
        // `sendfile(2)` — write only the `DeliverBatch` HEADER into `out` and record a `SpliceDirective`
        // for the body — instead of copying the body into `out`. Byte-identical on the wire; the client
        // is oblivious. Every other case (TLS, non-Linux, the operator kill-switch, or a non-spliceable
        // window) takes the unchanged copy path below.
        #[cfg(target_os = "linux")]
        if self.splice_enabled {
            return Ok(self.flush_run_spliced(engine, run, out));
        }
        // Zero-copy raw bytes for the SEALED prefix; an encrypted log (or a raw-read error) yields no raw
        // run, so the whole batch falls to the decrypted per-record tail — never a ciphertext byte.
        let raw = match engine.with(move |e| e.work_batch_raw_in(Offset::new(first), count)) {
            Ok(Ok(raw)) => raw,
            Ok(Err(_)) | Err(_) => RawByteRun::default(),
        };
        let delivered = self.emit_work_batch_copy(&raw, &run.records, first, generation, out);
        run.clear();
        Ok(delivered)
    }

    /// Frames the ACTIVE-tail remainder of a Tier-W run — the staged records at `records[from..]` — as
    /// per-record `Deliver`s carrying the shared reseal `generation`, contiguous after the batch prefix,
    /// returning how many it delivered. Shared by [`Session::flush_run`]'s copy path and the `sendfile(2)`
    /// path (#1175) so the tail framing (and its generation) has ONE source of truth.
    fn emit_work_run_tail(
        &self,
        records: &[OwnedRecord],
        from: usize,
        first: u64,
        generation: u64,
        out: &mut Vec<u8>,
    ) -> u32 {
        let mut delivered = 0u32;
        for (i, record) in records.iter().enumerate().skip(from) {
            let offset = first.saturating_add(i as u64);
            let sent = self.send_message(&deliver_body(record, offset, generation), out);
            delivered = delivered.saturating_add(u32::from(sent.is_ok()));
        }
        delivered
    }

    /// Emits a materialized Tier-W run (the COPY path): the messages at its start that `raw` has go out as ONE
    /// `DeliverBatch` carrying the reseal `generation`, as they are stored, but without the marks of numbered
    /// messages. Those after them (the ACTIVE tail) go out one by one. Returns the total delivered. Shared
    /// by [`Session::flush_run`]'s copy path and the `sendfile(2)` path's copy-fallback (#1175), so the
    /// batch framing has ONE source of truth. If `raw` is empty (an encrypted log, a failed read), all of
    /// them go out one by one, and never an empty batch frame. A run always fits into a
    /// frame, because it is no longer than a part of an answer ([`Portions::part`]).
    fn emit_work_batch_copy(
        &self,
        raw: &RawByteRun,
        records: &[OwnedRecord],
        first: u64,
        generation: u64,
        out: &mut Vec<u8>,
    ) -> u32 {
        let sealed = usize::try_from(raw.record_count).unwrap_or(0);
        let sealed = sealed.min(records.len());
        let header = DeliverBatchHeader {
            first_offset: first,
            generation,
            record_count: u32::try_from(sealed).unwrap_or(u32::MAX),
        };
        let write = |out: &mut Vec<u8>| raw.append_without_producers(out);
        if sealed == 0 || encode_deliver_batch_frame_with(&header, write, out).is_err() {
            return self.emit_work_run_tail(records, 0, first, generation, out);
        }
        let tail = self.emit_work_run_tail(records, sealed, first, generation, out);
        header.record_count.saturating_add(tail)
    }

    /// The Linux `sendfile(2)` zero-copy sibling of [`Session::flush_run`]'s batch emission (#1175, the
    /// Tier-W follow-up to #1034 / #658): fetches the resealed contiguous SEALED prefix as an FD RUN via
    /// [`crate::engine::Engine::work_batch_fd_in`] and, when one is available, writes ONLY the
    /// `DeliverBatch` frame HEADER into `out` and records a [`SpliceDirective`] (the segment byte range the
    /// server splices at `out.len()`) — the batch body never enters userspace. The ACTIVE-tail remainder
    /// past the sealed prefix (`run.records[sealed..]`) frames per-record exactly as the copy path,
    /// carrying the reseal `generation`. When the fd path is not available for the window
    /// (encryption / compacted / remote / no-fd / unindexed tail / numbered messages) the engine returns [`StreamFdBatch::Copy`]
    /// and this serves the materialized batch byte-for-byte as the copy path; on ANY dispatch/engine error
    /// the whole run degrades to per-record from the decoded records (no record lost), identical to the
    /// copy path's `raw = None` degrade. Byte-identical on the wire to [`Session::flush_run`]'s copy path;
    /// the client is oblivious. The reseal already ran in `flush_run`.
    #[cfg(target_os = "linux")]
    fn flush_run_spliced<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        run: &mut StagedRun,
        out: &mut Vec<u8>,
    ) -> u32
    where
        <F as Filesystem>::File: 'static,
    {
        // The reseal already ran in `flush_run`; these mirror its locals.
        let first = run.first_offset;
        let generation = run.shared_generation;
        let count = run.records.len();
        // Fetch the SEALED prefix as an fd run (or a copy-path batch when the window is not spliceable).
        // On ANY dispatch/engine error, `batch` is `None` and the whole run ships per-record from the
        // decoded records — byte-for-byte the copy path's `raw = None` degrade.
        let batch = match engine.with(move |e| e.work_batch_fd_in(Offset::new(first), count)) {
            Ok(Ok(batch)) => Some(batch),
            Ok(Err(_)) | Err(_) => None,
        };
        let delivered = match batch {
            Some(StreamFdBatch::Fd {
                holder,
                file_offset,
                len,
                record_count,
                ..
            }) => {
                let mut sealed = usize::try_from(record_count).unwrap_or(0).min(count);
                let header = DeliverBatchHeader {
                    first_offset: first,
                    generation,
                    record_count: u32::try_from(sealed).unwrap_or(u32::MAX),
                };
                // Write ONLY the frame header, then record the splice so the server writes the body straight
                // from the page cache at `out.len()`. The framed length accounts for the spliced `len` body,
                // so the wire frame is byte-identical to the copy path's `encode_deliver_batch_frame`. The
                // engine reports an empty run, and one that does not fit into a frame, as `Copy`.
                let framed = ironbus_proto::message::encode_deliver_batch_frame_header;
                if framed(&header, len, out).is_ok() {
                    self.pending_splices.push(SpliceDirective {
                        out_pos: out.len(),
                        holder,
                        file_offset,
                        len,
                    });
                } else {
                    sealed = 0;
                }
                let tail = self.emit_work_run_tail(&run.records, sealed, first, generation, out);
                u32::try_from(sealed)
                    .unwrap_or(u32::MAX)
                    .saturating_add(tail)
            }
            // The fd path was unavailable for this window: serve the materialized batch byte-for-byte as
            // the copy path (the engine already fail-closed to a plain `RawByteRun`).
            Some(StreamFdBatch::Copy(StreamRawBatch { raw, .. })) => {
                self.emit_work_batch_copy(&raw, &run.records, first, generation, out)
            }
            // A dispatch/engine error: ship the WHOLE run per-record from the decoded records.
            None => self.emit_work_run_tail(&run.records, 0, first, generation, out),
        };
        run.clear();
        delivered
    }

    /// Handles a Flow: the client wants up to this many messages (a little-endian `u32`). See [`Session::deliver`].
    fn handle_flow<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(credit) = <[u8; 4]>::try_from(body) else {
            reply_err(out, "flow credit must be a u32");
            return Ok(());
        };
        let wanted = Wanted {
            messages: u32::from_le_bytes(credit),
            bytes: 0,
            deadline: None,
            patience: Duration::from_millis(self.consume_longpoll_ms),
        };
        self.deliver(engine, wanted, out)
    }

    /// Handles a Fetch (#489): a Flow with more limits. See [`Session::deliver`].
    ///
    /// After `expires_ms`, the client gets what there is by then. 0 is no limit. With `no_wait`, it gets what is ready.
    fn handle_fetch<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(req) = decode_fetch(body) else {
            reply_err(out, "malformed fetch body");
            return Ok(());
        };
        let longpoll = Duration::from_millis(self.consume_longpoll_ms);
        let (deadline, patience) = match req.expires_ms {
            _ if req.no_wait => (None, Duration::ZERO),
            0 => (None, longpoll),
            limit_ms => {
                let now = engine.with(|e| e.now_monotonic())?;
                let deadline = now.saturating_add(limit_ms.saturating_mul(1_000_000));
                (
                    Some(deadline),
                    longpoll.min(Duration::from_millis(limit_ms)),
                )
            }
        };
        let wanted = Wanted {
            messages: req.max_records,
            bytes: req.max_bytes,
            deadline,
            patience,
        };
        self.deliver(engine, wanted, out)
    }

    /// Answers a Flow or a Fetch: with the messages that are ready, with notices about messages that nobody gets any more,
    /// and with a `FlowEnd` at the end, which says how many messages there are. [`Session::grant`] limits both together.
    ///
    /// If there is nothing, the answer waits for messages as long as the client has the patience (#1100). Meanwhile, the
    /// client can do nothing else on this connection. So the answer does not wait
    ///
    /// - if the client has to settle messages first, because it holds too many,
    /// - so long that the client runs out of time for the messages that it holds,
    /// - while the answers to earlier requests are not sent yet.
    ///
    /// A long answer is sent in parts ([`Answer`]). If the client takes them so slowly that it would run out of time for the
    /// first messages, the answer ends early ([`Engine::end_of_answer`]).
    ///
    /// # Errors
    /// [`SessionError::EngineFatal`] or [`SessionError::ActorGone`]. If the messages cannot be read for another reason, an
    /// `Err` ends the answer instead of the `FlowEnd`, unless there is something in the answer already. Then the next
    /// request gets the `Err`, because a client that gets one does not look at the rest of the answer.
    fn deliver<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        wanted: Wanted,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let grant = self.grant(engine, &wanted)?;
        let answer = GroupAnswer {
            wanted,
            grant,
            found: 0,
            delivered: 0,
            bytes: 0,
            run: StagedRun::new(),
            until: None,
        };
        self.answer_group(engine, answer, out)
    }

    /// Goes on with the answer to a Flow or a Fetch. See [`Answer`].
    fn answer_group<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        mut answer: GroupAnswer,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        // This is real time, not that of the engine's clock.
        let started = Instant::now();
        loop {
            let can_wait = started.elapsed() < answer.wanted.patience;
            match self.drain(engine, &mut answer, can_wait, out)? {
                Drained::Failed => return Ok(()),
                Drained::Enough => break,
                Drained::Paused => {
                    // The client gets something now, so the answer does not wait for more after that.
                    answer.wanted.patience = Duration::ZERO;
                    if answer.until.is_none() {
                        answer.until = Some(engine.with(|e| e.end_of_answer())?);
                    }
                    self.unfinished = Some(Answer::Group(answer));
                    return Ok(());
                }
                Drained::Nothing(waiter) => {
                    let elapsed = started.elapsed();
                    let patience = &mut answer.wanted.patience;
                    *patience = elapsed.saturating_add(waiter.limit()).min(*patience);
                    waiter.sleep(patience.saturating_sub(elapsed), engine.consume_wait_spin());
                }
            }
        }
        if answer.grant.fills_window && answer.delivered == answer.grant.messages {
            self.credit_keep_up();
        }
        reply(out, FrameType::FlowEnd, &answer.delivered.to_le_bytes());
        Ok(())
    }

    /// How much a client can get with one answer. That is what it wants, unless one of these leaves less room:
    ///
    /// - the window of the connection ([`Session::credit_window`]), of which the messages that it holds take up a part,
    /// - the limit that falls when consumers do not keep up (#69), if the operator has set one,
    /// - the byte budget of the connection (#275).
    ///
    /// The window of the group ([`crate::engine::EngineConfig::max_in_flight`]) can leave even less. The engine finds
    /// nothing more then.
    fn grant<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        wanted: &Wanted,
    ) -> Result<Grant, SessionError> {
        let window = self.credit_window(engine)?;
        let ceiling = self.credit_ceiling(engine)?;
        let or_all = |bytes| if bytes == 0 { u64::MAX } else { bytes };
        let budget = or_all(self.credit_ceiling_bytes(engine)?);
        let (wanted, wanted_bytes) = (wanted.messages, or_all(wanted.bytes));
        let member = self.member_id.0;
        let grant = self.with_group(engine, move |e, group| {
            let held = e.held_by(group, member);
            let left = window.saturating_sub(held.messages);
            let messages = wanted.min(left);
            let limit = e.egress_grant_within(ceiling);
            if limit < messages && held.messages >= limit {
                // It wants more than the limit although it already holds that much. So it does not keep up.
                e.egress_falling_behind();
            }
            let messages = messages.min(limit);
            Grant {
                messages,
                bytes: budget.saturating_sub(held.bytes).min(wanted_bytes),
                fills_window: wanted >= left && messages > 0,
            }
        })?;
        Ok(grant)
    }

    /// Adds what is ready to the answer, up to the limits and as much as should be sent at once. If there is nothing, not even
    /// a notice, the client `can_wait` for something.
    fn drain<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        answer: &mut GroupAnswer,
        can_wait: bool,
        out: &mut Vec<u8>,
    ) -> Result<Drained, SessionError> {
        let began = out.len();
        let spans = engine.span_sink();
        // A client that knows batches gets messages that follow each other in one frame (#546). They wait in `run` until
        // something else comes, or the next one would be too much for a batch. A batch has the messages as they are
        // stored, so there is a compressed one in it only if the client can read it (#1066).
        let is_batched = self.tierw_batchable();
        let reads_compressed = self.compressed_delivery_enabled;
        let batch_bytes = self
            .portions
            .part_within(self.credit_ceiling_bytes(engine)?);
        let fits_a_batch = |record: &OwnedRecord| {
            let can_be_read = reads_compressed || !record.flags.contains(RecordFlags::COMPRESSED);
            is_batched && can_be_read && record.encoded_len() <= batch_bytes
        };
        let end = answer.wanted.deadline.into_iter().chain(answer.until).min();
        let mut scratch = Vec::new();
        let mut quiet_until = answer.wanted.deadline;
        while answer.found < answer.grant.messages {
            if self.has_enough_to_send(began, out) {
                return Ok(Drained::Paused);
            }
            // The size of a message is only known when it is already leased. So the last message can go over the limit,
            // and a client that holds nothing gets a message of any size.
            if answer.bytes >= answer.grant.bytes {
                break;
            }
            let run = &mut answer.run;
            let can_wait = can_wait && out.is_empty() && run.is_empty();
            let (found, waiter) = self.poll_next(engine, end, &mut quiet_until, can_wait)?;
            let found = match found {
                Ok(found) => found,
                Err(e) if e.is_fatal() => {
                    reply_err(out, "fatal storage error");
                    return Err(SessionError::EngineFatal(e));
                }
                Err(e) => {
                    self.log_failed_fetch(engine, &e)?;
                    if answer.found > 0 {
                        break;
                    }
                    reply_err(out, "fetch failed");
                    return Ok(Drained::Failed);
                }
            };
            let extends_run = match &found {
                Poll::Message(d) => {
                    let bytes = run.bytes.saturating_add(d.record.encoded_len());
                    let follows = d.offset.get() == run.next_offset();
                    follows && fits_a_batch(&d.record) && bytes <= batch_bytes
                }
                _ => false,
            };
            if !extends_run {
                // The client gets everything in the order in which it was found.
                let sent = self.flush_run(engine, run, out)?;
                answer.delivered = answer.delivered.saturating_add(sent);
            }
            match found {
                Poll::Message(d) => {
                    answer.found += 1;
                    let (record, token) = (d.record, d.token);
                    let (offset, generation) = (d.offset.get(), token.generation);
                    let message = deliver_body(&record, offset, generation);
                    let size = self
                        .payload_len_for_client(&message)
                        .saturating_add(message.key.len())
                        .saturating_add(message.headers.len());
                    let is_staged = fits_a_batch(&record);
                    if !is_staged {
                        if self.send_message(&message, out).is_err() {
                            // It comes again when its time is over. Another client of the group may be able to read it.
                            self.with_group(engine, move |e, group| {
                                e.mark_undelivered(group, &token);
                            })?;
                            continue;
                        }
                        answer.delivered = answer.delivered.saturating_add(1);
                    }
                    if let Some(sink) = &spans {
                        emit_consume_span(sink, &record.headers);
                    }
                    let size = u64::try_from(size).unwrap_or(u64::MAX);
                    answer.bytes = answer.bytes.saturating_add(size);
                    if is_staged {
                        if run.is_empty() {
                            run.begin(offset, generation);
                        }
                        run.push(record, generation);
                    }
                }
                Poll::Idle => match waiter {
                    Some(waiter) => return Ok(Drained::Nothing(waiter)),
                    None => break,
                },
                // There is more to look at, but the client should not wait any longer for its answer.
                Poll::Passed => break,
                notice => {
                    answer.found += 1;
                    self.send_notice(&notice, &mut scratch, out);
                }
            }
        }
        let sent = self.flush_run(engine, &mut answer.run, out)?;
        answer.delivered = answer.delivered.saturating_add(sent);
        Ok(Drained::Enough)
    }

    /// Tells the client about messages that it does not get, and that its group does not wait for any more.
    fn send_notice(&self, notice: &Poll, scratch: &mut Vec<u8>, out: &mut Vec<u8>) {
        match notice {
            // The group has given up on this message (#63).
            Poll::Parked { offset, .. } => {
                let body = DeadLetterBody {
                    offset: offset.get(),
                    reason: DEAD_LETTER_MAX_DELIVER,
                };
                scratch.clear();
                encode_dead_letter(&body, scratch);
                reply(out, FrameType::DeadLetter, scratch);
            }
            // These messages were deleted before the group got to them (#82, #84).
            Poll::Truncated {
                earliest_retained,
                skipped,
            } => self.emit_truncation(out, scratch, earliest_retained.get(), *skipped),
            // Later messages with the same keys have replaced these (#337).
            Poll::Compacted { from, to } => {
                Self::emit_compaction(out, scratch, from.get(), to.get());
            }
            // The filter of the group does not match these (#594).
            Poll::Filtered { from, to } => {
                Self::emit_filtered_gap(out, scratch, from.get(), to.get());
            }
            Poll::Damaged(gap) => self.emit_damage(out, scratch, gap),
            Poll::Message(_) | Poll::Idle | Poll::Passed => {}
        }
    }

    /// Handles a Tier-S STREAMING fetch (the tag-24 `StreamFetch` frame, #544 / M1-I7): the
    /// consumer-managed-offset consume mode. The body carries the consumer's OWN `start_offset` plus
    /// the batch caps; the broker serves a CONTIGUOUS run of records `[start_offset, ...)` off the
    /// durable, flushed prefix with NO lease grant and NO per-record cursor write — exactly the
    /// per-record cost the Tier-W `Fetch`/`Flow` path pays and Tier-S removes. The records ride the
    /// SAME `Deliver` frames the Tier-W path uses, terminated by one `FlowEnd` carrying the delivered
    /// count, so the response is byte-for-byte a Flow/Fetch response past the request frame. But there
    /// is no lease to track; the consumer acks by offset via the periodic `StreamCommit`.
    ///
    /// At-least-once holds BY CONSTRUCTION: the consumer drives the offset, so a crash/reconnect simply
    /// re-fetches from its last committed offset and the uncommitted span redelivers. The engine
    /// rejects a streaming fetch on a non-streaming group (the group must be declared streaming via
    /// `set_streaming_in`), which surfaces here as a recoverable `Err`. The `Deliver` frame's
    /// `generation` field is sent as `0` because there is no lease/fence on this path; a streaming
    /// consumer commits by offset, not by fencing token.
    #[allow(clippy::too_many_lines)]
    fn handle_stream_fetch<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(req) = decode_stream_fetch(body) else {
            reply_err(out, "malformed stream-fetch body");
            return Ok(());
        };
        // Bound the batch by the negotiated per-consumer AUTO-TUNED credit WINDOW and byte budget,
        // exactly as the Tier-W Fetch does (#292/#275/#552), so a generous max_records/max_bytes never
        // lets one fetch run away. Tier-S holds no leases, so the window is the standing PER-FETCH cap
        // (a streaming consumer's "in-flight" is whatever it has read-but-not-committed, which it tracks
        // itself) — but it is ALSO the loopback floor: with a fixed 64-record per-fetch cap, a fast/
        // loopback streaming consumer is pinned at 64/RTT (the #464/#532 floor). The window AUTO-TUNES:
        // a streaming consumer that keeps pulling full window-bound batches grows it toward the ceiling,
        // filling the pipe. The byte budget (`max_bytes` below) stays the firm bound on bytes-per-fetch.
        let credit_window = self.credit_window(engine)?;
        let ceiling_bytes = self.credit_ceiling_bytes(engine)?;
        // The number of records to serve: the client's request clamped to the per-consumer credit
        // window. A request of 0 (or a 0 window) serves nothing and replies an empty batch.
        let mut want = req.max_records.min(credit_window) as usize;
        // COUNT-BOUND keep-up: the consumer asked for at least the whole window, so the window (not
        // `max_records`) capped this fetch. If it then returns a FULL window's worth, the consumer is
        // keeping up and could pull more per RTT, so the auto-tune grows toward the ceiling.
        let window_was_binding = req.max_records >= credit_window && credit_window > 0;
        // The byte cap: the smaller of the negotiated per-consumer byte budget and the client's
        // requested max_bytes (each `0` meaning unbounded), passed to the engine read as the contiguous
        // read's byte bound. `None` means unbounded (only the record count binds).
        let max_bytes = match min_budget(ceiling_bytes, req.max_bytes) {
            0 => None,
            cap => Some(usize::try_from(cap).unwrap_or(usize::MAX)),
        };
        let mut start = Offset::new(req.start_offset);
        // SEEK-BY-TIME (#772): when the fetch carries a start and/or end time, resolve them to log
        // offsets off the sparse `.tindex` BEFORE the read. `start_time` (when present) takes
        // PRECEDENCE over `start_offset` — it resolves its OWN start offset — and `end_time` resolves
        // to an EXCLUSIVE end-offset bound. A time-bounded fetch resolves on the LOCAL/leader engine
        // (not the follower read plane), and when an end bound is present it is served per-record so
        // the end offset is enforced exactly (the raw batch path stays byte-identical for offset-only
        // fetches). An offset-only fetch skips all of this and is unchanged on the wire.
        let has_time = req.start_time_ms.is_some() || req.end_time_ms.is_some();
        let mut end_offset: Option<Offset> = None;
        if has_time {
            let (st, et) = (req.start_time_ms, req.end_time_ms);
            let (stream, group) = (self.stream.clone(), self.subscription.clone());
            // #811 C2: resolve the seek-by-time bounds on the target stream's OWN shard.
            let shard = crate::actor::shard_of(&stream, engine.shard_count());
            match engine.with_on_shard(shard, move |e| {
                e.stream_resolve_time_in_stream(&stream, &group, st, et)
            })? {
                Ok((resolved_start, resolved_end)) => {
                    if let Some(rs) = resolved_start {
                        start = rs;
                    }
                    end_offset = resolved_end;
                }
                Err(e) if e.is_fatal() => {
                    reply_err(out, "fatal storage error");
                    return Err(SessionError::EngineFatal(e));
                }
                Err(e) => {
                    // A wrong-mode / unknown-stream reject is a client-visible recoverable error
                    // (the Err frame is the terminator); keep the connection open, send no FlowEnd.
                    reply_err_coded(out, e.code().as_str(), &e.to_string());
                    return Ok(());
                }
            }
            // Bound the window by the exclusive end offset: deliver at most the records in
            // `[start, end)`. The per-record path additionally enforces the bound per record (exact
            // for a compacted/sparse segment), so the count cap plus the guard match a full-scan
            // filter by time.
            if let Some(end) = end_offset {
                let span = end.get().saturating_sub(start.get());
                want = want.min(usize::try_from(span).unwrap_or(usize::MAX));
            }
        }
        let part_bytes = self.portions.part_within(ceiling_bytes);
        let window = Window::new(start, want, max_bytes).in_parts_of(part_bytes);
        let answer = StreamAnswer {
            rest: Some(window),
            end: end_offset,
            max_bytes,
            full_at: window_was_binding.then_some(credit_window),
            // NAMED streams (#681 follow-up) are NOT in the cluster follower-read plane (that plane is the DEFAULT
            // stream / DEFAULT_PARTITION concern), so only the default stream consults it. A time-bounded fetch
            // resolves on the LOCAL/leader engine, as said above.
            is_from_copy: self.stream.is_empty() && !has_time,
            delivered: 0,
            bytes: 0,
            unsent: None,
        };
        self.answer_stream(engine, answer, out)
    }

    /// Goes on with the answer to a streaming fetch. See [`Answer`].
    fn answer_stream<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        mut answer: StreamAnswer,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        let began = out.len();
        while let Some(window) = answer.rest {
            if self.has_enough_to_send(began, out) {
                self.unfinished = Some(Answer::Stream(answer));
                return Ok(());
            }
            answer.rest = None;
            if answer.is_from_copy {
                if self.send_part_of_copy(engine, window, &mut answer, out) {
                    continue;
                }
                // Not any more. What this node has itself can differ from what the client has got so far.
                if window.is_rest {
                    break;
                }
                answer.is_from_copy = false;
            }
            match self.send_part(engine, window, &mut answer, out)? {
                Ok(()) => {}
                // A client that gets an error does not look at the messages before it. The next fetch gets the error.
                Err(_) if window.is_rest => break,
                Err(e) if e.is_fatal() => {
                    // It wedges every future op, so end the session rather than masquerade it as a transient
                    // rejection (matching the Fetch/cumulative-ack paths).
                    reply_err(out, "fatal storage error");
                    return Err(SessionError::EngineFatal(e));
                }
                Err(e) => {
                    // The wrong-mode reject (a non-streaming group) and an out-of-range start are client-visible,
                    // recoverable rejections: surface the engine's typed reason and keep the connection open. Do NOT
                    // also send a FlowEnd (the Err is the terminator), matching the Fetch error path.
                    self.log_failed_fetch(engine, &e)?;
                    reply_err_coded(out, e.code().as_str(), &e.to_string());
                    return Ok(());
                }
            }
        }
        // CREDIT AUTO-TUNE keep-up (#552) on the lease-FREE Tier-S path: the consumer was window-bound
        // and the broker returned a FULL window's worth of records, so the consumer can pull more per
        // RTT: grow the window toward the ceiling. This is THE removal of the 64/RTT loopback floor for
        // the streaming default: each successive full fetch grows the per-fetch window, so a fast
        // consumer's steady-state per-fetch size climbs from 64 toward the ceiling. A short batch (the
        // log ran dry) leaves `delivered < window`, so a caught-up consumer does not over-grow.
        if answer.full_at.is_some_and(|full| answer.delivered >= full) {
            self.credit_keep_up();
        }
        answer.finish(began, out);
        Ok(())
    }

    /// Reads the next part of a streaming answer with ONE actor round-trip, and adds it to the answer. That is the heart
    /// of the Tier-S win versus the N per-record round-trips the Tier-W poll loop makes. The engine reads off the shared
    /// durable read path, claims no lease, and writes no cursor.
    ///
    /// A consumer that advertised the `DeliverBatch` capability (#541) takes the RAW-FRAMED batch path: a contiguous run
    /// ships as `DeliverBatch`es (the on-disk frame bytes verbatim), with no broker re-encode of the sealed run. When
    /// this connection is `splice_enabled` (#1034 / #658: a plaintext wire on a Linux build with the operator's zero-copy
    /// toggle on), their bodies are delivered by `sendfile(2)`. The bytes on the wire are the same. A consumer that cannot
    /// read compressed messages (#1066) does not get that: only a copy of them can be decompressed. The same goes for
    /// numbered messages (#638), because no client gets their marks: they are copied without them.
    ///
    /// Any other consumer gets N per-record `Deliver` frames. So does a time-bounded fetch with an EXCLUSIVE end offset,
    /// so that the end bound is enforced exactly per record (including over a compacted/sparse segment, #772).
    ///
    /// The inner error is that of the engine. Then nothing was added.
    fn send_part<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        window: Window,
        answer: &mut StreamAnswer,
        out: &mut Vec<u8>,
    ) -> Result<Result<(), EngineError>, SessionError> {
        // The NAMED stream this streaming fetch targets (#681 follow-up), `""` for the DEFAULT stream.
        let (stream, group) = (self.stream.clone(), self.subscription.clone());
        let member = self.member_id.0;
        // #811 C2: serve the contiguous batch from the target stream's OWN shard (default: shard 0).
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        if !self.deliver_batch_enabled || answer.end.is_some() {
            let batch = engine.with_on_shard(shard, move |e| {
                e.stream_fetch_in_stream(&stream, &group, member, window)
            })?;
            return Ok(batch.map(|batch| self.send_records(&batch, window, answer, out)));
        }
        #[cfg(target_os = "linux")]
        if self.splice_enabled && self.compressed_delivery_enabled {
            let batch = engine.with_on_shard(shard, move |e| {
                e.stream_fetch_fd_in_stream(&stream, &group, member, window)
            })?;
            return Ok(batch.map(|batch| self.send_spliced_batch(batch, window, answer, out)));
        }
        let batch = engine.with_on_shard(shard, move |e| {
            e.stream_fetch_raw_in_stream(&stream, &group, member, window)
        })?;
        Ok(batch.map(|batch| self.send_raw_batch(&batch, window, answer, out)))
    }

    /// CLUSTER FOLLOWER-READ over the wire (#735, half B): if this node FOLLOWS the partition, it serves the
    /// Tier-S streaming fetch from its OWN follower read plane via the #723 read-consistency tiers,
    /// fail-closed by the SAFE committed watermark `min(own_flushed, known_committed_hw)`, so a follower
    /// NEVER serves a record past the committed bar (CRAQ committed reads off a replica). This is the
    /// lease-FREE, cursor-FREE Tier-S contract, which is exactly the stateless follower-read shape (the
    /// follower serves via the read plane and never writes, single-writer preserved).
    ///
    /// Adds the next part of the answer, or returns `false` if this node does not follow the partition. SINGLE-NODE /
    /// no-cluster, that is a cheap default (no gate).
    fn send_part_of_copy<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &self,
        engine: &E,
        window: Window,
        answer: &mut StreamAnswer,
        out: &mut Vec<u8>,
    ) -> bool {
        let (max_records, max_bytes) = window.limits();
        let read = engine.cluster_follower_consume(
            crate::cluster::client_ack::DEFAULT_PARTITION,
            ReadTier::FollowerCommitted,
            window.start,
            max_records,
            Some(max_bytes),
        );
        match read {
            None => return false,
            Some(FollowerReadOutcome::Served(read)) => {
                let (run, size) = (&read.run, Size::of_run(&read.run));
                if window.has_room_for(size.bytes) {
                    // One read only returns messages of one segment, and only an empty one shows where the copy ends.
                    answer.rest = window.after(size, run.next_offset);
                    self.send_run(run, &[], window, Size::default(), answer, out);
                }
            }
            // A read above the safe watermark gets nothing: never a speculative, unconfirmed serve.
            // The client reads again. (Asking the leader over the wire is the flagged follow-up.)
            Some(FollowerReadOutcome::ConfirmWithLeader { .. }) => {}
        }
        true
    }

    /// The shared compressed-delivery gate (#1066): given whether the consumer advertised it can decode
    /// a compression-codec-encoded delivery, returns the `(wire_flags, wire_payload)` to put on the
    /// `Deliver` frame, or `None` when the record cannot be safely delivered (never ship a bad byte).
    ///
    /// - A CAPABLE consumer, or an UNCOMPRESSED record, is the PASSTHROUGH: the stored flags and a
    ///   borrowed payload go on the wire verbatim — zero copy, zero codec CPU, byte-for-byte today's
    ///   behavior (the common case, and every record on a `--compression none` broker).
    /// - A NON-capable consumer receiving a stored-COMPRESSED record is the #1066 FIX: the payload is
    ///   DECOMPRESSED here and the `COMPRESSED` bit is cleared, so the consumer receives the plain
    ///   produced payload it can actually read, never the descriptor bytes it would mis-decode. The
    ///   default build is dict-free lz4, so [`NoDictionaries`] resolves every default-codec record; a
    ///   decode failure (e.g. a zstd-with-dictionary record on an opt-in build, whose dictionary this
    ///   dict-free resolver cannot supply) gives `None`, so the consumer never gets bytes that it cannot
    ///   decode. It is NEVER silent corruption.
    fn deliver_encoding_for(
        capable: bool,
        flags: u8,
        payload: &[u8],
    ) -> Option<(u8, Cow<'_, [u8]>)> {
        let rf = RecordFlags::from_bits(flags);
        if capable || !rf.contains(RecordFlags::COMPRESSED) {
            return Some((flags, Cow::Borrowed(payload)));
        }
        let plain =
            decompress_payload(rf, payload, &NoDictionaries, DEFAULT_MAX_DECOMPRESSED_BYTES)
                .ok()?;
        Some((flags & !RecordFlags::COMPRESSED.bits(), Cow::Owned(plain)))
    }

    /// Adds a part of a streaming answer to it as N per-record `Deliver` frames.
    fn send_records(
        &self,
        batch: &StreamBatch,
        window: Window,
        answer: &mut StreamAnswer,
        out: &mut Vec<u8>,
    ) {
        let size = self.send_gap(batch.gap.as_ref(), out);
        // SEEK-BY-TIME exclusive end bound (#772): stop before the first record at or past the resolved end
        // offset, so a `[start_time, end_time]` replay delivers exactly the records in the time window (exact
        // even over a compacted/sparse segment where the count cap alone would over-read).
        let is_wanted = |r: &OwnedRecord| answer.end.map_or(true, |end| r.offset < end);
        let wanted = &batch.records[..batch.records.partition_point(is_wanted)];
        let is_all = wanted.len() == batch.records.len();
        answer.rest = batch.rest.filter(|_| is_all);
        self.send_streamed(answer, window, size, wanted.iter().map(streamed), out);
    }

    /// Tells the client about the damaged messages that its answer begins after, and returns how much of the answer's window
    /// this takes up.
    fn send_gap(&self, gap: Option<&DamageGap>, out: &mut Vec<u8>) -> Size {
        if let Some(gap) = gap {
            self.emit_damage(out, &mut Vec::new(), gap);
        }
        Size {
            notices: usize::from(gap.is_some()),
            ..Size::default()
        }
    }

    /// Adds the messages of a raw run and those that follow it to a streaming answer, each in a frame of its own. `size` is
    /// what the answer has got from `window` before them.
    fn send_run(
        &self,
        run: &RawByteRun,
        tail: &[OwnedRecord],
        window: Window,
        size: Size,
        answer: &mut StreamAnswer,
        out: &mut Vec<u8>,
    ) {
        let mut messages: Vec<_> = messages_in(run).collect();
        if messages.len() as u64 == run.record_count {
            messages.extend(tail.iter().map(streamed));
        } else {
            // A damaged message ends the run. Then the answer ends, too, and the next fetch starts with that message.
            answer.rest = None;
        }
        self.send_streamed(answer, window, size, messages, out);
    }

    /// Adds a materialized [`StreamRawBatch`] to a streaming answer (the COPY path): the contiguous SEALED prefix as ONE
    /// `DeliverBatch` frame whose body is the on-disk frame bytes VERBATIM (but without the marks of numbered
    /// messages), then the ACTIVE-tail remainder
    /// as per-record `Deliver`s. If there are compressed records in the prefix and the consumer cannot read
    /// them (#1066), or the prefix is one record that is too large for a batch, all records go out as
    /// `Deliver`s. The `sendfile(2)` path uses this as its copy-fallback, too (#1034), so the framing has one
    /// source of truth.
    ///
    /// CRC integrity is end-to-end: the client verifies each record's header/body CRC, and nobody has computed the body's
    /// since the message was stored, also not for one that loses its mark here
    /// ([`ironbus_core::codec::append_without_producer`]).
    fn send_raw_batch(
        &self,
        batch: &StreamRawBatch,
        window: Window,
        answer: &mut StreamAnswer,
        out: &mut Vec<u8>,
    ) {
        let StreamRawBatch { raw, tail, .. } = batch;
        let mut size = self.send_gap(batch.gap.as_ref(), out);
        answer.rest = batch.rest;
        let header = DeliverBatchHeader {
            first_offset: raw.first_offset.get(),
            // No lease, no fence: a streaming batch carries generation 0, exactly as the per-record
            // streaming `Deliver`. The consumer commits by offset (StreamCommit).
            generation: 0,
            // The record_count is bounded by the window (a u32 on the wire), so this conversion never
            // truncates a real batch; saturate defensively rather than wrap.
            record_count: u32::try_from(raw.record_count).unwrap_or(u32::MAX),
        };
        let is_compressed = raw.flags.contains(RecordFlags::COMPRESSED);
        let can_be_read = self.compressed_delivery_enabled || !is_compressed;
        // A zero-record run is NOT framed (no empty batch on the wire). Any other one is framed DIRECTLY into
        // `out` in one pass (#812): the zero-copy `raw.bytes` segment slice is copied exactly once. Without the
        // marks it only gets shorter, so there is room for it if there is room for what is stored.
        if can_be_read && raw.record_count > 0 && answer.has_room_for(raw.bytes.len()) {
            let write = |out: &mut Vec<u8>| raw.append_without_producers(out);
            if let Ok(bytes) = encode_deliver_batch_frame_with(&header, write, out) {
                answer.add(header.record_count, bytes);
                size.messages = Size::of_run(raw).messages;
                size.bytes = bytes;
                self.send_streamed(answer, window, size, tail.iter().map(streamed), out);
                return;
            }
        }
        self.send_run(raw, tail, window, size, answer, out);
    }

    /// The Linux `sendfile(2)` zero-copy sibling of [`Session::send_raw_batch`] (#1034 / #658): writes ONLY the
    /// `DeliverBatch` frame HEADER into `out` and records a [`SpliceDirective`] (the segment byte range whose
    /// body the server splices at `out.len()`), so the batch body never enters `out`. The ACTIVE-tail remainder
    /// frames per-record exactly as the copy path. When the fd path is not available for the window
    /// (encryption / compacted / remote / no-fd / unindexed tail / numbered messages), the engine returns [`StreamFdBatch::Copy`],
    /// and that is sent by the copy path. The two are byte-identical on the wire; the client is oblivious.
    #[cfg(target_os = "linux")]
    fn send_spliced_batch(
        &mut self,
        batch: StreamFdBatch,
        window: Window,
        answer: &mut StreamAnswer,
        out: &mut Vec<u8>,
    ) {
        let StreamFdBatch::Fd {
            holder,
            file_offset,
            len,
            first_offset,
            record_count,
            tail,
            next_offset: _,
            gap,
            rest,
        } = batch
        else {
            if let StreamFdBatch::Copy(batch) = batch {
                self.send_raw_batch(&batch, window, answer, out);
            }
            return;
        };
        let mut size = self.send_gap(gap.as_ref(), out);
        let header = DeliverBatchHeader {
            first_offset: first_offset.get(),
            generation: 0,
            record_count: u32::try_from(record_count).unwrap_or(u32::MAX),
        };
        // Write only the fixed frame HEADER into `out`, then record the splice so the server writes the body
        // straight from the page cache at `out.len()`. The framed length accounts for the spliced `len` body, so
        // the wire frame is byte-identical to the copy path's `encode_deliver_batch_frame`. The engine reports
        // an empty run, and one that does not fit into a frame, as `Copy`.
        let framed = ironbus_proto::message::encode_deliver_batch_frame_header;
        if framed(&header, len, out).is_err() {
            answer.unsent = Some((header.first_offset, NotSent::TooLarge));
            return;
        }
        self.pending_splices.push(SpliceDirective {
            out_pos: out.len(),
            holder,
            file_offset,
            len,
        });
        answer.rest = rest;
        answer.add(header.record_count, len);
        size.messages = usize::try_from(record_count).unwrap_or(usize::MAX);
        size.bytes = len;
        self.send_streamed(answer, window, size, tail.iter().map(streamed), out);
    }

    /// Handles a Tier-S periodic CUMULATIVE COMMIT (the tag-25 `StreamCommit` frame, #544 / M1-I7):
    /// advances the named streaming group's committed cursor up to the body's exclusive `up_to` offset,
    /// the consumer's durability checkpoint. The body carries its own group name (like `CumulativeAck`),
    /// so a streaming consumer drives it on any group it owns. The engine enforces the contract: only a
    /// group MARKED streaming accepts the verb (a Tier-W or broadcast group is rejected with the
    /// work-group error), `up_to` is validated against the durable head and the earliest-retained
    /// offset, and a re-commit is an idempotent no-op success. Because Tier-S holds no leases, the
    /// commit only advances the watermark (it frees retention and stops any redeliver below it). A
    /// success replies the generic body-less `Ok` (matching `CumulativeAck`); a rejection replies a
    /// typed `Err`; a fatal engine error ends the session.
    fn handle_stream_commit<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(commit) = decode_stream_commit(body) else {
            reply_err(out, "malformed stream-commit body");
            return Ok(());
        };
        let Ok(group) = core::str::from_utf8(commit.group) else {
            reply_err(out, "stream-commit group name must be valid UTF-8");
            return Ok(());
        };
        // #1170 (ITEM 4): reject a `/` in the client group name at this ingress too, uniformly.
        if reject_delimited_group_name(group.as_bytes(), out) {
            return Ok(());
        }
        let group = self.group_here(group);
        let up_to = Offset::new(commit.up_to);
        // Route by stream (#681 follow-up): a NAMED-stream streaming consumer commits its OWN per-stream
        // cursor via `stream_commit_in_stream`; the DEFAULT stream (`self.stream` empty) routes to
        // `stream_commit_in` BYTE-FOR-BYTE (the engine method dispatches on the empty name).
        let stream = self.stream.clone();
        // #811 C2: advance the named stream's streaming cursor on its OWN shard (default → shard 0).
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        match engine.with_on_shard(shard, move |e| {
            e.stream_commit_in_stream(&stream, &group, up_to)
        })? {
            // A committed (or idempotent no-op) streaming commit: the generic body-less success. There
            // is no per-connection lease to release (Tier-S grants none).
            Ok(()) => {
                reply(out, FrameType::Ok, &[]);
                Ok(())
            }
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                Err(SessionError::EngineFatal(e))
            }
            // The wrong-mode reject and the out-of-range reject are client-visible, recoverable
            // rejections: surface the engine's typed reason and keep the connection open.
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                Ok(())
            }
        }
    }

    /// Emits the in-band advisory for a `Poll::Truncated` skip: a consumer that negotiated the
    /// gap-marker capability (#346) gets the richer, consumer-visible `GapMarker` (tag 21) for the
    /// skipped span `[from, to)` where `to == earliest_retained` (delivery resumes at the oldest
    /// record still present) and `from == earliest_retained - skipped` (where the cursor was), reason
    /// TRIMMED (the disk-full drop-oldest reap) with `bytes_skipped == 0` (a force-reap trim is
    /// byte-untracked: the span is reported by its record count `to - from`, matching the recovery-side
    /// `loss-report.v1` convention). A consumer WITHOUT the capability gets the legacy `Truncated`
    /// (tag 18) instead, so the two NEVER double-signal and an old consumer is never sent the new tag.
    fn emit_truncation(
        &self,
        out: &mut Vec<u8>,
        frame_body: &mut Vec<u8>,
        earliest_retained: u64,
        skipped: u64,
    ) {
        // `frame_body` is the caller's reusable per-batch scratch (#826): clear (retaining capacity)
        // before encoding this advisory, exactly as the per-record delivery path does.
        frame_body.clear();
        if self.gap_marker_enabled {
            let to = earliest_retained;
            let from = to.saturating_sub(skipped);
            encode_gap_marker(
                &GapMarkerBody {
                    from,
                    to,
                    bytes_skipped: 0,
                    reason: gap_reason::TRIMMED,
                },
                frame_body,
            );
            reply(out, FrameType::GapMarker, frame_body);
        } else {
            encode_truncated(
                &TruncatedBody {
                    earliest_retained,
                    skipped,
                },
                frame_body,
            );
            reply(out, FrameType::Truncated, frame_body);
        }
    }

    /// Emits the consumer-visible `GapMarker` (tag 21) for a KEY-COMPACTION hole (#337, #411): the
    /// half-open span `[from, to)` was removed by compaction (a later record for the same key
    /// superseded those offsets), so they are PERMANENTLY ABSENT mid-stream while the surrounding
    /// segment is present. This is the COMPACTED twin of [`Session::emit_truncation`]'s TRIMMED case:
    /// same delivery path, same frame, only the `reason` differs (`COMPACTED` vs `TRIMMED`), so the
    /// distinct cause is correct on the wire. `bytes_skipped` is `0` (a compaction hole is reported by
    /// its record-count span `to - from`, not a byte total, matching the trim convention and the
    /// already-frozen `loss-report.v1` field). The caller only invokes this for a gap-marker-capable
    /// consumer; a non-capable consumer silently advances (a compacted hole is not a loss, so it gets
    /// NO frame and never the legacy `Truncated`), so the two never double-signal. The capability gate
    /// lives at the call site (the per-poll loop), so this carries no `&self` state.
    fn emit_compaction(out: &mut Vec<u8>, frame_body: &mut Vec<u8>, from: u64, to: u64) {
        // `frame_body` is the caller's reusable per-batch scratch (#826): clear (retaining capacity)
        // before encoding, matching the per-record delivery path.
        frame_body.clear();
        encode_gap_marker(
            &GapMarkerBody {
                from,
                to,
                bytes_skipped: 0,
                reason: gap_reason::COMPACTED,
            },
            frame_body,
        );
        reply(out, FrameType::GapMarker, frame_body);
    }

    /// Emits ONE coalesced FILTERED-skip gap marker (#594): a per-subject filtered consumer skipped
    /// every offset in `[from, to)` because their stored subjects did not match the group filter (or
    /// they carried no stored subject). Modeled byte-for-byte on [`Session::emit_compaction`] — the
    /// same reusable scratch, the same single `GapMarker` frame, but with `reason = FILTERED`. Like
    /// `emit_compaction` the gate is at the CALL site: a consumer that has not negotiated gap markers
    /// and filtering takes the silent advance (the records are filtered either way, it just sees no marker).
    /// A subject of another tenant is always filtered, also for a client that does not know filters.
    /// `bytes_skipped` is `0`, matching the trim/compaction convention (the span is `to - from`).
    fn emit_filtered_gap(out: &mut Vec<u8>, frame_body: &mut Vec<u8>, from: u64, to: u64) {
        frame_body.clear();
        encode_gap_marker(
            &GapMarkerBody {
                from,
                to,
                bytes_skipped: 0,
                reason: gap_reason::FILTERED,
            },
            frame_body,
        );
        reply(out, FrameType::GapMarker, frame_body);
    }

    /// Tells the consumer about damaged messages that it will never receive. One that does not understand
    /// gap markers gets the legacy truncation notice, the only other way to say that messages are gone.
    fn emit_damage(&self, out: &mut Vec<u8>, frame_body: &mut Vec<u8>, gap: &DamageGap) {
        let (from, to) = (gap.from.get(), gap.to.get());
        frame_body.clear();
        if self.gap_marker_enabled {
            encode_gap_marker(
                &GapMarkerBody {
                    from,
                    to,
                    bytes_skipped: gap.bytes,
                    reason: gap_reason::DAMAGED,
                },
                frame_body,
            );
            reply(out, FrameType::GapMarker, frame_body);
        } else {
            encode_truncated(
                &TruncatedBody {
                    earliest_retained: to,
                    skipped: to.saturating_sub(from),
                },
                frame_body,
            );
            reply(out, FrameType::Truncated, frame_body);
        }
    }

    /// Logs a fetch that failed because the log could not be read. The client is only told that it failed.
    fn log_failed_fetch<
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &self,
        engine: &E,
        error: &EngineError,
    ) -> Result<(), SessionError> {
        let reason = match error {
            // The client asked for an offset that is gone.
            EngineError::Storage(StorageError::OffsetOutOfRange { .. }) => return Ok(()),
            EngineError::Storage(e) => e.to_string(),
            _ => return Ok(()),
        };
        let (stream, group) = (self.stream.clone(), self.subscription.clone());
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        engine.with_on_shard(shard, move |e| e.log_failed_fetch(&stream, &group, &reason))?;
        Ok(())
    }

    /// Subscribes this connection to `to`, and answers the client. From then on, it reads that, and has left the group that
    /// it was in. If the engine refuses this, everything stays as it was.
    ///
    /// What the connection holds of its old group goes to others there when its time for it is over.
    fn subscribe_to<F, C, E>(
        &mut self,
        engine: &E,
        to: &Subscription<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError>
    where
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    {
        let (stream, group) = (GroupName::from(to.stream), GroupName::from(to.group));
        let (partition, is_ephemeral) = (to.partition, to.is_ephemeral);
        let filter = to.filter.map(str::to_string);
        let member = self.member_id.0;
        // This is what the client has asked for when it connected (#543).
        let is_streaming = self.default_tier == ConsumeTier::Streaming;
        // The job goes to the actor, so it needs its own copies of the names. They are cheap.
        let (its_stream, its_group) = (stream.clone(), group.clone());
        // #811 C2: the groups of a stream are on its shard.
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        let subscribed = engine.with_on_shard(shard, move |e| {
            let to = Subscription {
                stream: &its_stream,
                partition,
                group: &its_group,
                is_ephemeral,
                is_streaming,
                filter: filter.as_deref(),
            };
            e.subscribe(&to, member)
        })?;
        let part = match subscribed {
            Ok(part) => part,
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                return Ok(());
            }
        };
        if self.stream != stream || self.subscription != group {
            self.leave_group(engine)?;
        }
        self.stream = stream;
        self.subscription = group;
        self.part = part;
        self.is_subscribed = true;
        self.ephemeral_subscription = is_ephemeral;
        reply(out, FrameType::Ok, &[]);
        Ok(())
    }

    /// Leaves the group that this connection has subscribed to, if there is one. This must also happen when the connection
    /// ends. Otherwise, the messages with its keys would wait for it for good, nobody else could join its broadcast group,
    /// and an ephemeral group would never end.
    ///
    /// # Errors
    /// Returns [`SessionError::ActorGone`] if the actor exited before that.
    pub fn leave_group<F, C, E>(&mut self, engine: &E) -> Result<(), SessionError>
    where
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    {
        if std::mem::take(&mut self.is_subscribed) {
            let member = self.member_id.0;
            self.with_group(engine, move |e, group| {
                e.unsubscribe(group.stream, group.name, member);
            })?;
        }
        Ok(())
    }

    /// Whether a client can ask for a group with this name, and for an ephemeral one if it wants that (#771). If not, it
    /// gets the reason.
    fn can_ask_for_group(&self, group: &[u8], is_ephemeral: bool, out: &mut Vec<u8>) -> bool {
        // #1170 (ITEM 4): this is asked before the name is scoped. With a `/`, it could be that of a group of another
        // tenant.
        if reject_delimited_group_name(group, out) {
            return false;
        }
        if is_ephemeral && !self.ephemeral_enabled {
            // An old client must never get such a group without knowing it.
            reply_err(
                out,
                "ephemeral groups not negotiated (set wants_ephemeral_groups)",
            );
            return false;
        }
        if is_ephemeral && group.is_empty() {
            // It is always there.
            reply_err_coded(
                out,
                crate::codes::ErrorCode::ERR_INVALID_GROUP_NAME.as_str(),
                "the default/empty group cannot be ephemeral (name a group)",
            );
            return false;
        }
        true
    }

    /// Subscribes to the default stream of this connection. That is the root log, or for a tenant its own one (#765).
    fn handle_sub<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(group) = core::str::from_utf8(decode_sub(body).group) else {
            reply_err(out, "subscription name must be valid UTF-8");
            return Ok(());
        };
        if !self.can_ask_for_group(group.as_bytes(), false, out) {
            return Ok(());
        }
        let (stream, group) = (self.default_stream(), self.own_group(group));
        self.subscribe_to(engine, &Subscription::to(&stream, &group), out)
    }

    /// Handles a `StreamDeclare` (#588, M2-I10): CREATE-OR-ENSURE a named stream by id, then reply a
    /// body-less `Ok`. Routes to the engine's [`Engine::declare_stream`] (which `declare`s the named
    /// stream in the [`StreamSet`], materializing its independent log + recovery; idempotent). GATED on
    /// the negotiated streams capability and fail-closed: a client that did not advertise
    /// `understands_streams` is refused; a malformed/over-long stream id is a typed `Err`; the EMPTY
    /// name (the default stream, always present) is rejected as a malformed name (the default stream is
    /// never declared this way). Never panics.
    fn handle_stream_declare<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_stream_declare(body) else {
            reply_err(out, "malformed stream-declare body");
            return Ok(());
        };
        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        // The DEFAULT stream is always present and is NEVER declared via the named subtree (#588): an
        // empty id is a malformed name here, not a silent success, so a client cannot conflate the
        // default stream with a named one.
        if stream.is_empty() {
            reply_err(out, "cannot declare the default stream (empty id)");
            return Ok(());
        }
        // #765: SERVER-APPLY the tenant prefix so the engine only ever sees `<tenant>/<name>`.
        let stream = self.tenant_stream(stream).into_owned();
        // #693/#553: the additive `partition_count` + `priority` flag decide the backing. `priority =
        // true` opts the stream into PRIORITY MODE (`P = partition_count` priority lanes, delivered
        // highest-first); otherwise `P <= 1` delegates to the plain single-log declare BYTE-FOR-BYTE and
        // `P > 1` opts into a key-partitioned `PartitionedStream`. All reply a body-less `Ok`
        // (idempotent); a conflict (a different `P`/levels, a cross-mode name, `priority` with `P < 2`)
        // fails closed with the engine's typed reason. The two partitioned modes are mutually exclusive.
        let partition_count = decoded.partition_count;
        let priority = decoded.priority;
        // #811 C2: a declare materializes the named stream's OWN log / partition sub-logs / priority
        // lanes, so route it to `shard_of(stream)` — parity with declare-on-first-produce, which routes
        // there too. Byte-for-byte `with` at K = 1 (`shard_of` → 0).
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        let result = engine.with_on_shard(shard, move |e| {
            if priority {
                e.declare_priority_stream(&stream, partition_count)
            } else {
                e.declare_partitioned_stream(&stream, partition_count)
            }
        })?;
        match result {
            // Idempotent: a first declare (`true`) and a re-declare (`false`) both reply a body-less Ok.
            Ok(_) => reply(out, FrameType::Ok, &[]),
            // A malformed/over-long NAMED name (or a partition/priority conflict) fails closed.
            Err(e) => reply_err_coded(out, e.code().as_str(), &e.to_string()),
        }
        Ok(())
    }

    /// Handles a `StreamInfo` query (#588, M2-I10): reply a `StreamInfo` RESPONSE frame carrying
    /// whether the named stream EXISTS and, if so, its durable head offset. The default stream `""`
    /// always reports `exists = true`. GATED on the negotiated streams capability; a malformed id is a
    /// typed `Err`. Never panics, never declares (a query is read-only).
    fn handle_stream_info<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_stream_info(body) else {
            reply_err(out, "malformed stream-info body");
            return Ok(());
        };
        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        // #765/#1163: a StreamInfo existence/head probe is answered ONLY within the caller's tenant —
        // the client name is prefixed so a client can never probe for another tenant's stream. An
        // imported stream (SUBSCRIBE — a read probe) is answered against the EXPORTER's stream when a
        // matching subscribe-granting export exists; an alias with no such export is a typed reject, so
        // the probe can never be a cross-tenant existence oracle for a stream the caller may not read.
        let stream = match self.resolve_stream_for(stream, crate::tenant::Access::Subscribe) {
            Resolved::Denied => {
                reply_import_not_granted(out);
                return Ok(());
            }
            Resolved::Cross { name, .. } | Resolved::Local(name) => name,
        };
        // One round-trip reads both the existence bit and the durable head: the head is meaningful only
        // when the stream exists, and `stream_head` reports `0` for an unknown/malformed stream (which
        // the response folds with `exists = false`), so the two reads are consistent.
        // #811 C2: `stream_head` reads the named stream's OWN durable log head, state OWNED by
        // `shard_of(stream)`, so route the probe to that stream's shard (the existence bit is read in the
        // same job). Byte-for-byte `with` at K = 1 (`shard_of` → 0).
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        // The head comes first: if the stream is closed right now, that opens it, and shows whether its
        // files are damaged. Then nobody can tell what the stream holds, so the answer is an error.
        let resp = engine.with_on_shard(shard, move |e| {
            let head = e.stream_head(&stream).get();
            let exists = e.stream_exists(&stream);
            let available = e.check_available(&stream);
            available.map(|()| StreamInfoResponseBody { exists, head })
        })?;
        let resp = match resp {
            Ok(resp) => resp,
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                return Ok(());
            }
        };
        let mut resp_body = Vec::new();
        encode_stream_info_response(&resp, &mut resp_body);
        reply(out, FrameType::StreamInfo, &resp_body);
        Ok(())
    }

    /// Handles a `PubTo` (#588, M2-I10): publish to a NAMED stream by id. The stream-id prefix is
    /// stripped here and the verbatim `PubBody` tail is decoded with the UNCHANGED [`decode_pub`] codec,
    /// so the publish body is shared byte-for-byte with the default-stream `Pub`. An EMPTY stream id is
    /// exactly a default-stream publish and is routed to the existing [`Session::handle_pub`] path
    /// (byte-for-byte today's behavior, including the pipelined window). A NAMED stream's append is
    /// routed through the engine's id-routed [`Engine::produce_in_stream`] (which declares-on-first-
    /// produce and commits via the cross-stream group-commit tick), via one actor `with` job so the
    /// covering fsync is the engine's, not a parked window. GATED on the negotiated streams capability;
    /// fail-closed on a malformed prefix or pub body. Never panics.
    ///
    /// SCOPE (#588): this is EXPLICIT-stream-id addressing only. The Level-2 confirm registry, the
    /// CoDel/headroom shed taxonomy, and the pipelined window are the DEFAULT stream's; a named-stream
    /// publish here is Level-1-equivalent (a `PubAck` after the named stream's covering fsync) and rejects an
    /// unsupported ack level. A message with a number from its producer (#638) or a `msg_id` (#33) is stored once.
    /// Ack-levels / Tier-S are the flagged follow-ups (#681 and the #676 scope notes).
    #[allow(clippy::too_many_lines)]
    fn handle_pub_to<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_pub_to(body) else {
            reply_err(out, "malformed pub-to body");
            return Ok(());
        };
        // An EMPTY stream id is a default-stream publish: route the verbatim PubBody tail through the
        // EXISTING default-stream produce path, byte-for-byte (#588 back-compat — a `PubTo("")` is
        // indistinguishable from a plain `Pub` downstream).
        if decoded.stream_id.is_empty() {
            let mut parked = VecDeque::new();
            self.handle_pub(engine, decoded.pub_body, &mut parked, out)?;
            // Flush any Level-0 this one-off subject-routed publish batched before draining (no
            // cross-frame accumulation here), keeping the single total order.
            self.flush_level0(engine)?;
            return drain_parked(engine, self.member_id.0, &mut parked, out);
        }

        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        let Ok(msg) = decode_pub(decoded.pub_body) else {
            reply_err(out, "malformed pub body");
            return Ok(());
        };
        // A named-stream publish is at-least-once Level-1-equivalent this phase: the no-ack (Level-0)
        // and consumer-ack (Level-2) tiers are the default stream's, so a non-Level-1 ack level on a
        // PubTo is refused rather than silently downgraded (the producer must use the default stream for
        // those tiers, or wait for the per-stream ack-level follow-up).
        if !matches!(pub_ack_level(msg.flags), AckLevel::ServerAck) {
            reply_err(
                out,
                "named-stream publish supports only server-ack (level 1) this phase",
            );
            return Ok(());
        }
        // A message that no consumer could get is not stored (#438).
        if let Some(reason) = reason_to_refuse(&msg) {
            reply_err(out, &reason);
            return Ok(());
        }
        // The route below declares the stream on its first message, and commits its log with the cross-stream
        // group-commit tick, so the `PubAck` is ack-implies-durable for the named stream (I2 per stream). The default
        // stream's batched/pipelined produce path is entirely untouched: this is a separate, additive route
        // reached only for a non-empty stream id.
        //
        // #765/#1163: resolve the stream name through the cross-tenant import/export layer (PUBLISH
        // direction). Own case: SERVER-APPLY the caller's tenant prefix. CROSS case (a matching export
        // granted the write): route to the EXPORTER's stream, where the message counts against the
        // EXPORTER's limits. No matching export (or a subscribe-only export): `ERR_IMPORT_NOT_GRANTED`.
        let (stream, importer) =
            match self.resolve_stream_for(stream, crate::tenant::Access::Publish) {
                Resolved::Denied => {
                    reply_import_not_granted(out);
                    return Ok(());
                }
                Resolved::Cross { name, .. } => (name, self.tenant.as_ref()),
                Resolved::Local(name) => (name, None),
            };
        let append = owned_append(&msg, importer, engine.now_monotonic_nanos());
        // #553: the wire PubTo carries an additive PRIORITY byte. It is IGNORED for a non-priority stream, so only a
        // produce to a declared priority stream routes to the record's priority lane.
        publish_and_answer(engine, &stream, b"", decoded.priority, append, out)
    }

    /// Handles a `TxnPrepare` (#640, V2-M8): durably buffer a transactional HALF (prepared) message
    /// targeting a real stream, INVISIBLE to consumers, and ack. The half message survives a restart
    /// as `Prepared` until a `TxnCommit`/`TxnRollback` resolves it. The body carries the txn id + the
    /// target stream + the verbatim `PubBody` payload. Replies a body-less `Ok` on a durable prepare,
    /// or `Err` on a malformed body / over-long id / too-many-prepared. Routes through the single-writer
    /// engine via `engine.with`; never panics, fail-closed at the boundary.
    fn handle_txn_prepare<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(decoded) = decode_txn_prepare(body) else {
            reply_err(out, "malformed txn-prepare body");
            return Ok(());
        };
        // The txn-id wire cap is enforced by the decoder (cap-before-alloc); an empty id is refused
        // here (a half message needs a stable identity to commit/rollback against).
        if decoded.txn_id.is_empty() {
            reply_err(out, "txn_id must not be empty");
            return Ok(());
        }
        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        let Ok(msg) = decode_pub(decoded.pub_body) else {
            reply_err(out, "malformed pub body");
            return Ok(());
        };
        // A message that no consumer could get is not prepared, so it can never be committed (#438, #877).
        if let Some(reason) = reason_to_refuse(&msg) {
            reply_err(out, &reason);
            return Ok(());
        }
        // Build the OWNED half message (the wire body borrows the connection buffer, which the closure
        // cannot hold). The wire-only PUB flags (dedup/fire-and-forget bits) are masked off so only the
        // real stored content flags reach the durable half record.
        // #765: SERVER-APPLY the tenant prefix to the opaque txn id, so the global txn keyspace is
        // partitioned per tenant — a tenant can never commit/rollback/squat another tenant's txn.
        let txn_id = Bytes::from(self.tenant_txn_id(decoded.txn_id));
        // #765: SERVER-APPLY the tenant prefix to the txn's target stream.
        let stream = self.tenant_stream(stream).into_owned();
        let timestamp_ms = msg.timestamp_ms;
        let flags = msg.flags & !PUB_WIRE_ONLY_FLAGS;
        let key = Bytes::copy_from_slice(msg.key);
        let headers = Bytes::copy_from_slice(msg.headers);
        let payload = Bytes::copy_from_slice(msg.payload);
        // The half message's back-check OWNER is this connection's registered listener group (#640
        // part 2), so the broker can route a `TxnCheck` to this producer's listener even after a
        // reconnect. Empty when the connection never registered a listener — such a half message is not
        // back-check-routable, but the bounded attempt cap still rolls it back safely if it is crashed.
        let listener_group = self.txn_listener_group.clone().unwrap_or_default();
        let outcome = engine.with(move |e| {
            let view = Append {
                timestamp_ms,
                flags: RecordFlags::from_bits(flags),
                key: &key,
                headers: &headers,
                payload: &payload,
            };
            e.txn_prepare(&txn_id, &stream, &view, &listener_group)
        })?;
        match outcome {
            Ok(()) => {
                reply(out, FrameType::Ok, &[]);
                Ok(())
            }
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                Err(SessionError::EngineFatal(e))
            }
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                Ok(())
            }
        }
    }

    /// Handles a `TxnCommit` (#640, V2-M8): commit the prepared half message named by `txn_id`. The
    /// broker appends the buffered payload to the real target stream (it becomes VISIBLE) and writes
    /// the committed op-marker, then replies a `PubAck` carrying the committed offset. Idempotent: a
    /// retried commit returns the original offset; a commit of an already-rolled-back txn is an `Err`.
    /// Routes through the single-writer engine; fail-closed at the boundary, never panics.
    fn handle_txn_commit<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(decoded) = decode_txn_resolve(body) else {
            reply_err(out, "malformed txn-commit body");
            return Ok(());
        };
        if decoded.txn_id.is_empty() {
            reply_err(out, "txn_id must not be empty");
            return Ok(());
        }
        // #765: SERVER-APPLY the tenant prefix to the opaque txn id, so the global txn keyspace is
        // partitioned per tenant — a tenant can never commit/rollback/squat another tenant's txn.
        let txn_id = Bytes::from(self.tenant_txn_id(decoded.txn_id));
        let outcome = engine.with(move |e| e.txn_commit(&txn_id))?;
        match outcome {
            Ok(offset) => {
                let mut ack_body = Vec::new();
                encode_pub_ack(
                    &PubAckBody {
                        offset: offset.get(),
                    },
                    &mut ack_body,
                );
                reply(out, FrameType::PubAck, &ack_body);
                Ok(())
            }
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                Err(SessionError::EngineFatal(e))
            }
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                Ok(())
            }
        }
    }

    /// Handles a `TxnRollback` (#640, V2-M8): roll back the prepared half message named by `txn_id`.
    /// The broker writes a rolled-back op-marker; the buffered payload is DISCARDED and never appended
    /// to the real stream (never delivered). Replies a body-less `Ok`. Idempotent: a retried rollback
    /// is a benign success; a rollback of an already-committed txn is an `Err`. Routes through the
    /// single-writer engine; fail-closed at the boundary, never panics.
    fn handle_txn_rollback<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(decoded) = decode_txn_resolve(body) else {
            reply_err(out, "malformed txn-rollback body");
            return Ok(());
        };
        if decoded.txn_id.is_empty() {
            reply_err(out, "txn_id must not be empty");
            return Ok(());
        }
        // #765: SERVER-APPLY the tenant prefix to the opaque txn id, so the global txn keyspace is
        // partitioned per tenant — a tenant can never commit/rollback/squat another tenant's txn.
        let txn_id = Bytes::from(self.tenant_txn_id(decoded.txn_id));
        let outcome = engine.with(move |e| e.txn_rollback(&txn_id))?;
        match outcome {
            Ok(()) => {
                reply(out, FrameType::Ok, &[]);
                Ok(())
            }
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                Err(SessionError::EngineFatal(e))
            }
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                Ok(())
            }
        }
    }

    /// Handles a `TxnListen` (#640 part 2, V2-M8): register THIS connection as the live transaction-state
    /// listener for a stable `group`, so the broker can ROUTE a `TxnCheck` for an in-doubt half message
    /// owned by the group to this connection — even after the original preparing connection crashed and
    /// this NEW connection re-registered the same group (the crash-and-reconnect route). It also opts the
    /// connection into the per-pass back-check scan + drain (so its `transact`/listener loop drives the
    /// resolution), and binds the group every subsequent `TxnPrepare` on this connection records as the
    /// half message's back-check owner. Replies a body-less `Ok`. Idempotent: re-registering the same (or
    /// a new) group supersedes the binding. Routes through the single-writer engine; fail-closed at the
    /// boundary, never panics.
    fn handle_txn_listen<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(decoded) = decode_txn_listen(body) else {
            reply_err(out, "malformed txn-listen body");
            return Ok(());
        };
        // A listener group must have a stable identity to route against; an empty group is refused (it
        // could not distinguish two producers and would not survive as a routable owner on prepare).
        if decoded.group.is_empty() {
            reply_err(out, "listener group must not be empty");
            return Ok(());
        }
        // #1170 (ITEM 4): reject a `/` in the RAW client listener-group name BEFORE it is tenant-
        // scoped, so a client can never name a listener that collides with a server-scoped group key.
        if reject_delimited_group_name(decoded.group, out) {
            return Ok(());
        }
        // #765: SERVER-APPLY the tenant prefix to the back-check listener group — the one group-only
        // routing seam not already isolated by a paired (scoped) stream — so a `TxnCheck` for one
        // tenant's in-doubt half message can NEVER be routed to another tenant that registered the
        // same group name. `handle_txn_prepare` reads `self.txn_listener_group` (this scoped value),
        // so the prepare-side owner and the register-side owner stay consistent.
        let group = self.tenant_group(decoded.group);
        // Bind the group to this connection in the engine's back-check router (superseding any prior
        // binding), and remember it on the session so future prepares record it as the half message
        // owner and the per-pass scan/drain is enabled for this connection.
        let member_id = self.member_id.0;
        let group_for_engine = group.clone();
        // Per-connection cap (#876): a connection may hold only a bounded number of DISTINCT group
        // listeners (re-registering the SAME group is always fine). Past the cap the engine refuses with
        // a typed error rather than pinning another unbounded owned-key entry; surface it as a clean
        // protocol Err and leave the connection's prior binding untouched.
        if engine
            .with(move |e| e.register_txn_listener(&group_for_engine, member_id))?
            .is_err()
        {
            reply_err(out, "txn-listen group listener cap exceeded");
            return Ok(());
        }
        self.txn_listener_group = Some(group);
        reply(out, FrameType::Ok, &[]);
        Ok(())
    }

    /// Handles a `TxnCheckResult` (#640 part 2, V2-M8): the producer's listener's answer to a broker
    /// `TxnCheck`. A `Commit` drives the SAME idempotent `TxnCommit` path (the half message becomes
    /// visible EXACTLY ONCE), a `Rollback` the SAME `TxnRollback` path (discarded, never delivered), and
    /// an `Unknown` is a no-op (the back-check reschedules; the bounded attempt cap eventually applies
    /// the terminal default). Replies a body-less `Ok` on a clean resolve (or a benign duplicate /
    /// no-op), or an `Err` for a conflicting flip (a `Commit` of an already-rolled-back txn, or
    /// vice-versa — the part-1 `AlreadyResolved` rule). The back-check NEVER introduces a new commit
    /// path, so part 1's exactly-once guarantee is inherited. Routes through the single-writer engine;
    /// fail-closed at the boundary, never panics.
    fn handle_txn_check_result<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(decoded) = decode_txn_check_result(body) else {
            reply_err(out, "malformed txn-check-result body");
            return Ok(());
        };
        if decoded.txn_id.is_empty() {
            reply_err(out, "txn_id must not be empty");
            return Ok(());
        }
        // #765: SERVER-APPLY the tenant prefix to the opaque txn id, so the global txn keyspace is
        // partitioned per tenant — a tenant can never commit/rollback/squat another tenant's txn.
        let txn_id = Bytes::from(self.tenant_txn_id(decoded.txn_id));
        let decision = decoded.decision;
        // OWNERSHIP (#640 part 2, BLOCKER 1): pass THIS connection's registered listener group so the
        // engine can verify the answerer OWNS the txn's group before resolving an in-doubt half message.
        // EMPTY when the connection never registered a `TxnListen` listener — which the engine treats as
        // "does not own", so a forged `TxnCheckResult` from a non-owner is REFUSED (a typed `Err`, not a
        // flip and not a connection close), leaving the txn Prepared so its real owner can still answer.
        let answering_group = self.txn_listener_group.clone().unwrap_or_default();
        let outcome =
            engine.with(move |e| e.resolve_txn_check(&txn_id, decision, &answering_group))?;
        match outcome {
            Ok(()) => {
                reply(out, FrameType::Ok, &[]);
                Ok(())
            }
            Err(e) if e.is_fatal() => {
                reply_err(out, "fatal storage error");
                Err(SessionError::EngineFatal(e))
            }
            Err(e) => {
                // A conflicting flip (a Commit after the terminal default already rolled it back, or a
                // racing producer-driven resolve) is refused by the part-1 path — surfaced as an Err, not
                // a flip. The producer's listener treats this as "already settled", which is correct.
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                Ok(())
            }
        }
    }

    /// Handles a `SubTo` (#588): subscribes to a group of a stream that the client names, or to a partition of one (#693).
    /// Without a name, that is its default stream. The stream must exist.
    fn handle_sub_to<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_sub_to(body) else {
            reply_err(out, "malformed sub-to body");
            return Ok(());
        };
        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        let Ok(group) = core::str::from_utf8(decoded.group) else {
            reply_err(out, "group name must be valid UTF-8");
            return Ok(());
        };
        if !self.can_ask_for_group(group.as_bytes(), decoded.ephemeral, out) {
            return Ok(());
        }
        // #765/#1163: a tenant can only name its own streams and those that another tenant shares with it. In one of those,
        // the group gets the name of the tenant that reads, so it is not a group of the other one.
        let (stream, group) = if stream.is_empty() {
            (self.default_stream(), self.own_group(group))
        } else {
            match self.resolve_stream_for(stream, crate::tenant::Access::Subscribe) {
                Resolved::Denied => {
                    reply_import_not_granted(out);
                    return Ok(());
                }
                Resolved::Cross { name, .. } => (name, self.scope_group_under_self(group)),
                Resolved::Local(name) => (name, group.to_string()),
            }
        };
        let to = Subscription {
            partition: decoded.partition,
            is_ephemeral: decoded.ephemeral,
            ..Subscription::to(&stream, &group)
        };
        self.subscribe_to(engine, &to, out)
    }

    /// Handles a `BindSubject` (#585, M2-I9): BIND a subject PATTERN to a stream. Routes to the engine's
    /// [`Engine::bind_subject`] (which validates the pattern, declares the stream, registers the binding,
    /// and swaps the rebuilt trie in — invalidating every connection's resolve cache via the advanced
    /// generation). GATED on the negotiated streams capability and fail-closed: a malformed pattern /
    /// stream name or a fork-bound rejection is a typed `Err`. Idempotent. Never panics.
    fn handle_bind_subject<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_bind_subject(body) else {
            reply_err(out, "malformed bind-subject body");
            return Ok(());
        };
        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        let Ok(pattern) = core::str::from_utf8(decoded.pattern) else {
            reply_err(out, "subject pattern must be valid UTF-8");
            return Ok(());
        };
        // #765: SERVER-APPLY the tenant prefix to BOTH names. The pattern becomes `<tenant>.<pattern>`
        // (an implicit leading token), so a bound wildcard can NEVER match another tenant's subjects;
        // the stream nests under `<tenant>/...`.
        let stream = self.tenant_stream(stream).into_owned();
        let pattern = self.tenant_subject(pattern).into_owned();
        match engine.with(move |e| e.bind_subject(&stream, &pattern))? {
            Ok(_generation) => reply(out, FrameType::Ok, &[]),
            // A malformed pattern/name or a fork-bound rejection fails closed with the engine's typed
            // reason (and stable code); the previous binding table stays installed on a rejection.
            Err(e) => reply_err_coded(out, e.code().as_str(), &e.to_string()),
        }
        Ok(())
    }

    /// Handles a `PauseGroup` (#771, V2-M1): PAUSE (or, with `pause_ms = 0`, RESUME) a work-group's
    /// delivery via [`Engine::pause_group_in_stream`] (the default stream when `stream_id` is
    /// empty), replying a body-less `Ok` on success or the engine's typed `Err` (stable code) on a
    /// malformed/default group name, an unknown stream, or the group cap. Addressing a NAMED stream
    /// is gated on the negotiated streams capability exactly like the other stream-addressed verbs
    /// (#588) — but a DEFAULT-stream pause is NOT gated, so a streams-oblivious admin client can
    /// still pause a default-stream group (the verb itself is a new tag an old client never sends).
    /// Fail-closed on a malformed body; never panics.
    fn handle_pause_group<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        let Ok(decoded) = decode_pause_group(body) else {
            reply_err(out, "malformed pause-group body");
            return Ok(());
        };
        let Ok(stream) = core::str::from_utf8(decoded.stream_id) else {
            reply_err(out, "stream id must be valid UTF-8");
            return Ok(());
        };
        let Ok(group) = core::str::from_utf8(decoded.group) else {
            reply_err(out, "group must be valid UTF-8");
            return Ok(());
        };
        // #1170 (ITEM 4): a `/` in the client group name is rejected here too, so a PauseGroup can
        // never create (the setter mints an absent group) a group colliding with a server-scoped key.
        if reject_delimited_group_name(group.as_bytes(), out) {
            return Ok(());
        }
        if !stream.is_empty() && !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        // #765: SERVER-APPLY the tenant prefix (a client's default stream maps to the tenant's own
        // named default `<tenant>`); scoped AFTER the streams-capability gate above, which keys on the
        // client's raw empty-vs-named intent. The group is isolated by the scoped stream.
        let stream = self.tenant_stream(stream).into_owned();
        let group = group.to_string();
        let pause_ms = decoded.pause_ms;
        // #811 C2: pause/resume the group on the target stream's OWN shard (default → shard 0).
        let shard = crate::actor::shard_of(&stream, engine.shard_count());
        match engine.with_on_shard(shard, move |e| {
            e.pause_group_in_stream(&stream, &group, pause_ms)
        })? {
            Ok(_resumes_at) => reply(out, FrameType::Ok, &[]),
            Err(e) => reply_err_coded(out, e.code().as_str(), &e.to_string()),
        }
        Ok(())
    }

    /// Handles a `PubSubject` (#585, M2-I9): publish BY SUBJECT. Resolves the literal subject through
    /// THIS connection's generation-guarded resolve cache (an O(1) hash lookup on a hot subject, a single
    /// wait-free trie walk on a miss) under the FAIL-CLOSED single-home default — exactly ONE bound
    /// stream routes the append there (via [`Engine::produce_in_stream`]), ZERO is a
    /// `NoStreamForSubject` reject (the explicit beat over NATS's silent drop), two-or-more is an
    /// `AmbiguousSubject` reject. The verbatim `PubBody` tail is decoded with the UNCHANGED
    /// [`decode_pub`] codec, so the publish body is shared byte-for-byte with `Pub`/`PubTo`. GATED on the
    /// negotiated streams capability; fail-closed on a malformed prefix or pub body. Never panics.
    ///
    /// The resolve runs INSIDE the actor job (where the engine's wait-free routing snapshot lives): the
    /// per-connection cache is moved into the job and back out, so the cache stays connection-local while
    /// the resolve reads the shared, lock-free trie. The append then routes through the SAME id-routed
    /// produce path a `PubTo` uses, so a subject-addressed publish is at-least-once Level-1-equivalent
    /// (a `PubAck` after the resolved stream's covering fsync), exactly like `PubTo`.
    #[allow(clippy::too_many_lines)] // one cohesive resolve+produce path + the #765 tenant scoping
    fn handle_pub_subject<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_pub_subject(body) else {
            reply_err(out, "malformed pub-subject body");
            return Ok(());
        };
        let Ok(subject) = core::str::from_utf8(decoded.subject) else {
            reply_err(out, "subject must be valid UTF-8");
            return Ok(());
        };
        let Ok(msg) = decode_pub(decoded.pub_body) else {
            reply_err(out, "malformed pub body");
            return Ok(());
        };
        // A subject-addressed publish is at-least-once Level-1-equivalent this phase (same scope as
        // `PubTo`): a non-Level-1 ack level is refused rather than silently downgraded.
        if !matches!(pub_ack_level(msg.flags), AckLevel::ServerAck) {
            reply_err(
                out,
                "subject-addressed publish supports only server-ack (level 1) this phase",
            );
            return Ok(());
        }
        // A message that no consumer could get is not stored (#438).
        if let Some(reason) = reason_to_refuse(&msg) {
            reply_err(out, &reason);
            return Ok(());
        }
        // #765/#1163: resolve the subject through the cross-tenant import/export layer (PUBLISH
        // direction). Own case: the subject becomes `<tenant>.<subject>` and resolves ONLY against
        // this tenant's bindings. CROSS case (a matching publish-granting export): the subject becomes
        // `<exporter>.<subject>`, and the record lands in the exporter's subject subtree. A publish
        // concrete subject must MATCH the export pattern: a sibling/deeper subject the grant does not
        // cover is a typed reject. No matching export (or subscribe-only): `ERR_IMPORT_NOT_GRANTED`.
        let (subject, owner, importer) =
            match self.resolve_subject_for(subject, crate::tenant::Access::Publish) {
                Resolved::Denied => {
                    reply_import_not_granted(out);
                    return Ok(());
                }
                Resolved::Cross { owner, name } => (name, Some(owner), self.tenant.as_ref()),
                Resolved::Local(name) => (name, self.tenant.clone(), None),
            };
        let append = owned_append(&msg, importer, engine.now_monotonic_nanos());
        // #811 C3: resolve the subject to its single bound stream OFF the actor, on THIS connection
        // thread, through the generation-guarded resolve cache against the engine's SHARED wait-free
        // routing snapshot (the SAME `ArcSwap` `bind_subject` publishes to). Then route the produce to
        // the RESOLVED stream's shard — parity with `PubTo`, which hashes the stream name on the
        // connection thread. The resolve stays single-home FAIL-CLOSED byte-for-byte (`NoStream` /
        // `Ambiguous` / `Invalid` are typed rejects WITHOUT touching a log — no silent drop, no partial
        // write, the beat over NATS); only WHERE it runs moved off the actor. At K = 1 the resolved
        // shard is 0, so the append is byte-for-byte the pre-#811 shard-0 path.
        let stream = {
            let snapshot = engine.binding_snapshot();
            let cache = &mut self.subject_cache;
            match resolve_subject_cached(&snapshot, cache, &subject, owner.as_ref()) {
                Ok(id) => id,
                Err(e) => {
                    // An unbound/ambiguous/malformed subject: a typed, connection-preserving reject,
                    // never a panic and NEVER a silent drop. A resolve reject is never fatal.
                    reply_err_coded(out, e.code().as_str(), &e.to_string());
                    return Ok(());
                }
            }
        };
        // The literal subject is PERSISTED with the record (#594) so a per-subject filtered consumer can match it, on
        // the default stream (#594-A) AND the resolved NAMED stream (#594-B); the subject was validated
        // `Subject::parse_literal` at resolve.
        publish_and_answer(engine, stream.name(), subject.as_bytes(), 0, append, out)
    }

    /// Handles a `SubSubject` (#585, M2-I9): subscribe BY SUBJECT. Resolves the subject through this
    /// connection's generation-guarded resolve cache under the single-home default; a LITERAL subject
    /// resolves to ONE bound stream and this connection's subsequent `Flow`/`Ack` bind to that stream's
    /// own competing work-group (via the id-routed `poll_in_stream`/`ack_in_stream`). An unbound subject
    /// is a `NoStreamForSubject` reject and an ambiguous one an `AmbiguousSubject` reject (single-home;
    /// fanning a wildcard sub over multiple covered streams is the FLAGGED follow-up). GATED on the
    /// negotiated streams capability; fail-closed on a malformed body. Never panics.
    ///
    /// NOTE the scope: a `SubSubject` resolves the subject to ONE stream and binds THAT stream's
    /// work-group (single-home). A wildcard subject that single-home-resolves (covers exactly one bound
    /// stream) is accepted; a wildcard covering MANY bound streams is `AmbiguousSubject` here (the
    /// multi-stream wildcard fan-out subscribe is the flagged later issue, not this PR).
    fn handle_sub_subject<
        F: Filesystem + Clone + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    >(
        &mut self,
        engine: &E,
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        if !self.streams_enabled {
            reply_err(
                out,
                "stream addressing not negotiated (set understands_streams)",
            );
            return Ok(());
        }
        let Ok(decoded) = decode_sub_subject(body) else {
            reply_err(out, "malformed sub-subject body");
            return Ok(());
        };
        let Ok(subject) = core::str::from_utf8(decoded.subject) else {
            reply_err(out, "subject must be valid UTF-8");
            return Ok(());
        };
        let Ok(group) = core::str::from_utf8(decoded.group) else {
            reply_err(out, "group name must be valid UTF-8");
            return Ok(());
        };
        if !self.can_ask_for_group(group.as_bytes(), false, out) {
            return Ok(());
        }
        // PER-SUBJECT FILTERED consume (#594, filter_mode == 1): fail-closed on the capability, bind the
        // subject PATTERN (wildcards allowed) as the work-group's filter, and consume the covering
        // stream filtered — the DEFAULT stream (#594-A) OR a covering NAMED stream (#594-B). A pre-#594
        // client (or one that opted out) can NEVER be silently placed in filtered mode — it is rejected
        // with a typed error.
        if decoded.filter_mode == 1 {
            if !self.subject_filter_enabled {
                reply_err(
                    out,
                    "subject filtering not negotiated (set wants_subject_filter)",
                );
                return Ok(());
            }
            // Validate the subject as a #567 PATTERN (wildcards allowed), distinct from the literal
            // single-home resolve below. A malformed pattern is a typed reject, never a silent bind.
            if let Err(e) = SubjectPattern::parse(subject) {
                reply_err(out, &format!("invalid subject pattern: {e}"));
                return Ok(());
            }
            // The stream is the only one that has all subjects of the pattern. If there is none, it is the default stream. A
            // later binding can change that, but not for a consumer that has subscribed before.
            //
            // #765/#1163: a tenant only gets its own subjects and those that another tenant shares with it. For those, it is
            // about the streams of that tenant, and the group gets the name of the tenant that reads.
            let (pattern, owner, group) =
                match self.resolve_subject_for(subject, crate::tenant::Access::Subscribe) {
                    Resolved::Denied => {
                        reply_import_not_granted(out);
                        return Ok(());
                    }
                    Resolved::Cross { owner, name } => {
                        (name, Some(owner), self.scope_group_under_self(group))
                    }
                    Resolved::Local(name) => (name, self.tenant.clone(), group.to_string()),
                };
            let default_stream = match &owner {
                Some(tenant) => tenant.scope_stream(""),
                None => String::new(),
            };
            let its_pattern = pattern.clone();
            let stream = engine.with(move |e| {
                let stream = e.covering_named_stream_for_filter(&its_pattern, owner.as_ref());
                stream.map_or(default_stream, |id| id.name().to_string())
            })?;
            let to = Subscription {
                filter: Some(&pattern),
                ..Subscription::to(&stream, &group)
            };
            return self.subscribe_to(engine, &to, out);
        }
        // A filter_mode byte the server does not understand (a future mode) on an old server is
        // fail-closed rejected rather than silently treated as single-home, so a client can never
        // believe it got a filtered/other bind it did not.
        if decoded.filter_mode != 0 {
            reply_err(out, "unsupported sub-subject filter_mode");
            return Ok(());
        }
        // #765/#1163: resolve the (single-home LITERAL) subject through the cross-tenant import/export
        // layer (SUBSCRIBE direction). Own case: `<tenant>.<subject>`, reading only this tenant's
        // bindings. CROSS case (a matching subscribe-granting export covers this concrete subject): the
        // subject is EXPORTER-scoped so the single-home resolve binds the EXPORTER's covering stream,
        // with the group scoped under the IMPORTER for cursor isolation. An unbound-within-tenant
        // subject is the standard NoStreamForSubject reject; an alias with no export → typed reject.
        let (subject, owner, group, is_import) =
            match self.resolve_subject_for(subject, crate::tenant::Access::Subscribe) {
                Resolved::Denied => {
                    reply_import_not_granted(out);
                    return Ok(());
                }
                Resolved::Cross { owner, name } => {
                    let group = self.scope_group_under_self(group);
                    (name, Some(owner), group, true)
                }
                Resolved::Local(name) => (name, self.tenant.clone(), group.to_string(), false),
            };
        // #811 C3: resolve the subject OFF the actor (parity with `PubSubject`), on this connection
        // thread, through the generation-guarded cache against the engine's SHARED wait-free snapshot.
        // Single-home fail-closed is unchanged; a `SubSubject` only binds session state (the subsequent
        // Flow/Ack route by `self.stream`), so there is no cross-shard hazard — just the off-actor read.
        let resolved = {
            let snapshot = engine.binding_snapshot();
            let cache = &mut self.subject_cache;
            resolve_subject_cached(&snapshot, cache, &subject, owner.as_ref())
        };
        let stream = match resolved {
            Ok(id) => id,
            Err(e) => {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
                return Ok(());
            }
        };
        let to = Subscription {
            // The other tenant shares the messages with this subject, not the stream that they are in.
            filter: is_import.then_some(subject.as_str()),
            ..Subscription::to(stream.name(), &group)
        };
        self.subscribe_to(engine, &to, out)
    }

    fn handle_unsub<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
        &mut self,
        engine: &E,
        out: &mut Vec<u8>,
    ) -> Result<(), SessionError> {
        if !self.connected {
            reply_err(out, "not connected");
            return Ok(());
        }
        self.leave_group(engine)?;
        // The named group this connection is leaving. Captured BEFORE clearing the subscription so
        // the explicit-Unsub eviction (#277) can target it: if it is now fully caught up with no
        // in-flight leases, it is immediately reclaimable rather than waiting out the idle window.
        // It is a no-op for the default group, for a group still holding leases (they redeliver or
        // expire first, then the natural idle sweep reclaims it), and when eviction is disabled.
        let leaving = std::mem::take(&mut self.subscription);
        let was_on_root_log = self.stream.is_empty();
        self.bind_default_stream();
        // The groups of the other streams are not evicted (#676). One of the root log can have the same name, and its
        // position holds back messages that it has not read yet.
        if was_on_root_log && !leaving.is_empty() {
            engine.with(move |e| {
                e.evict_group_if_idle(&leaving);
            })?;
        }
        reply(out, FrameType::Ok, &[]);
        Ok(())
    }
}

/// Emits a distributed-tracing PRODUCER span (#770) for an accepted produce over the produce's wire
/// `headers`. When the headers carry a W3C `traceparent`, the span CONTINUES the client's trace
/// (adopts the trace id, parents on the inbound span id); a malformed or absent context yields a new
/// ROOT producer span. Head-sampled + bounded-lossy through the `sink`; a `None` sink (a broker
/// without OTLP export) returns immediately (a zero-cost no-op), so the produce hot path is byte-for-
/// byte unchanged by default. Takes the resolved `Option<SpanSink>` (not the engine) so it needs no
/// generic engine bound.
fn emit_produce_span(sink: Option<crate::obs::SpanSink>, headers: &[u8]) {
    if let Some(sink) = sink {
        let parent = ironbus_core::trace_context::TraceParent::from_headers(headers);
        sink.emit(crate::obs::SpanRecord::produce(
            crate::obs::next_span_id(),
            crate::obs::Severity::Info,
            parent,
        ));
    }
}

/// Emits a distributed-tracing CONSUMER span (#770) for a delivered record over its STORED `headers`,
/// LINKING back to the producing span read off the record's `traceparent` (same trace id, the
/// producing span id) — the producer -> consumer link. A malformed or absent stored context simply
/// contributes no link (the consume span is still emitted). Head-sampled + bounded-lossy through the
/// `sink`. Called only when a sink is present (hoisted once per flow), so the caller owns the
/// `None` fast-path.
fn emit_consume_span(sink: &crate::obs::SpanSink, headers: &[u8]) {
    let producer = ironbus_core::trace_context::TraceParent::from_headers(headers);
    let producers: Vec<ironbus_core::trace_context::TraceParent> = producer.into_iter().collect();
    sink.emit(crate::obs::SpanRecord::consume(
        crate::obs::next_span_id(),
        crate::obs::Severity::Info,
        &producers,
    ));
}

/// Combines two byte budgets into the EFFECTIVE one, where `0` means UNLIMITED on EITHER side (#489,
/// #275): the per-consumer byte budget and the `max_bytes` of a streaming fetch. When both are non-zero the tighter
/// (`min`) binds; when one is `0` (unlimited) the other binds; when both are `0` the result is `0`
/// (unlimited). So a fetch can only ever TIGHTEN the negotiated byte budget, never loosen it.
fn min_budget(a: u64, b: u64) -> u64 {
    match (a, b) {
        (0, x) | (x, 0) => x,
        (a, b) => a.min(b),
    }
}

/// The #292 per-consumer MESSAGE-credit negotiation. A finite request tightens via `min(request,
/// cap)`; a `0` request (no meaningful budget, since a 0 ceiling delivers nothing) or no request takes
/// the server cap. A request can only ever TIGHTEN the server cap, never raise it. The cap is already
/// floored to >= 1 by the engine, so the result is always >= 1.
fn negotiate_credit(requested: Option<u32>, cap: u32) -> u32 {
    // A request of 0 messages carries no meaningful budget (a 0 message ceiling delivers nothing),
    // so it is treated as "no request" and gets the server default; any finite request only
    // tightens via `min` and can never exceed the server cap.
    match requested {
        Some(0) | None => cap,
        Some(want) => want.min(cap),
    }
}

/// The #292 per-consumer BYTE-budget negotiation. A byte budget of `0` means UNLIMITED (the budget is
/// OFF). A client may only TIGHTEN, never raise: against an UNLIMITED server cap (`0`) a client may set
/// any finite budget (or stay unlimited); against a FINITE server cap an unlimited request (`0`) is
/// clamped DOWN to the cap, so a client can NEVER disable a budget the server set (the #275 byte-budget
/// guarantee). A client that requests nothing gets the server cap (the default).
fn negotiate_credit_bytes(requested: Option<u64>, cap: u64) -> u64 {
    match requested {
        // A `0` (unlimited) request, or no request, takes the server cap: unlimited only if the
        // server itself is unlimited (cap == 0), otherwise clamped to the finite cap.
        Some(0) | None => cap,
        // Server unlimited: the client tightens to a finite budget of its choosing.
        Some(want) if cap == 0 => want,
        // Both finite: tighten to the smaller.
        Some(want) => want.min(cap),
    }
}

/// Resolves the literal `subject` to its single bound stream (#585) THROUGH the per-connection
/// `cache`, against the engine's wait-free routing snapshot — INSIDE an actor job (where `&mut Engine`
/// is borrowable). A cache HIT is an O(1) hash lookup (no trie walk); a MISS walks the trie once and
/// caches the result; a bind change (a newer snapshot generation) drops the stale cache on the next
/// resolve. Returns the resolved [`StreamId`] or the typed fail-closed reject — a malformed/wildcard
/// subject ([`EngineError::InvalidSubject`]), an unbound subject ([`EngineError::NoStreamForSubject`],
/// NOT a silent drop), or an ambiguous subject ([`EngineError::AmbiguousSubject`]).
///
/// This is the cached twin of [`Engine::resolve_subject`]: the engine method walks the trie directly;
/// this resolves through the connection's cache so a hot subject is O(1). The single-home reduction is
/// the shared [`single_home`] policy, so the two agree.
///
/// For a subject of the tenant `owner`, only bindings to streams of this tenant count. Another one can match the
/// subject too, for example `>`, which the operator has bound to a stream of its own.
// #811 C3: resolves against a SHARED wait-free routing snapshot (`&SublistSnapshot`) rather than a
// borrowed `&Engine`, so a connection thread resolves a subject OFF the actor (then routes the produce
// to the resolved stream's shard). The snapshot the caller passes is the SAME `ArcSwap` `bind_subject`
// publishes to, so the resolution is identical to the historical in-actor one — only WHERE it runs moved.
fn resolve_subject_cached(
    snapshot: &SublistSnapshot<StreamId>,
    cache: &mut ResolveCache<StreamId>,
    subject: &str,
    owner: Option<&crate::tenant::TenantId>,
) -> Result<StreamId, EngineError> {
    // Validate as a #567 LITERAL (no wildcards on the publish/subscribe-by-literal side); a wildcard or
    // malformed subject is a typed reject before any routing.
    let subj = Subject::parse_literal(subject).map_err(EngineError::InvalidSubject)?;
    // Resolve through the cache against the shared wait-free snapshot, then reduce single-home over the
    // cached target slice WITHOUT cloning the whole Vec (only the one routed id is cloned on the happy
    // path).
    let reduce = |bound: &[StreamId]| {
        let Some(tenant) = owner else {
            return single_home(bound);
        };
        let own = bound.iter().filter(|id| tenant.owns_stream(id.name()));
        single_home(&own.cloned().collect::<Vec<_>>())
    };
    match cache.resolve_with(snapshot, &subj, reduce) {
        Resolution::Routed(id) => Ok(id),
        Resolution::NoStream => Err(EngineError::NoStreamForSubject {
            subject: subject.to_string(),
        }),
        Resolution::Ambiguous { matched } => Err(EngineError::AmbiguousSubject {
            subject: subject.to_string(),
            matched,
        }),
    }
}

/// Why the broker does not take this message from a client, if there is a reason. All four produce verbs ask here before
/// they store anything: a message that no consumer can get would only be in the way of the others.
fn reason_to_refuse(message: &PubBody<'_>) -> Option<String> {
    let len = message.key.len() + message.headers.len() + message.payload.len();
    if len > MAX_MESSAGE_LEN {
        return Some(format!(
            "message too large: key, headers and payload have {len} bytes, and at most {MAX_MESSAGE_LEN} can be delivered"
        ));
    }
    let identity = message.dedup.as_ref().and_then(identity_rejection);
    identity
        .map(str::to_owned)
        .or_else(|| compressed_descriptor_rejection(message.flags, message.payload))
}

/// Why a producer cannot use this identity, if there is a reason.
fn identity_rejection(identity: &PubDedup<'_>) -> Option<&'static str> {
    // The broker remembers the ids (#33), so their length is limited.
    if identity.producer_id.len() > MAX_PRODUCER_ID_LEN {
        Some("producer_id too long")
    } else if identity.msg_id.len() > MAX_MSG_ID_LEN {
        Some("msg_id too long")
    } else if identity.seq.is_some() && identity.producer_id.is_empty() {
        // Without an id, all of these producers would count as one.
        Some("idempotent sequence requires a non-empty producer_id")
    } else if identity.seq.is_none() && identity.msg_id.is_empty() {
        // All of these messages would count as one.
        Some("a message without a sequence requires a non-empty msg_id")
    } else if is_reserved_producer(identity.producer_id) {
        Some("this producer_id is reserved for the broker itself")
    } else {
        None
    }
}

/// The #438 compressed-descriptor SHAPE gate, shared by ALL FOUR produce verbs (`handle_pub`,
/// `handle_pub_to`, `handle_pub_subject`, `handle_txn_prepare`). A COMPRESSED publish must carry a
/// well-formed, in-cap descriptor BEFORE it is stored, or a producer could durably ack a record no
/// reader can decode: every consumer group of that offset then burns max-deliver visibility-timeout
/// redelivery cycles on the poison pill before dead-lettering, and it survives restart — the
/// resource-amplification `DoS` this gate exists to prevent. The check is a 9-byte header parse, NO
/// decompression (the produce hot path pays no codec CPU; stream CONTENT stays a read-side concern),
/// against the read-side rules and the same [`DEFAULT_MAX_DECOMPRESSED_BYTES`] cap every shipped
/// reader enforces. Returns the one-line, connection-preserving rejection message to reply with, or
/// `None` to proceed.
///
/// Centralizing the gate here is the fix for #877: `handle_txn_prepare` was the one produce verb
/// that skipped it, so a Publish-scoped producer could stage and commit a poison compressed record
/// through a tiny `TxnPrepare`/`TxnCommit` pair. One funnel keeps the invariant from drifting on a
/// single verb again. The gate lives at the WIRE boundary ONLY — the engine's own compressed output
/// and the DLQ redrive's direct `Log::append` re-injection never pass through a session.
fn compressed_descriptor_rejection(flags: u8, payload: &[u8]) -> Option<String> {
    if RecordFlags::from_bits(flags).contains(RecordFlags::COMPRESSED) {
        if let Err(e) = validate_descriptor_shape(payload, DEFAULT_MAX_DECOMPRESSED_BYTES) {
            return Some(format!("malformed compressed descriptor: {e}"));
        }
    }
    None
}

/// Encodes a response frame. Bodies here are tiny (<= 8 bytes, or a short literal), well
/// under [`MAX_FRAME_LEN`](ironbus_proto::frame::MAX_FRAME_LEN), so the encode cannot fail;
/// the debug assert pins that invariant against a future large-body call site.
fn reply(out: &mut Vec<u8>, frame_type: FrameType, body: &[u8]) {
    let result = encode_frame(frame_type, body, out);
    debug_assert!(result.is_ok(), "response body exceeded the frame cap");
}

fn reply_err(out: &mut Vec<u8>, message: &str) {
    reply(out, FrameType::Err, message.as_bytes());
}

/// Writes an `Err` frame that carries the STABLE machine-readable code `token` (#883) in front of the
/// human `message`, so a client branches on the code rather than substring-matching prose the broker
/// is free to reword. `token` is the NORMATIVE [`ErrorCode`](crate::codes::ErrorCode) spelling
/// (e.g. `error.code().as_str()`); the human message is preserved verbatim for display. An UNCODED
/// [`reply_err`] stays byte-identical to the pre-#883 body (the coded shape is marked by a leading
/// sentinel a UTF-8 message never begins with), so the uniform auth violation and the malformed-body
/// literals are untouched.
fn reply_err_coded(out: &mut Vec<u8>, code_token: &str, message: &str) {
    let mut body = Vec::with_capacity(2 + code_token.len() + message.len());
    ironbus_proto::err::encode_err_body(Some(code_token), message, &mut body);
    reply(out, FrameType::Err, &body);
}

/// Rejects a CLIENT-supplied consumer-GROUP name that carries the group-namespace delimiter `/`
/// (#1170, ITEM 4 — defense-in-depth). A group is server-scoped `<tenant>/<group>` for the txn
/// back-check listener seam ([`crate::tenant::TenantId::scope_group`]) and `<importer>/<group>` for a
/// cross-tenant importer's guest cursor ([`Session::scope_group_under_self`]). Permitting a client `/`
/// would let a tenant NAME a group that COLLIDES with such a server-scoped key on its OWN stream —
/// e.g. an exporter naming a group `<importer>/orders` that shares the cursor an importer's
/// `<importer>/orders` guest group keys to. That is un-forgeable BY an importer and only
/// self-inflicted, but it is a cheap footgun to forbid; forbidding it ALSO keeps the retention-floor
/// guest classification ([`crate::engine::Engine`]'s `first_needed`, ITEM 1) precise,
/// since a same-tenant own group is then guaranteed to carry NO `/` and can never be mistaken for a
/// foreign importer's `<importer>/…` cursor. Applied to the RAW client bytes at the wire ingress,
/// BEFORE any server scoping, so a legitimately server-scoped group (which does contain `/`) is never
/// rejected. `.` is deliberately NOT restricted: it is the SUBJECT delimiter, never a group prefix
/// delimiter, so a dotted group name cannot collide with a server-applied group key.
///
/// Returns `true` and writes a typed `ERR_INVALID_GROUP_NAME` reply when the name is rejected (the
/// caller returns early); `false` (no reply) when the name is clean.
fn reject_delimited_group_name(group: &[u8], out: &mut Vec<u8>) -> bool {
    if group.contains(&(crate::tenant::STREAM_DELIM as u8)) {
        reply_err_coded(
            out,
            crate::codes::ErrorCode::ERR_INVALID_GROUP_NAME.as_str(),
            "consumer-group name must not contain '/'",
        );
        true
    } else {
        false
    }
}

/// #1163: the single typed reject for a cross-tenant import that no export authorizes for the
/// requested direction. Emitted at EVERY resolution seam a [`Resolved::Denied`] can arise, so the
/// wire signal is uniform: the client named an import alias, but the crossing is not (or no longer)
/// allowlisted on both sides. It reveals NOTHING about the exporter's namespace beyond "not granted".
fn reply_import_not_granted(out: &mut Vec<u8>) {
    reply_err_coded(
        out,
        crate::codes::ErrorCode::ERR_IMPORT_NOT_GRANTED.as_str(),
        "no export grant authorizes this import for the requested access",
    );
}

/// Writes the single UNIFORM "Authorization Violation" `Err` frame (#631, V2-M7,
/// `docs/AUTHENTICATION.md` "The uniform Authorization Violation"). EVERY authentication and
/// authorization failure — unknown mechanism, bad credential, unknown username, a verifying mTLS cert
/// that matches no identity, or a verb the pinned scope set does not grant — uses THIS one message,
/// with no numeric code and no sub-reason, so the wire carries no oracle distinguishing a bad
/// credential from an insufficient scope and no username-enumeration signal. The caller then closes
/// the connection (returns [`SessionError::AuthViolation`]).
fn reply_auth_violation(out: &mut Vec<u8>) {
    reply(
        out,
        FrameType::Err,
        crate::auth::AuthError::MESSAGE.as_bytes(),
    );
}

/// Maps a wire [`AuthMechanism`](ironbus_proto::message::AuthMechanism) to the SAFE audit mechanism
/// handle (#635): `bearer` / `password` / `mtls`, or `unknown` for any future/unrecognized selector
/// (the wire enum is `#[non_exhaustive]`). Never a credential — only the mechanism name.
fn audit_mechanism(m: ironbus_proto::message::AuthMechanism) -> crate::audit::Mechanism {
    use ironbus_proto::message::AuthMechanism as W;
    match m {
        W::Bearer => crate::audit::Mechanism::Bearer,
        W::Password => crate::audit::Mechanism::Password,
        W::Mtls => crate::audit::Mechanism::Mtls,
        _ => crate::audit::Mechanism::Unknown,
    }
}

/// Emits a publish-ack reply (`PubAck` for a fresh produce, `PubAckDuplicate` for a #33 dedup hit)
/// via the shared [`encode_pub_ack`] codec, so the wire body and the codec cannot drift: both frame
/// types share the exact 8-byte LE offset body the codec produces. The frame type alone distinguishes
/// a fresh ack from a benign dedup hit; the frozen `PubAck` body is unchanged.
fn reply_pub_ack(out: &mut Vec<u8>, frame_type: FrameType, offset: Offset) {
    let mut body = Vec::with_capacity(8);
    encode_pub_ack(
        &PubAckBody {
            offset: offset.get(),
        },
        &mut body,
    );
    reply(out, frame_type, &body);
}

/// Emits a cluster `NotLeader` produce-redirect reply (#735): the current leader's CLIENT-address hint
/// (or the EMPTY string when this node does not yet know it), via the shared [`encode_not_leader`] codec
/// so the wire body cannot drift from the proto definition. Written ONLY on a clustered serve when a
/// produce lands on a non-leader replica of the partition (see [`ClusterProduceRouting::Redirect`]); a
/// single-node broker never reaches this. The encode is infallible for an address (well under the u16
/// field cap); on the unreachable over-cap error it falls back to an empty hint so the redirect still
/// fires (the client re-tries its known peers) rather than panicking on the serve path (#11).
fn reply_not_leader(out: &mut Vec<u8>, leader_hint: Option<std::net::SocketAddr>) {
    let hint = leader_hint.map(|a| a.to_string()).unwrap_or_default();
    let mut body = Vec::new();
    if encode_not_leader(&NotLeaderBody { leader_hint: &hint }, &mut body).is_err() {
        body.clear();
        // Unreachable for a real address; emit an empty-hint redirect rather than panic.
        let _ = encode_not_leader(&NotLeaderBody { leader_hint: "" }, &mut body);
    }
    reply(out, FrameType::NotLeader, &body);
}

/// Writes one Level-2 `ProduceConfirm` frame (#497) for a ready terminal: the durable offset plus the
/// terminal status byte, via the shared [`encode_produce_confirm`] codec so the wire body cannot drift
/// from the proto definition. Maps the core [`ConfirmStatus`] to its wire
/// [`produce_confirm_status`] byte: `Consumed` -> `CONSUMED`, `TimedOut` -> `TIMED_OUT`, and BOTH
/// `DeadLettered` and the bounded-registry `Dropped` shed -> `DEAD_LETTERED` (a dropped confirm is a
/// non-success terminal whose record stayed durable but is no longer tracked, indistinguishable on the
/// wire from a dead-letter, which is the honest signal: the consumed confirmation will never arrive).
fn write_produce_confirm(confirm: &ReadyConfirm, out: &mut Vec<u8>) {
    let status = match confirm.status {
        ConfirmStatus::Consumed => produce_confirm_status::CONSUMED,
        ConfirmStatus::TimedOut => produce_confirm_status::TIMED_OUT,
        ConfirmStatus::DeadLettered | ConfirmStatus::Dropped => {
            produce_confirm_status::DEAD_LETTERED
        }
    };
    let mut body = Vec::with_capacity(9);
    encode_produce_confirm(
        &ProduceConfirmBody {
            offset: confirm.offset,
            status,
        },
        &mut body,
    );
    reply(out, FrameType::ProduceConfirm, &body);
}

/// Drains every READY Level-2 `ProduceConfirm` for the producer connection `member_id` (#497) and
/// writes one `ProduceConfirm` frame per terminal onto `out`, FIFO. The terminals are produced
/// out-of-band by CONSUMER acks (and the dead-letter / force-reap / TTL-timeout failure paths) on
/// OTHER connection threads, recorded in the engine's bounded registry keyed by this connection's
/// `member_id`, and drained HERE on this producer's own pass — the only place the blocking
/// thread-per-connection server may write this socket. A gone actor is a no-op. ADDITIVE: empty for
/// any connection with no outstanding L2 confirm.
///
/// The confirm for the produce at `withheld` is kept in `early` until its ack is out.
fn drain_produce_confirms<
    F: Filesystem + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    member_id: MemberId,
    withheld: Option<Offset>,
    early: &mut Option<ReadyConfirm>,
    out: &mut Vec<u8>,
) {
    let Ok(ready) = engine.with(move |e| e.drain_l2_confirms(member_id)) else {
        return; // a gone actor: the connection is ending, nothing to deliver
    };
    for confirm in early.take().into_iter().chain(ready) {
        if withheld.is_some_and(|offset| offset.get() == confirm.offset) {
            *early = Some(confirm);
        } else {
            write_produce_confirm(&confirm, out);
        }
    }
}

/// Strips the server-applied `<tenant>/` prefix off an engine-stored txn id for the OUTBOUND
/// `TxnCheck` echo (#1170, ITEM 3 — a real multi-tenant bug, pre-existing from #1162). In
/// multi-tenant mode a producer's client txn id `tx1` is server-scoped to `<tenant>/tx1` before it
/// reaches the engine ([`Session::tenant_txn_id`]); the back-check scan then drains that ALREADY-
/// scoped id and, without this strip, would echo `<tenant>/tx1` back to the producer's listener. The
/// listener answers by ECHOING the id it received, and the inbound
/// [`Session::handle_txn_check_result`] re-scopes it UNCONDITIONALLY — so a scoped echo became
/// `<tenant>/<tenant>/tx1`, which matches no stored txn, never resolves, and (after the bounded
/// attempt cap) wrongly ROLLS BACK a live multi-tenant transaction. Presenting the listener its OWN
/// (client) id — the exact bytes it sent in `TxnPrepare` — makes the echo re-scope to the SAME
/// `<tenant>/tx1`, so the txn resolves correctly.
///
/// ISOLATION is preserved because ONLY this client-facing OUTBOUND echo is de-scoped: the security-
/// critical INBOUND scoping in `handle_txn_check_result` stays unconditional, so a forged
/// `TxnCheckResult` from a DIFFERENT tenant is still scoped under THAT tenant (`<other>/tx1`) and can
/// never resolve this tenant's txn — cross-tenant txns stay in their own namespace. A no-op for a
/// single-tenant connection (`tenant` is `None`) or, defensively, for an id that does not carry the
/// expected `<tenant>/` prefix (a can't-happen the strip leaves untouched rather than truncating).
fn strip_tenant_txn_id<'a>(tenant: Option<&crate::tenant::TenantId>, txn_id: &'a [u8]) -> &'a [u8] {
    let Some(t) = tenant else {
        return txn_id;
    };
    let tid = t.as_str().as_bytes();
    // The scoped id is exactly `<tenant>` + `/` + `<client id>`; strip that and only that.
    if txn_id.len() > tid.len() && txn_id.starts_with(tid) && txn_id[tid.len()] == b'/' {
        &txn_id[tid.len() + 1..]
    } else {
        txn_id
    }
}

/// Writes one `TxnCheck` frame (#640 part 2) asking the producer's listener about an in-doubt
/// transaction. Reuses the frozen [`encode_txn_resolve`] codec (the same `txn_id`-only body shape as
/// `TxnCommit`/`TxnRollback`), so the wire body cannot drift from the proto definition. The stored id
/// is DE-SCOPED to the producer's own client id for a multi-tenant connection (#1170, ITEM 3) via
/// [`strip_tenant_txn_id`], so the listener's echoed answer re-scopes to the same txn (not a double-
/// prefixed one that never resolves).
fn write_txn_check(tenant: Option<&crate::tenant::TenantId>, txn_id: &[u8], out: &mut Vec<u8>) {
    let client_txn_id = strip_tenant_txn_id(tenant, txn_id);
    let mut body = Vec::new();
    // The encode only fails for a txn id over the u16 wire cap, which the lifecycle bounds to 256, so
    // this is infallible in practice; on the unreachable error we simply emit no frame (the txn is
    // re-checked on a later scan).
    if encode_txn_resolve(
        &TxnResolveBody {
            txn_id: client_txn_id,
        },
        &mut body,
    )
    .is_ok()
    {
        reply(out, FrameType::TxnCheck, &body);
    }
}

/// Drives the broker back-check for a producer connection that registered a transaction listener (#640
/// part 2): runs ONE periodic scan tick (find in-doubt txns due for a back-check, push a `TxnCheck`,
/// record the attempt durably, apply the terminal default after the bounded attempt cap), then drains
/// every `TxnCheck` the broker routed to THIS connection onto the wire, FIFO. The scan + drain both run
/// through the single-writer engine; a gone actor is a no-op. The scan is a no-op when there are no
/// in-doubt txns, so a back-checking connection on an idle broker pays ~nothing. A storage error in the
/// scan is swallowed here (the connection is mid-pass and the next scan retries); it never desyncs the
/// wire because no partial frame is written on the scan path.
fn drive_back_check<
    F: Filesystem + Clone + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    member_id: MemberId,
    tenant: Option<&crate::tenant::TenantId>,
    out: &mut Vec<u8>,
) {
    // Run one scan tick (single-writer). A gone actor or a storage error both mean "skip this pass".
    let _ = engine.with(move |e| {
        let _ = e.txn_back_check_tick();
    });
    // Drain the `TxnCheck`s routed to this connection and write them onto its own pass.
    let Ok(checks) = engine.with(move |e| e.drain_txn_checks(member_id)) else {
        return; // a gone actor: the connection is ending, nothing to deliver
    };
    // The drained ids are ALREADY tenant-scoped (`handle_txn_prepare` scoped them before the engine
    // stored them); de-scope each to the producer's own client id for the outbound echo (#1170,
    // ITEM 3), so the listener's answer re-scopes to the same txn rather than a double-prefixed one.
    for check in checks {
        write_txn_check(tenant, &check.txn_id, out);
    }
}

/// How long an answer to a consumer can be held up by messages that it does not get and is not told about, unless
/// its request says how long the answer may take. See [`Session::poll_next`].
const MAX_QUIET_NANOS: u64 = 1_000_000_000;

/// The safety cap on a single pass's pipelined produce window (#450): how many produces a session
/// may PARK (submitted to the actor, ack not yet awaited) before it must release the window. It
/// bounds the parked-reply memory for a buffer packed with tiny PUB frames and matches the actor
/// channel's default bound ([`crate::actor::DEFAULT_CHANNEL_BOUND`]), so a session can never queue
/// more un-awaited produces than the channel was sized for. In practice the window is far smaller:
/// the connection loop hands the session one read buffer at a time.
const MAX_PARKED_PRODUCES: usize = 1024;

/// How long a produce may wait until enough replicas have it (#719). After that its producer gets an
/// error instead of an ack. A producer whose own timeout is longer than this (30 seconds by default) so
/// learns what happened, and a connection thread is not held up for good.
const QUORUM_ACK_LIMIT: Duration = Duration::from_secs(10);

/// The same once the client has closed its side. It may still read, but most likely it is gone.
const QUORUM_ACK_LIMIT_CLOSED: Duration = Duration::from_secs(1);

/// How long the connection loop waits for the replicas before it looks at its socket again.
const QUORUM_ACK_POLL: Duration = Duration::from_millis(5);

/// One produce PARKED in a session's pipelined window (#450): the un-awaited submission plus the
/// QoS-0 marker the reply mapping needs (a fire-and-forget produce gets NO frame for any
/// disposition, the #11 no-frame contract). `Debug` because the window is now a persistent
/// [`Session`] field (#1045), so it rides the struct's derived `Debug`.
#[derive(Debug)]
struct ParkedPub {
    /// What its reply waits for.
    waits_for: WaitsFor,
    /// Whether the producer marked this publish fire-and-forget (QoS-0, #11): suppresses every
    /// reply frame for this produce, exactly like the awaited path.
    fire_and_forget: bool,
    /// Whether this publish is Level 2 (server+client ack, #497): in addition to its durability
    /// `PubAck`, register the durable offset in the engine's bounded confirm registry so a later
    /// consumer ack fires a `ProduceConfirm`. `false` for L0/L1, so their paths are unchanged.
    wants_confirm: bool,
    /// When the produce was submitted, for [`QUORUM_ACK_LIMIT`]. `None` without a cluster.
    submitted: Option<Instant>,
}

/// What the reply of a [`ParkedPub`] waits for.
#[derive(Debug)]
enum WaitsFor {
    /// The submitted-but-not-awaited produce; awaiting it yields the outcome only after the covering
    /// group-commit fsync (I2).
    Outcome(ProduceSubmission),
    /// Enough replicas (#719): the message is durable here at this offset, and the cluster's gate WITHHOLDS
    /// the reply. Only the front of the window ever gets that far, so the gate holds at most one reply of a
    /// connection, and replies keep the order of the requests.
    Replicas(Offset),
}

/// How long [`release_front`] may wait.
#[derive(Clone, Copy)]
enum Wait {
    /// Not at all.
    No,
    /// For the disk, but only a moment for the replicas: the caller has a socket to watch.
    Briefly,
    /// For both, but for the replicas only until the produce is this old.
    UpTo(Duration),
}

/// Writes ONE released produce's wire reply and, for a Level-2 publish (#497), registers its confirm —
/// part of [`release_front`], which every drain path funnels through. `outcome` is the awaited or polled
/// disposition; `fire_and_forget`/`wants_confirm` are the parked entry's markers. Returns the offset of the
/// message if the cluster's gate withholds the reply (#719).
///
/// For a Level-2 publish, AFTER its durability `PubAck` is written (the record is durable first, I2),
/// the durable offset is REGISTERED in the engine's bounded confirm registry against `member_id`, so a
/// later consumer ack in the designated group fires a `ProduceConfirm` back to this producer. The
/// registration is layered ON TOP of the unchanged Level-1 reply; L0/L1 (`wants_confirm == false`)
/// skip it entirely.
fn release_parked_outcome<
    F: Filesystem + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    member_id: MemberId,
    outcome: ProduceOutcome,
    fire_and_forget: bool,
    wants_confirm: bool,
    out: &mut Vec<u8>,
) -> Result<Option<Offset>, SessionError> {
    // A Level-2 publish whose record became durable registers its offset for the consumer-ack
    // confirmation, AFTER the durability ack is written below. Only a fresh `Appended` is a new durable
    // offset to confirm; a dedup hit (`AppendedDuplicate`) returns an ALREADY-confirmed-or-pending
    // earlier offset, a shed/fence/fatal never became durable, and a fire-and-forget L2 is not a thing
    // (L2 is at-least-once). So capture the offset to register only on `Appended`.
    let confirm_offset = match &outcome {
        ProduceOutcome::Appended(offset) if wants_confirm => Some(*offset),
        _ => None,
    };
    let withheld = write_pub_reply_gated(engine, member_id, outcome, fire_and_forget, out)?;
    if let Some(offset) = confirm_offset {
        // Register AFTER the `PubAck` was written: the record is durable (the covering fsync ran before
        // the actor reported `Appended`) and its durability ack is already on the wire, so the Level-2
        // confirm wait is strictly layered on top of the Level-1 durability guarantee. A gone actor here
        // is a no-op (the connection is ending anyway); the registry is bounded, so this can never grow
        // without bound. With a WITHHELD ack it is registered now as well, because a consumer may be faster
        // than the replicas; `drain_produce_confirms` then holds the confirm back until the ack is out.
        let _ = engine.with(move |e| e.register_l2_confirm(offset, member_id));
    }
    Ok(withheld)
}

/// Writes the reply for the FRONT of the parked window and takes it out, waiting as `wait` allows. Returns
/// `false` if the reply is not there yet, or if the window is empty.
///
/// The one release step that every drain path is made of. It only ever looks at the front, so the wire
/// sees the FIFO ack order that the per-connection contract promises (#917). On a fatal outcome the error
/// propagates immediately; the caller drops the remaining parked entries un-replied, which is safe because
/// a batch-covering fsync failure marks EVERY member of the batch fatal (the actor's `flush_pending`) and
/// the session is closing anyway (the actor tolerates a dropped reply receiver).
fn release_front<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
    engine: &E,
    member_id: MemberId,
    parked: &mut VecDeque<ParkedPub>,
    wait: Wait,
    out: &mut Vec<u8>,
) -> Result<bool, SessionError> {
    let Some(ParkedPub {
        waits_for,
        fire_and_forget,
        wants_confirm,
        submitted,
    }) = parked.pop_front()
    else {
        return Ok(false);
    };
    let still_parked = |waits_for, submitted| ParkedPub {
        waits_for,
        fire_and_forget,
        wants_confirm,
        submitted,
    };
    let offset = match waits_for {
        WaitsFor::Replicas(offset) => offset,
        WaitsFor::Outcome(submission) => {
            let outcome = if matches!(wait, Wait::No) {
                match submission.try_take()? {
                    TryTake::Ready(outcome) => outcome,
                    TryTake::NotReady(submission) => {
                        let front = still_parked(WaitsFor::Outcome(submission), submitted);
                        parked.push_front(front);
                        return Ok(false);
                    }
                }
            } else {
                submission.wait()?
            };
            let withheld = release_parked_outcome(
                engine,
                member_id,
                outcome,
                fire_and_forget,
                wants_confirm,
                out,
            )?;
            match withheld {
                Some(offset) => offset,
                None => return Ok(true),
            }
        }
    };
    // Durable here, and withheld until enough replicas have it.
    let submitted = submitted.unwrap_or_else(Instant::now);
    let limit = if let Wait::UpTo(limit) = wait {
        limit
    } else {
        QUORUM_ACK_LIMIT
    };
    let left = limit.saturating_sub(submitted.elapsed());
    let patience = match wait {
        Wait::No => Duration::ZERO,
        Wait::Briefly => left.min(QUORUM_ACK_POLL),
        Wait::UpTo(_) => left,
    };
    if let Some(reply) = engine.next_client_ack(member_id, patience) {
        out.extend_from_slice(&reply);
        return Ok(true);
    }
    if patience < left {
        parked.push_front(still_parked(WaitsFor::Replicas(offset), Some(submitted)));
        return Ok(false);
    }
    // Take the reply back from the gate, or it would later answer another produce.
    engine.drop_client_acks(member_id);
    reply_err_coded(
        out,
        crate::codes::ErrorCode::ERR_NOT_ENOUGH_ISR.as_str(),
        "not enough replicas confirmed the message in time; it may still be delivered",
    );
    Ok(true)
}

/// BLOCK-drains the ENTIRE parked produce window (#450) in submission order. On a cluster that includes
/// the replies that wait for the replicas, for at most [`QUORUM_ACK_LIMIT`] since the produce arrived.
///
/// Used where the whole window's acks belong on the wire before something else (#1045): a non-produce
/// frame's reply, the error for a produce that is refused at once, or the close after a malformed frame.
/// The STEADY-STATE per-pass release does NOT block-await here; it uses [`release_ready_prefix`], which is
/// what lets one connection overlap the next batch with the current batch's fsync.
fn drain_parked<F: Filesystem + 'static, C: Clock + Clone + 'static, E: EngineAccess<F, C>>(
    engine: &E,
    member_id: MemberId,
    parked: &mut VecDeque<ParkedPub>,
    out: &mut Vec<u8>,
) -> Result<(), SessionError> {
    while release_front(engine, member_id, parked, Wait::UpTo(QUORUM_ACK_LIMIT), out)? {}
    Ok(())
}

/// Releases only the READY FRONT PREFIX of the parked window (#1045), without waiting: it STOPS at the
/// first reply that is not there yet and leaves it (and everything behind it) parked. By the
/// per-connection FIFO submission order (#917) a not-ready front implies the rest are also not ready
/// (a later batch cannot commit before an earlier one), so releasing the ready prefix preserves the
/// exact wire ack order while NEVER block-awaiting an un-fsync'd produce. This is the seam that lets a
/// saturating producer keep reading and submitting the next batch instead of stalling the pass on the
/// fdatasync of the batch it just parked.
fn release_ready_prefix<
    F: Filesystem + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    member_id: MemberId,
    parked: &mut VecDeque<ParkedPub>,
    out: &mut Vec<u8>,
) -> Result<(), SessionError> {
    while release_front(engine, member_id, parked, Wait::No, out)? {}
    Ok(())
}

/// Enforces the [`MAX_PARKED_PRODUCES`] memory backstop (#450, #1045): once the persistent window has
/// grown to the cap (acks lagging arrivals), release the ready front prefix and, if that is not enough,
/// BLOCK-drain the front one at a time until the window is back under the cap. Bounds the parked-window
/// memory at exactly `MAX_PARKED_PRODUCES` entries regardless of how far the actor's fsyncs lag; the
/// blocking drain is natural produce backpressure (a new produce waits for an old one to commit).
fn enforce_parked_cap<
    F: Filesystem + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    member_id: MemberId,
    parked: &mut VecDeque<ParkedPub>,
    out: &mut Vec<u8>,
) -> Result<(), SessionError> {
    // Cheap first: release anything already-ready (no block). Usually enough on its own.
    release_ready_prefix(engine, member_id, parked, out)?;
    // Still at the cap: the front is genuinely un-committed, so block on it (backpressure) until the
    // window is bounded again.
    while parked.len() >= MAX_PARKED_PRODUCES {
        release_front(engine, member_id, parked, Wait::UpTo(QUORUM_ACK_LIMIT), out)?;
        release_ready_prefix(engine, member_id, parked, out)?;
    }
    Ok(())
}

/// Like [`write_pub_reply`], but for a FRESH durable `Appended` it routes the wire `PubAck` through the
/// CLUSTER produce-ack gate (#719) FIRST: on a clustered `C2-fsync` produce to a led partition the gate
/// PARKS the ack (returns [`AckDisposition::Parked`]) and this WITHHOLDS the frame and returns the offset.
/// The data plane releases it once the ISR quorum has fsync'd the offset, and [`release_front`] then
/// takes it ([`EngineAccess::next_client_ack`]). For every OTHER outcome — and for
/// `Appended` on a SINGLE-NODE / no-cluster broker (the gate returns `None`), a non-`C2-fsync` level, or
/// a non-led partition (the gate returns `WriteNow`) — it writes the SAME bytes immediately, BYTE-FOR-
/// BYTE today's path. A fire-and-forget produce never reaches the gate (its `Appended` is
/// `FireAndForgetAppended`, a no-frame outcome).
///
/// # Single-node byte-identical
/// On a single-node / no-cluster broker `engine.has_client_ack_gate()` is `false` (a cheap local bool,
/// zero work), so the `Appended` arm writes the `PubAck` DIRECTLY — same frame, same order, NO temp
/// allocation, NO lock, byte-for-byte [`write_pub_reply`]. The gate is consulted (and the bytes built
/// for it) ONLY on a clustered serve past bootstrap.
fn write_pub_reply_gated<
    F: Filesystem + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    member_id: MemberId,
    outcome: ProduceOutcome,
    fire_and_forget: bool,
    out: &mut Vec<u8>,
) -> Result<Option<Offset>, SessionError> {
    // Both a fresh `Appended` and a dedup-hit `AppendedDuplicate` must clear the C2-fsync quorum gate
    // before their ack is released: an idempotent RETRY of a C2-fsync produce whose original offset is
    // NOT yet quorum-committed must NOT get an immediate `PubAckDuplicate` for a record that is durable
    // only on the leader (#917). They differ ONLY in the reply FRAME TYPE (`PubAck` vs `PubAckDuplicate`)
    // and the gate keys on the (original) offset, so a duplicate releases exactly when the original is
    // quorum-fsync'd — immediately if it already is. A fire-and-forget produce never yields either
    // outcome (it yields `FireAndForgetAppended`), so this never withholds a no-reply produce.
    let gated = match &outcome {
        ProduceOutcome::Appended(offset) => Some((*offset, FrameType::PubAck)),
        // Only a REPLY-wanting duplicate is gated. Today a fire-and-forget produce never reaches this
        // reply path at all (a QoS-0 publish early-returns into the no-reply L0 batch before a
        // `ParkedPub` is pushed, so `fire_and_forget` is always `false` here). Guard on the flag anyway
        // as defense-in-depth: the actor's dedup path yields `AppendedDuplicate` regardless of the flag
        // (unlike the fresh-append path, which maps a QoS-0 produce to `FireAndForgetAppended`), so a
        // future routing change must not be able to quorum-gate or write a frame for a QoS-0 duplicate.
        ProduceOutcome::AppendedDuplicate(offset) if !fire_and_forget => {
            Some((*offset, FrameType::PubAckDuplicate))
        }
        _ => None,
    };
    if let Some((offset, frame_type)) = gated {
        // SINGLE-NODE / no-cluster FAST PATH (zero added cost): with NO cluster gate the produce-ack is
        // written DIRECTLY into `out`, byte-for-byte today's path — no temp allocation, no lock, no extra
        // work. `has_client_ack_gate` is a cheap local bool (default `false`), so the non-cluster hot
        // path never even builds the bytes the gate would need.
        if !engine.has_client_ack_gate() {
            reply_pub_ack(out, frame_type, offset);
            return Ok(None);
        }
        // CLUSTERED path: build the EXACT wire reply bytes the immediate-ack path would write, then let
        // the gate decide whether to write them now or withhold them for quorum-fsync.
        let mut reply_bytes = Vec::with_capacity(11);
        reply_pub_ack(&mut reply_bytes, frame_type, offset);
        match engine.client_ack_disposition(member_id, offset.get(), reply_bytes) {
            // The gate vanished between the bool check and here (a teardown race), or handed the bytes
            // back (non-C2-fsync level, or a partition this node does not lead): write them now,
            // byte-identical.
            None => {
                reply_pub_ack(out, frame_type, offset);
            }
            Some(crate::cluster::dataplane::AckDisposition::WriteNow(bytes)) => {
                out.extend_from_slice(&bytes);
            }
            // Clustered C2-fsync to a led partition that is not on enough replicas yet: WITHHOLD the wire
            // reply. No false ack below min_isr (the gate releases nothing).
            Some(crate::cluster::dataplane::AckDisposition::Parked) => return Ok(Some(offset)),
            // The partition's parked-ack backlog is at its cap (#864): an unsatisfiable ISR is already
            // withholding the cap's worth of acks and nothing is draining, so the data plane refused to
            // park another rather than grow memory toward OOM. Reply with an explicit, typed error (the
            // honest unavailable-over-unsafe signal) so the producer backs off — NEVER a PubAck (the
            // record is durable on the leader but is NOT quorum-fsync'd, so acking it would be a lie).
            // The connection stays open; the producer can retry once the ISR recovers.
            Some(crate::cluster::dataplane::AckDisposition::Rejected) => {
                reply_err_coded(
                    out,
                    crate::codes::ErrorCode::ERR_NOT_ENOUGH_ISR.as_str(),
                    "not enough in-sync replicas to quorum-commit; retry",
                );
            }
        }
        return Ok(None);
    }
    write_pub_reply(outcome, fire_and_forget, out).map(|()| None)
}

/// The message of a client as the engine gets it. It cannot borrow the wire body, which is in the input buffer of the
/// connection, so its bytes are copied once, and only referred to from then on (#474).
///
/// `importer` is the tenant of the client if the stream belongs to another one.
fn owned_append(
    message: &PubBody<'_>,
    importer: Option<&crate::tenant::TenantId>,
    enqueue_monotonic_nanos: u64,
) -> OwnedAppend {
    // A LEVEL-0 publish is the generalized fire-and-forget, whichever of its two encodings the producer used.
    let ack_level = pub_ack_level(message.flags);
    OwnedAppend {
        timestamp_ms: message.timestamp_ms,
        // The wire-only bits (dedup bit 7, fire-and-forget bit 6, the ack-level field bits 3..=4, and the
        // idempotent-sequence bit 5, #33/#11/#494/#638) are no record state. The other fields say the same.
        flags: message.flags & !PUB_WIRE_ONLY_FLAGS,
        key: Bytes::copy_from_slice(message.key),
        headers: Bytes::copy_from_slice(message.headers),
        payload: Bytes::copy_from_slice(message.payload),
        body_checksums: None,
        dedup: message.dedup.map(|d| OwnedDedup {
            producer_id: match importer {
                Some(tenant) => producer_of_importer(tenant, d.producer_id).into(),
                None => Bytes::copy_from_slice(d.producer_id),
            },
            epoch: d.epoch,
            msg_id: Bytes::copy_from_slice(d.msg_id),
            seq: d.seq,
        }),
        // For the admission SOJOURN of the CoDel shed (#68), so it is read just before the message goes to the actor.
        enqueue_monotonic_nanos,
        fire_and_forget: matches!(ack_level, AckLevel::NoAck),
        ack_level,
    }
}

/// Publishes a message to a named stream, or with a subject, in ONE actor job, and answers when it is durable. A producer
/// whose number says that the message is there already gets `PubAckDuplicate`, exactly as from the default stream.
///
/// # Errors
/// [`SessionError::EngineFatal`] if the log of the stream does not take messages any more: that ends the session, exactly
/// like the default produce path. And [`SessionError::ActorGone`].
fn publish_and_answer<
    F: Filesystem + Clone + 'static,
    C: Clock + Clone + 'static,
    E: EngineAccess<F, C>,
>(
    engine: &E,
    stream: &str,
    subject: &[u8],
    priority: u8,
    append: OwnedAppend,
    out: &mut Vec<u8>,
) -> Result<(), SessionError> {
    // Every message goes to the shard of its stream (#811). With one shard, that is always 0.
    let shard = crate::actor::shard_of(stream, engine.shard_count());
    let fire_and_forget = append.fire_and_forget;
    let (stream, subject) = (stream.to_owned(), subject.to_vec());
    let outcome = engine.with_on_shard(shard, move |e| {
        let to = Destination {
            stream: &stream,
            subject: &subject,
            priority,
        };
        let outcome = e.publish(&to, &append.message(), append.dedup_request());
        if matches!(outcome, Ok(AppendOutcome::Appended(_))) {
            // The per-ack-level PRODUCE throughput (#571) is the count of all messages that are stored.
            e.record_produce_ack_level(append.ack_level);
        }
        outcome
    })?;
    let outcome = match outcome {
        Ok(outcome) => outcome.into(),
        Err(e) if e.is_fatal() => ProduceOutcome::Fatal(e),
        // A non-fatal storage shed (a byte-cap drop, etc.) is a typed, connection-preserving reject, never a silent drop.
        Err(e) => {
            if !fire_and_forget {
                reply_err_coded(out, e.code().as_str(), &e.to_string());
            }
            return Ok(());
        }
    };
    write_pub_reply(outcome, fire_and_forget, out)
}

/// Maps one produce outcome to its wire reply, byte-identical to the pre-pipelining inline match:
/// exactly one frame for a non-fire-and-forget produce (`PubAck`, `PubAckDuplicate`, or a typed
/// `Err`), and NO frame for a fire-and-forget one (#11). A fatal outcome ends the session.
fn write_pub_reply(
    outcome: ProduceOutcome,
    fire_and_forget: bool,
    out: &mut Vec<u8>,
) -> Result<(), SessionError> {
    match outcome {
        ProduceOutcome::Appended(offset) => {
            reply_pub_ack(out, FrameType::PubAck, offset);
            Ok(())
        }
        // A FIRE-AND-FORGET (QoS-0, #11, #402) produce sends NO frame, in BOTH dispositions: when
        // APPENDED durably (the producer fired and forgot; the record is durable via the covering
        // group-commit fsync, exactly like a normal produce, the client simply did not wait for
        // the ack) and when DROPPED by the fire-and-forget token bucket (#336) under load (the
        // QoS-0 producer accepts loss by contract; the drop was counted in
        // `ironbus_fire_and_forget_shed_total`). The connection stays open either way.
        ProduceOutcome::FireAndForgetAppended(_) | ProduceOutcome::FireAndForgetDropped => Ok(()),
        // A BENIGN dedup hit (#33): the `msg_id` was already in the producer's window, so the
        // broker returns the ORIGINAL offset via the NEW PubAckDuplicate frame (the frozen PubAck
        // body is untouched). It is a SUCCESS (`rc = 0`, `duplicate = true`), never an error, so an
        // idempotent retry over a lossy edge link does not loop. The fire-and-forget arm is
        // defense-in-depth (a QoS-0 publish does not reach this reply path today): the actor's dedup
        // path yields `AppendedDuplicate` regardless of the flag, so honor the QoS-0 no-frame contract
        // here, exactly like every other outcome's fire-and-forget arm.
        ProduceOutcome::AppendedDuplicate(offset) => {
            if !fire_and_forget {
                reply_pub_ack(out, FrameType::PubAckDuplicate, offset);
            }
            Ok(())
        }
        // A stale-epoch fence (#33): a zombie session reused an old `producer_id` with an epoch
        // below the broker's known high-water. Reject it with a distinct, stable message; the
        // connection stays open so the producer can re-handshake with a fresh epoch.
        ProduceOutcome::Fenced => {
            if !fire_and_forget {
                reply_err_coded(
                    out,
                    crate::codes::ErrorCode::ERR_PRODUCER_FENCED.as_str(),
                    "fenced: stale producer epoch",
                );
            }
            Ok(())
        }
        // An out-of-order idempotent SEQUENCE (V2-M8): a sequenced publish skipped past the
        // next-expected sequence (the Kafka OutOfOrderSequence rejection), so nothing was appended and
        // a later retry of the skipped seq cannot double-append. Reject it with a distinct, stable
        // code; the connection stays open so the producer can resync from the expected sequence.
        ProduceOutcome::OutOfOrder { expected } => {
            if !fire_and_forget {
                reply_err_coded(
                    out,
                    crate::codes::ErrorCode::ERR_OUT_OF_ORDER_SEQUENCE.as_str(),
                    &format!("out-of-order producer sequence: the next one is {expected}"),
                );
            }
            Ok(())
        }
        // A fatal error (frozen writer) would fail every future produce, so end the
        // session rather than masquerade as a transient failure.
        ProduceOutcome::Fatal(e) => {
            // The session ends either way; for a fire-and-forget produce even this frame is
            // suppressed (the client detects the close out of band, never a desync).
            if !fire_and_forget {
                reply_err(out, "fatal storage error");
            }
            Err(SessionError::EngineFatal(e))
        }
        // The durable-log byte cap shed (drop-new), or a full disk: a distinct, stable message
        // so a producer can tell a deliberate shed from a transient failure. The connection
        // stays open, so the producer can keep going (a later produce succeeds once there is
        // space again).
        ProduceOutcome::AtCapacity => {
            if !fire_and_forget {
                reply_err_coded(
                    out,
                    crate::codes::ErrorCode::ERR_AT_CAPACITY.as_str(),
                    "at capacity",
                );
            }
            Ok(())
        }
        // The CoDel load-shed (#68): the broker is overloaded past the controlled-delay target,
        // so this NEW produce was shed to protect tail latency. A distinct, stable message so a
        // producer can tell a latency-load shed from a disk-full shed (`at capacity`) or a
        // transient failure. The connection stays open: a later produce succeeds once the standing
        // delay clears. It NEVER dropped an already-accepted record (the shed is decided before the
        // append), so I2 holds. The structured machine-actionable retry hint (`retry_after_ms` /
        // `shed`) waits on the frozen-protocol extension (#11), per docs/BACKPRESSURE.md; until
        // then the shed rides the existing bare `Err` frame, exactly like the byte-cap shed.
        ProduceOutcome::Shed => {
            if !fire_and_forget {
                reply_err(out, "shed under load");
            }
            Ok(())
        }
        // An fsync-HEADROOM shed (#378): the un-fsynced backlog (the loss window / RAM bound) is
        // at its configured headroom and a group-commit drain could not free it (a relaxed
        // durability level deferring the fsync), so this NEW produce is shed to keep the backlog
        // bounded. A distinct, stable message so a producer can tell it from the CoDel latency
        // shed ("shed under load") and the disk-full byte-cap shed ("at capacity"). The connection
        // stays open (a later produce succeeds once the writer catches up); no accepted record is
        // dropped, so this is reject-new-work only, like the byte-cap shed.
        ProduceOutcome::WalHeadroomShed => {
            if !fire_and_forget {
                reply_err(out, "wal fsync headroom exhausted");
            }
            Ok(())
        }
        ProduceOutcome::Failed(ref e) => {
            if !fire_and_forget {
                // The two DELAYED-delivery rejects (#555) — an over-max `DLY1` request and a raw
                // wire `DUE1` injection — are TYPED, stable rejections the producer can branch on
                // (resubmit under the bound / switch to a `DLY1` request), so each carries its
                // frozen code + self-describing message instead of the anonymous fallback. Every
                // other transient failure keeps the historical uncoded "produce failed"
                // byte-for-byte.
                if matches!(
                    e,
                    crate::engine::EngineError::DelayTooLong { .. }
                        | crate::engine::EngineError::DueTimeInjected { .. }
                ) {
                    reply_err_coded(out, e.code().as_str(), &e.to_string());
                } else {
                    reply_err(out, "produce failed");
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::actor::DirectEngine;
    use crate::engine::{DiskFullPolicy, Engine, EngineConfig, Poll};
    use ironbus_core::clock::ManualClock;
    use ironbus_core::delivery::DeliveryConfig;
    use ironbus_core::keyshared::KeyOrdering;
    use ironbus_core::lease::{Held, LeaseConfig};
    use ironbus_core::types::RecordFlags;
    use ironbus_proto::message::{
        decode_deliver, decode_pub_ack, encode_ack, encode_pub, encode_txn_prepare,
        encode_txn_resolve, AckBody, PubBody, PubDedup, TxnPrepareBody, TxnResolveBody,
        PUB_FLAG_ACK_LEVEL_SHIFT, PUB_FLAG_FIRE_AND_FORGET,
    };
    use ironbus_storage::fs::InMemoryFs;
    use ironbus_storage::log::{Append, LogConfig};
    use std::sync::Arc;

    mod consumer;
    mod large;
    mod members;
    mod numbered;
    mod parts;
    mod passes;
    mod streaming;
    mod waiting;

    /// #811 C2 ROUTE-COMPLETENESS LINT — the safety net for the future owner-gated K > 1 append-shard flip.
    ///
    /// Proves that EVERY per-NAMED-stream engine verb dispatched in the PRODUCTION (non-test) code of
    /// EVERY file that can reach the actor is routed through `with_on_shard(shard_of(stream), …)`, never
    /// plain `with(…)`, so a produce, consume, ack, cursor-checkpoint, declare, subscribe, or membership
    /// op ALWAYS lands on the shard that OWNS that stream's log/cursors. At K = 1
    /// `with_on_shard(0, …) == with(…)`, so this is inert today; it is the tripwire that catches a NEW
    /// per-stream verb (or a missed conversion) being routed to the WRONG shard once the flip spawns K
    /// actors — a miss is a SILENT DATA DEFECT (e.g. a cursor checkpoint persisted on the wrong shard →
    /// nowhere → mass redelivery on restart).
    ///
    /// It source-scans every production file that dispatches engine verbs — `session.rs` (the
    /// SUB/ACK/FLOW/DECLARE/produce verbs), `server.rs` (the clean-disconnect + per-pass cursor
    /// checkpoints — the two misses that slipped past the ORIGINAL `session.rs`-only lint, #1177), and
    /// `health.rs` (its admin/metrics snapshots dispatch engine reads through `with` too; scanned for
    /// defense-in-depth even though today they read only GLOBAL aggregates) — cuts each file's `mod tests`
    /// out (so this very verb list and the fixtures' direct `&mut Engine` calls are not scanned), then for
    /// every enumerated verb call locates its ENCLOSING dispatch opener (the NEAREST preceding `.with(` vs
    /// `.with_on_shard(`). A verb under a plain `.with(` FAILS.
    ///
    /// `PER_STREAM_VERBS` is the EXHAUSTIVE per-named-stream surface (every `engine.rs` method that
    /// resolves `StreamId::named(stream)` and touches THAT stream's own log / durable cursors / work-group
    /// membership+leases / partition sub-logs / priority lanes / per-stream subscription+filter+ordering).
    /// GLOBAL / cross-shard verbs are deliberately EXCLUDED — routing them to `shard_of(stream)` would be
    /// WRONG at K > 1 because they do NOT key on one stream's shard: the default-stream `*_in` family
    /// (`ack_in`/`nack_in`/`term_in`/`progress_in`/`cumulative_ack_in`/…, all pinned to shard 0), the
    /// GLOBAL subject-binding registry (`bind_subject`, read off-actor via `binding_snapshot`), the GLOBAL
    /// txn 2PC coordinator (`txn_prepare`/`txn_commit`/`txn_rollback`, keyed by `txn_id` — the stream is
    /// only the eventual-produce destination metadata), and the broker-global mirror config
    /// (`is_mirror_read_only`). Those are owner-gated C5/C6 subsystems, out of scope for this inert-at-K=1 phase.
    #[test]
    fn every_named_stream_verb_routes_through_with_on_shard() {
        const PER_STREAM_VERBS: &[&str] = &[
            // Synchronous id-routed produce into a named stream's OWN log.
            "publish",
            "produce_in_stream",
            "produce_in_stream_with_subject",
            "produce_in_stream_prioritized",
            // Durable work-group cursor checkpoints (the #1177 blocking miss lived here).
            "save_group",
            "save_group_if_due",
            // Stream lifecycle — materializes the stream's own log / partition sub-logs / priority lanes.
            "declare_stream",
            "declare_partitioned_stream",
            "declare_priority_stream",
            // Whole-stream consume + ack + committed-cursor read on the stream's own work-group.
            "ack_in_stream",
            "settle",
            "held_by",
            "mark_undelivered",
            "patience_with",
            "poll_group",
            "poll_in_stream",
            "poll_in_stream_member",
            "committed_offset_in_stream",
            // Durable head / existence / residency reads of the stream's own log.
            "stream_head",
            "stream_exists",
            "is_named_stream_resident",
            // Partition twins — a partition's records live on its stream's shard.
            "partition_count_of",
            "poll_partition",
            "ack_partition",
            "committed_offset_in_partition",
            // Priority twins — a priority stream's lanes live on its stream's shard.
            "is_priority_stream",
            "poll_priority",
            "ack_priority",
            "committed_offset_in_priority_lane",
            // Named-stream fetch / resolve-time / stream-commit (Tier-S + replay).
            "stream_fetch_in_stream",
            "stream_fetch_raw_in_stream",
            "stream_fetch_fd_in_stream",
            "stream_resolve_time_in_stream",
            "stream_commit_in_stream",
            // Per-stream subscription + membership.
            "subscribe",
            "unsubscribe",
            "is_ephemeral_in_stream",
            "subscriber_count_in_stream",
            "join_member_in_stream",
            "leave_member_in_stream",
            "pause_group_in_stream",
            // Per-stream work-group configuration + routing reads.
            "set_key_ordering_in_stream",
            "key_ordering_in_stream",
            "set_streaming_in_stream",
            "is_streaming_in_stream",
            "busy_keys_in_stream",
            "route_decision_in_stream",
            "subject_filter_in_stream",
            "set_subject_filter_in_stream",
        ];
        // Scan EVERY production file that dispatches engine verbs. The ORIGINAL lint scanned `session.rs`
        // ALONE, so the two mis-routed `server.rs` checkpoint verbs slipped through green (#1177).
        const FILES: &[(&str, &str)] = &[
            ("session.rs", include_str!("session.rs")),
            ("server.rs", include_str!("server.rs")),
            ("health.rs", include_str!("health.rs")),
        ];
        let mut violations: Vec<String> = Vec::new();
        for &(fname, src) in FILES {
            // Everything from the declaration of the module `tests` on is test-only (a verb list + the fixtures'
            // direct `&mut Engine` calls), so scan ONLY the production prefix before it. On Windows, the lines
            // can end with a carriage return.
            let is_before_tests =
                |line: &&str| !matches!(line.trim_end(), "mod tests {" | "pub(crate) mod tests {");
            let prod: String = src
                .split_inclusive('\n')
                .take_while(is_before_tests)
                .collect();
            for verb in PER_STREAM_VERBS {
                let needle = format!(".{verb}(");
                let mut from = 0usize;
                while let Some(rel) = prod[from..].find(&needle) {
                    let idx = from + rel;
                    from = idx + needle.len();
                    let before = &prod[..idx];
                    let plain = before.rfind(".with(");
                    // `Session::with_group` goes through `with_on_shard`, too.
                    let sharded = before
                        .rfind(".with_on_shard(")
                        .max(before.rfind(".with_group("));
                    // The enclosing dispatch is the NEAREST preceding opener. Dispatch closures never nest
                    // a second `with`/`with_on_shard` before the verb, so nearest == enclosing.
                    let enclosed_by_plain_with = match (plain, sharded) {
                        // Both openers precede the verb: the enclosing one is the NEARER (larger index).
                        (Some(p), Some(s)) => p > s,
                        // Only `with_on_shard` precedes it → routed, good.
                        (None, Some(_)) => false,
                        // Only plain `with` precedes it, OR — a refactor hazard — NEITHER opener does (a
                        // per-stream verb called outside any dispatch closure): treat as plain, flag it.
                        _ => true,
                    };
                    if enclosed_by_plain_with {
                        let line = before.bytes().filter(|&b| b == b'\n').count() + 1;
                        violations.push(format!(
                            "`{verb}` at {fname}:{line} is dispatched through plain `with`, it must go \
                             through `with_on_shard(shard_of(stream), …)`"
                        ));
                    }
                }
            }
        }
        assert!(
            violations.is_empty(),
            "#811 route-completeness: {} per-named-stream verb call(s) still route through plain `with` \
             instead of `with_on_shard`, so a future K > 1 append-shard flip would land them on the \
             WRONG shard:\n{}",
            violations.len(),
            violations.join("\n"),
        );
    }

    /// What the connection of `session` is working on.
    fn held<F, C, E>(session: &Session, engine: &E) -> Held
    where
        F: Filesystem + 'static,
        C: Clock + Clone + 'static,
        E: EngineAccess<F, C>,
    {
        let member = session.member_id.0;
        let held = session.with_group(engine, move |e, group| e.held_by(group, member));
        held.unwrap()
    }

    /// The shared session-test engine config, factored out so the pipelined-window test (#450) can
    /// open the SAME config over a fault-injecting filesystem (to count fsyncs).
    fn test_config() -> EngineConfig {
        EngineConfig {
            // Min-splice threshold OFF (`0` = splice every non-empty run) in the shared test config
            // (#1198), so the sendfile differential tests keep exercising the splice path over their
            // deliberately tiny runs; the threshold-routing tests set a non-zero value explicitly.
            min_splice_bytes: 0,
            consume_longpoll_ms: 0,
            storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
            compression: ironbus_core::compress::Codec::None,
            log: LogConfig::default(),
            lease: LeaseConfig {
                visibility_nanos: 30,
                hard_cap_nanos: 100,
            },
            delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
            max_in_flight: 10,
            consumer_credit: 64,
            consumer_credit_bytes: 0,
            checkpoint_interval: 1024,
            max_acked_ahead_runs: 1024,
            max_retained_bytes: 0,
            max_age_ms: 0,
            max_messages: 0,
            max_groups: crate::engine::DEFAULT_MAX_GROUPS,
            // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
            max_streams: 0,
            max_open_streams: 0,
            max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
            group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
            ram_ceiling_bytes: 0,
            disk_full_policy: DiskFullPolicy::DropNew,
            dedup: ironbus_core::dedup::DedupConfig::default(),
            durability_level: crate::engine::DurabilityLevel::Sync,
            flush_interval_ms: 0,
            flush_max_bytes: 0,
            // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
            // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
            codel_target_ms: 0,
            codel_interval_ms: 0,
            retry_budget_ratio_per_million: 0,
            retry_budget_window_ms: 0,
            fire_and_forget_msg_rate: 0,
            fire_and_forget_byte_rate: 0,
            fire_and_forget_refill_ms: 0,
            egress_limit: 0,
            wal_fsync_headroom_bytes: 0,
            sync_max_dirty_bytes: 0,
            // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
            // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
            default_message_ttl_ms: 0,
            max_delay_ms: 0,
            dead_letter_exchange: None,
            dead_letter_expired: false,
        }
    }

    fn engine() -> Engine<InMemoryFs, ManualClock> {
        Engine::open(InMemoryFs::new(), ManualClock::new(), test_config()).unwrap()
    }

    /// Decodes one response frame from the front of `out`.
    fn one_response(out: &[u8]) -> (FrameType, Vec<u8>) {
        match decode_frame(out).unwrap() {
            FrameDecode::Frame { type_tag, body, .. } => {
                (FrameType::from_u8(type_tag).unwrap(), body.to_vec())
            }
            FrameDecode::Incomplete { .. } => panic!("expected a complete response"),
        }
    }

    fn frame(ty: FrameType, body: &[u8]) -> Vec<u8> {
        let mut v = Vec::new();
        encode_frame(ty, body, &mut v).unwrap();
        v
    }

    /// Decodes every complete frame in `out`.
    fn decode_all(out: &[u8]) -> Vec<(FrameType, Vec<u8>)> {
        let mut frames = Vec::new();
        let mut off = 0;
        while off < out.len() {
            match decode_frame(&out[off..]).unwrap() {
                FrameDecode::Frame {
                    type_tag,
                    body,
                    consumed,
                } => {
                    frames.push((FrameType::from_u8(type_tag).unwrap(), body.to_vec()));
                    off += consumed;
                }
                FrameDecode::Incomplete { .. } => break,
            }
        }
        frames
    }

    /// The producer of the messages with numbers. A client that gets such a message does not get the mark of its producer.
    const PRODUCER: &[u8] = b"\xf5 producer";

    /// Whether a client would find [`PRODUCER`] in its messages. It cannot read what comes after a damaged message in a batch.
    fn shows_a_mark(frames: &[u8]) -> bool {
        let has_id = |bytes: &[u8]| {
            let mut places = bytes.windows(PRODUCER.len());
            bytes.contains(&PRODUCER[0]) && places.any(|found| found == PRODUCER)
        };
        let is_in_batch = |body| {
            let (_, mut rest) = ironbus_proto::message::decode_deliver_batch(body).unwrap();
            while let Ok((message, len)) = ironbus_core::codec::decode(rest) {
                if has_id(message.headers) {
                    return true;
                }
                rest = &rest[len..];
            }
            false
        };
        has_id(frames)
            && decode_all(frames)
                .iter()
                .any(|(frame_type, body)| match frame_type {
                    FrameType::DeliverBatch => is_in_batch(body),
                    _ => has_id(body),
                })
    }

    /// What a client gets with one pass over its requests.
    struct Pass {
        frames: Vec<u8>,
        /// So many batches came straight from the disk. That is only possible on Linux.
        spliced: usize,
        /// Whether the server looks after it if the position of the group has to be saved.
        committed_progress: bool,
    }

    /// Goes through the requests of a client as the server does: if a pass does not need more bytes, the next one follows as
    /// soon as `send` has got what this one has for the client.
    fn each_pass<F: Filesystem + Clone + 'static, C: Clock + Clone + 'static>(
        session: &mut Session,
        engine: &impl EngineAccess<F, C>,
        mut requests: &[u8],
        mut send: impl FnMut(&Session, Pass),
    ) {
        for _ in 0..10_000 {
            let mut out = Vec::new();
            let progress = session.process(engine, requests, &mut out).unwrap();
            let sends = !out.is_empty();
            #[cfg(target_os = "linux")]
            let (frames, spliced) = {
                let splices = session.take_splices();
                let frames = sendfile_zerocopy::reconstruct_wire(&out, &splices);
                (frames, splices.len())
            };
            #[cfg(not(target_os = "linux"))]
            let (frames, spliced) = (out, 0);
            assert!(!shows_a_mark(&frames), "this is not for clients");
            let pass = Pass {
                frames,
                spliced,
                committed_progress: progress.committed_progress,
            };
            send(session, pass);
            requests = &requests[progress.consumed..];
            if progress.needed > 0 {
                assert!(requests.len() < progress.needed);
                assert!(session.unfinished.is_none(), "an answer has no end");
                return;
            }
            assert!(progress.consumed > 0 || sends, "a pass has to do something");
        }
        panic!("there is no end");
    }

    /// The same without anything in between.
    fn passes<F: Filesystem + Clone + 'static, C: Clock + Clone + 'static>(
        session: &mut Session,
        engine: &impl EngineAccess<F, C>,
        requests: &[u8],
    ) -> Vec<Pass> {
        let mut passes = Vec::new();
        each_pass(session, engine, requests, |_, pass| passes.push(pass));
        passes
    }

    /// The complete answers to these requests.
    fn answers<F: Filesystem + Clone + 'static, C: Clock + Clone + 'static>(
        session: &mut Session,
        engine: &impl EngineAccess<F, C>,
        requests: &[u8],
    ) -> Vec<u8> {
        let passes = passes(session, engine, requests).into_iter();
        passes.flat_map(|pass| pass.frames).collect()
    }

    fn produce<C: Clock + Clone>(e: &DirectEngine<InMemoryFs, C>, payload: &[u8]) {
        e.engine_mut()
            .produce(&Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload,
            })
            .unwrap();
    }

    fn engine_with(
        clock: Arc<ManualClock>,
        max_deliver: u32,
    ) -> Engine<InMemoryFs, Arc<ManualClock>> {
        Engine::open(
            InMemoryFs::new(),
            clock,
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(max_deliver, false, vec![]).unwrap(),
                max_in_flight: 10,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    /// An engine over a shared clock with a small segment cap, a durable-log byte cap, and the
    /// disk-full DROP-OLDEST policy, for the below-earliest truncation wire test (#82, #84).
    fn engine_drop_oldest(
        clock: Arc<ManualClock>,
        max_total_bytes: u64,
    ) -> Engine<InMemoryFs, Arc<ManualClock>> {
        Engine::open(
            InMemoryFs::new(),
            clock,
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig {
                    max_segment_bytes: 160,
                    max_total_bytes,
                    ..LogConfig::default()
                },
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight: 64,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropOldest,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    #[test]
    fn a_truncated_consumer_gets_exactly_one_truncated_frame_and_stays_connected() {
        // Under DropOldest, a stuck consumer whose records were force-reaped gets EXACTLY ONE
        // Truncated frame on its next fetch, the connection stays open, and a later fetch delivers
        // normally without re-truncating the same gap.
        let clock = Arc::new(ManualClock::new());
        // Measure one record's framed bytes, then size the cap to ~4 records.
        let one = {
            let probe = DirectEngine::new(engine_drop_oldest(Arc::clone(&clock), 0));
            produce(&probe, &[0xab; 16]);
            let bytes = probe.engine_mut().durable_record_bytes();
            bytes
        };
        let e = DirectEngine::new(engine_drop_oldest(Arc::clone(&clock), 4 * one));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();

        // Produce offset 0, then the session leases it (a stuck consumer: it never acks).
        produce(&e, &[0xab; 16]);
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_tokens(&out).len(), 1, "leased offset 0");
        // The producer races past the cap so DropOldest force-reaps the leased records.
        for _ in 0..20 {
            produce(&e, &[0xab; 16]);
        }
        assert!(
            e.engine_mut().earliest_retained_offset().get() > 0,
            "the leased records were force-reaped"
        );

        // The next fetch returns EXACTLY ONE Truncated frame (then a FlowEnd terminator), and the
        // session stays open (process returns Ok). The first Truncated consumes a credit slot, so
        // with a credit of 1 the batch is just the advisory.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .expect("the session stays open after a truncation");
        let frames = decode_all(&out);
        let truncated: Vec<_> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Truncated)
            .collect();
        assert_eq!(
            truncated.len(),
            1,
            "exactly one Truncated frame: {frames:?}"
        );
        // The advisory body decodes to the new earliest-retained offset and the skipped count.
        let body = ironbus_proto::message::decode_truncated(&truncated[0].1)
            .expect("valid Truncated body");
        assert_eq!(
            body.earliest_retained,
            e.engine_mut().earliest_retained_offset().get()
        );
        assert!(body.skipped > 0, "the consumer skipped a non-empty span");
        assert_eq!(
            frames.last().map(|(ty, _)| *ty),
            Some(FrameType::FlowEnd),
            "the batch still terminates with FlowEnd"
        );

        // A later fetch delivers normally and does NOT emit another Truncated frame for the gap.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames2 = decode_all(&out);
        assert!(
            !frames2.iter().any(|(ty, _)| *ty == FrameType::Truncated),
            "no re-truncation of the same gap: {frames2:?}"
        );
        assert!(
            frames2.iter().any(|(ty, _)| *ty == FrameType::Deliver),
            "delivery resumes from the oldest retained record: {frames2:?}"
        );
    }

    /// A `Connect` body that advertises the gap-marker capability (#346).
    fn gap_marker_connect_body() -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: true,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: false,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut body,
        );
        body
    }

    #[test]
    fn the_info_confirms_the_gap_marker_capability_only_when_the_client_advertises_it() {
        // The server confirms the gap-marker capability in Info iff the client advertised it (#346):
        // an old (empty) Connect gets gap_marker=false, an advertising Connect gets gap_marker=true.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_drop_oldest(Arc::clone(&clock), 0));

        let mut s_old = Session::new();
        let mut out = Vec::new();
        s_old
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info);
        assert!(
            !ironbus_proto::message::decode_info(&body)
                .unwrap()
                .gap_marker,
            "an old (empty) Connect is NOT confirmed for gap markers"
        );

        let mut s_new = Session::new();
        out.clear();
        s_new
            .process(
                &e,
                &frame(FrameType::Connect, &gap_marker_connect_body()),
                &mut out,
            )
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info);
        assert!(
            ironbus_proto::message::decode_info(&body)
                .unwrap()
                .gap_marker,
            "an advertising Connect IS confirmed for gap markers"
        );
    }

    #[test]
    fn a_gap_marker_consumer_gets_a_gap_marker_not_truncated_with_the_exact_range_and_reason() {
        // TEETH (#346): a consumer that negotiated the gap marker, reading across a force-reaped
        // (trimmed) span, receives EXACTLY ONE GapMarker (tag 21) and NO legacy Truncated frame
        // (no double-signal); the marker's [from, to) and reason match the reaped span, delivery
        // resumes at `to`, and a later contiguous fetch emits NO spurious marker.
        let clock = Arc::new(ManualClock::new());
        let one = {
            let probe = DirectEngine::new(engine_drop_oldest(Arc::clone(&clock), 0));
            produce(&probe, &[0xab; 16]);
            let bytes = probe.engine_mut().durable_record_bytes();
            bytes
        };
        let e = DirectEngine::new(engine_drop_oldest(Arc::clone(&clock), 4 * one));
        let mut s = Session::new();
        let mut out = Vec::new();
        // Connect WITH the gap-marker capability.
        s.process(
            &e,
            &frame(FrameType::Connect, &gap_marker_connect_body()),
            &mut out,
        )
        .unwrap();

        // Lease offset 0 (a stuck consumer: the cursor sits at 0), then race the producer past the
        // cap so DropOldest force-reaps the leased prefix.
        produce(&e, &[0xab; 16]);
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_tokens(&out).len(), 1, "leased offset 0");
        for _ in 0..20 {
            produce(&e, &[0xab; 16]);
        }
        let earliest = e.engine_mut().earliest_retained_offset().get();
        assert!(earliest > 0, "the leased records were force-reaped");

        // The next fetch returns EXACTLY ONE GapMarker and ZERO Truncated frames.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .expect("the session stays open after a gap");
        let frames = decode_all(&out);
        let markers: Vec<_> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::GapMarker)
            .collect();
        assert_eq!(markers.len(), 1, "exactly one GapMarker frame: {frames:?}");
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::Truncated),
            "a gap-marker consumer is NEVER also sent the legacy Truncated (no double-signal): {frames:?}"
        );
        let marker =
            ironbus_proto::message::decode_gap_marker(&markers[0].1).expect("valid GapMarker body");
        // The cursor was at 0 (it leased but never acked offset 0), so the hole is [0, earliest).
        assert_eq!(marker.from, 0, "the hole begins where the cursor was");
        assert_eq!(marker.to, earliest, "delivery resumes at earliest-retained");
        assert!(marker.to > marker.from, "the skipped span is non-empty");
        assert_eq!(
            marker.reason,
            ironbus_proto::message::gap_reason::TRIMMED,
            "a force-reap trim is reason TRIMMED"
        );
        assert_eq!(
            marker.bytes_skipped, 0,
            "a trim is byte-untracked; the span is the record count to-from"
        );
        assert_eq!(
            frames.last().map(|(ty, _)| *ty),
            Some(FrameType::FlowEnd),
            "the batch still terminates with FlowEnd"
        );

        // A later fetch delivers normally and emits NO spurious gap marker for the same gap.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames2 = decode_all(&out);
        assert!(
            !frames2.iter().any(|(ty, _)| *ty == FrameType::GapMarker),
            "no re-marking of the same gap: {frames2:?}"
        );
        assert!(
            frames2.iter().any(|(ty, _)| *ty == FrameType::Deliver),
            "delivery resumes from the oldest retained record: {frames2:?}"
        );
    }

    #[test]
    fn a_normal_contiguous_delivery_emits_no_gap_marker_for_a_gap_marker_consumer() {
        // TEETH (#346): a gap-marker consumer reading a contiguous stream (no trim) sees ONLY
        // deliveries, never a spurious GapMarker. The marker is for real holes only.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_drop_oldest(Arc::clone(&clock), 0));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &gap_marker_connect_body()),
            &mut out,
        )
        .unwrap();
        for _ in 0..3 {
            produce(&e, &[0xcd; 8]);
        }
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::GapMarker),
            "no spurious gap marker on a contiguous stream: {frames:?}"
        );
        assert_eq!(
            frames
                .iter()
                .filter(|(ty, _)| *ty == FrameType::Deliver)
                .count(),
            3,
            "all three contiguous records delivered: {frames:?}"
        );
    }

    /// Opens an engine with a tiny segment cap (so a handful of keyed produces roll into several
    /// sealed segments) and OPT-IN key compaction enabled (#337), so the off-hot-path compactor can
    /// remove superseded versions and leave a SPARSE-OFFSET interior hole for the #411 tests.
    fn compacting_engine() -> Engine<InMemoryFs, ManualClock> {
        let mut e = Engine::open(
            InMemoryFs::new(),
            ManualClock::new(),
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig {
                    max_segment_bytes: 200,
                    ..LogConfig::default()
                },
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight: 64,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap();
        e.set_compaction_config(ironbus_storage::compaction::CompactionConfig::enabled());
        e
    }

    /// Produces a churning keyed workload across several rolled segments, then runs the off-hot-path
    /// compaction pass, leaving an INTERIOR sparse-offset hole: only the latest version per key (plus
    /// the one-shot survivors) remains, so a poll that drains the log crosses at least one
    /// compacted-away run.
    fn produce_compacted_log<C: Clock + Clone>(e: &DirectEngine<InMemoryFs, C>) {
        // A one-shot survivor at offset 0, then a churning key whose old versions are superseded,
        // then more one-shot survivors: this puts a compacted-away run BETWEEN present records, so the
        // consumer reads ACROSS an interior hole (not just a leading one).
        produce_keyed(e, b"head", b"v");
        for v in 0..8u8 {
            produce_keyed(e, b"churn", &[v; 16]);
        }
        produce_keyed(e, b"tail", b"v");
        // One more produce after the rolls triggers the reaper-then-compactor pass (off the hot path).
        produce_keyed(e, b"flush", b"v");
    }

    /// The ground-truth compacted holes the workload leaves, discovered by draining a FRESH probe
    /// engine built and produced IDENTICALLY (same config, same in-memory FS, same deterministic key
    /// order) at the ENGINE level: each `Poll::Compacted { from, to }` is one half-open hole. This
    /// keeps the test honest WITHOUT adding a test-only read accessor to the engine: the session is
    /// asserted to emit a `GapMarker` for exactly these spans.
    fn compacted_holes_via_probe() -> Vec<(u64, u64)> {
        let probe = DirectEngine::new(compacting_engine());
        produce_compacted_log(&probe);
        let mut holes = Vec::new();
        loop {
            // Take the poll result by VALUE (the `RefMut` borrow ends at the semicolon) so the `ack`
            // below can re-borrow the engine without aliasing.
            let outcome = probe.engine_mut().poll(0).unwrap();
            match outcome {
                Poll::Message(d) => {
                    probe.engine_mut().ack(&d.token);
                }
                Poll::Compacted { from, to } => holes.push((from.get(), to.get())),
                Poll::Idle => break,
                other => panic!("unexpected probe poll outcome: {other:?}"),
            }
        }
        holes
    }

    #[test]
    #[allow(clippy::too_many_lines)] // a thorough end-to-end teeth test for the #411 COMPACTED marker
    fn a_gap_marker_consumer_reading_across_a_compacted_hole_gets_one_compacted_marker() {
        // TEETH (#411): a gap-marker-capable consumer draining a COMPACTED log receives a GapMarker
        // with reason COMPACTED for the interior sparse-offset hole, NOT a TRIMMED marker, NOT a
        // legacy Truncated, and NOT a loss; the marker's [from, to) is the exact compacted-away run,
        // delivery resumes at `to`, and every surviving record is still delivered.
        let e = DirectEngine::new(compacting_engine());
        produce_compacted_log(&e);
        let holes = compacted_holes_via_probe();
        assert!(
            !holes.is_empty(),
            "the workload must leave at least one compacted-away interior hole"
        );

        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &gap_marker_connect_body()),
            &mut out,
        )
        .unwrap();
        // Drain the whole log in one generous batch.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &64u32.to_le_bytes()), &mut out)
            .expect("the session stays open across a compacted hole");
        let frames = decode_all(&out);

        // EXACTLY the holes are surfaced as COMPACTED GapMarkers, and NO legacy Truncated frame.
        let markers: Vec<_> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::GapMarker)
            .map(|(_, b)| ironbus_proto::message::decode_gap_marker(b).expect("valid GapMarker"))
            .collect();
        assert_eq!(
            markers.len(),
            holes.len(),
            "exactly one GapMarker per compacted hole: {frames:?}"
        );
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::Truncated),
            "a compacted hole is NEVER the legacy Truncated (no double-signal): {frames:?}"
        );
        for (marker, &(from, to)) in markers.iter().zip(holes.iter()) {
            assert_eq!(
                marker.reason,
                ironbus_proto::message::gap_reason::COMPACTED,
                "a compaction hole is reason COMPACTED, not TRIMMED: {marker:?}"
            );
            assert_eq!(
                marker.from, from,
                "the marker begins at the first absent offset"
            );
            assert_eq!(marker.to, to, "delivery resumes at the next present offset");
            assert!(marker.to > marker.from, "the compacted span is non-empty");
            assert_eq!(
                marker.bytes_skipped, 0,
                "a compaction hole is byte-untracked; the span is the record count to-from"
            );
        }
        // Independently pin the span against the actual DELIVERY STREAM, NOT `holes` (which the probe
        // builds from the same engine code, so an engine-side off-by-one in `to` would mask itself,
        // #411 review): (a) the first Deliver after each COMPACTED marker resumes at exactly `to`, and
        // (b) no compacted-away offset in any [from, to) is ever delivered.
        let delivered: Vec<u64> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, b)| {
                ironbus_proto::message::decode_deliver(b)
                    .expect("valid Deliver")
                    .offset
            })
            .collect();
        let mut pending_to: Option<u64> = None;
        for (ty, b) in &frames {
            match *ty {
                FrameType::GapMarker => {
                    pending_to = Some(
                        ironbus_proto::message::decode_gap_marker(b)
                            .expect("valid GapMarker")
                            .to,
                    );
                }
                FrameType::Deliver => {
                    let off = ironbus_proto::message::decode_deliver(b)
                        .expect("valid Deliver")
                        .offset;
                    if let Some(to) = pending_to.take() {
                        assert_eq!(
                            off, to,
                            "delivery resumes at the marker `to`, verified against the stream not the probe"
                        );
                    }
                }
                _ => {}
            }
        }
        for marker in &markers {
            assert!(
                !delivered.iter().any(|&o| o >= marker.from && o < marker.to),
                "no compacted-away offset in [{}, {}) is delivered: {delivered:?}",
                marker.from,
                marker.to
            );
        }

        // Every survivor was still delivered (the latest-value-per-key view is intact).
        assert!(
            frames
                .iter()
                .filter(|(ty, _)| *ty == FrameType::Deliver)
                .count()
                >= 3,
            "the survivors (head, latest churn, tail, flush) are still delivered: {frames:?}"
        );

        // A later fetch emits NO spurious marker for the same gap (the cursor advanced past it once).
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &64u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames2 = decode_all(&out);
        assert!(
            !frames2.iter().any(|(ty, _)| *ty == FrameType::GapMarker),
            "no re-marking of the same compacted hole: {frames2:?}"
        );
    }

    #[test]
    fn a_non_capable_consumer_reading_across_a_compacted_hole_advances_silently() {
        // TEETH (#411): a consumer that did NOT negotiate the gap marker, draining the SAME compacted
        // log, advances SILENTLY across the hole: NO GapMarker, NO legacy Truncated, NO error. A
        // compacted hole is not a loss, so a non-capable consumer's stream is byte-for-byte unchanged
        // (the backward-compatible silent-advance the engine had before #411).
        let e = DirectEngine::new(compacting_engine());
        produce_compacted_log(&e);
        assert!(
            !compacted_holes_via_probe().is_empty(),
            "the workload must leave a compacted hole"
        );

        // Connect WITHOUT the gap-marker capability (an old, empty Connect).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &64u32.to_le_bytes()), &mut out)
            .expect("the session stays open across a compacted hole");
        let frames = decode_all(&out);
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::GapMarker),
            "a non-capable consumer is NEVER sent a GapMarker for a compacted hole: {frames:?}"
        );
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::Truncated),
            "a compacted hole is NOT a trim; a non-capable consumer gets no Truncated either: {frames:?}"
        );
        // The survivors still all arrive, in ascending order, ending with FlowEnd: the silent advance
        // crossed the hole without dropping a survivor.
        let delivered: Vec<u64> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, b)| decode_deliver(b).expect("valid Deliver").offset)
            .collect();
        assert!(delivered.len() >= 3, "all survivors delivered: {frames:?}");
        let mut sorted = delivered.clone();
        sorted.sort_unstable();
        assert_eq!(delivered, sorted, "survivors delivered in ascending order");
        assert_eq!(
            frames.last().map(|(ty, _)| *ty),
            Some(FrameType::FlowEnd),
            "the batch still terminates with FlowEnd"
        );
    }

    /// Sends one acknowledgement op and returns the status body, asserting the reply is a
    /// single `AckStatus` frame.
    fn ack_reply<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        op: AckOp,
        offset: u64,
        generation: u64,
    ) -> Vec<u8> {
        let mut body = Vec::new();
        encode_ack(
            &AckBody {
                op,
                offset,
                generation,
                delay_ms: 0,
            },
            &mut body,
        );
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Ack, &body), &mut out)
            .unwrap();
        let replies = decode_all(&out);
        assert_eq!(replies.len(), 1, "exactly one reply frame");
        assert_eq!(
            replies[0].0,
            FrameType::AckStatus,
            "expected AckStatus, got {:?}",
            replies[0].0
        );
        replies[0].1.clone()
    }

    #[test]
    fn progress_then_cap_then_term_over_the_wire() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        produce(&e, b"x");

        // Fetch to lease offset 0 (deadline = now(0) + 30, hard cap at 100).
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let toks = delivered_tokens(&out);
        assert_eq!(toks.len(), 1);
        let (offset, generation) = toks[0];

        // Progress at t=25 extends the lease: status byte 1.
        clock.advance_monotonic_nanos(25);
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Progress, offset, generation),
            vec![1]
        );
        // Progress at t=100 (attempt_start 0 + hard cap 100) cannot extend: status byte 2.
        clock.advance_monotonic_nanos(75);
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Progress, offset, generation),
            vec![2]
        );
        // Term drops it (status byte 1) and commits past it.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Term, offset, generation),
            vec![1]
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
        // A term of the now-stale token is fenced: status byte 0.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Term, offset, generation),
            vec![0]
        );
    }

    #[test]
    fn term_before_connect_is_rejected() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut s = Session::new();
        let mut body = Vec::new();
        encode_ack(
            &AckBody {
                op: AckOp::Term,
                offset: 0,
                generation: 0,
                delay_ms: 0,
            },
            &mut body,
        );
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Ack, &body), &mut out)
            .unwrap();
        let replies = decode_all(&out);
        assert_eq!(replies.len(), 1);
        assert_eq!(
            replies[0].0,
            FrameType::Err,
            "term before connect is rejected"
        );
    }

    /// Decodes every Deliver frame in a Flow response and returns (offset, generation).
    fn delivered_tokens(out: &[u8]) -> Vec<(u64, u64)> {
        decode_all(out)
            .into_iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, body)| {
                let d = decode_deliver(&body).unwrap();
                (d.offset, d.generation)
            })
            .collect()
    }

    #[test]
    fn an_unacked_fetched_message_redelivers_after_the_visibility_timeout() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        produce(&e, b"x");

        // First fetch delivers and leases it (deadline = now(0) + 30).
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let first = delivered_tokens(&out);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, 0);

        // Re-fetch before the timeout: the lease is still held, nothing redelivers.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_tokens(&out).is_empty(),
            "in-flight, not redelivered yet"
        );

        // Advance past the visibility timeout: now it redelivers with a NEW generation.
        clock.advance_monotonic_nanos(40);
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let second = delivered_tokens(&out);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].0, 0);
        assert_ne!(second[0].1, first[0].1, "redelivery fences the old token");

        // The session map now holds only the NEW generation, so acking the OLD one is fenced
        // by the session guard (status 0, nothing committed); the current one commits.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, first[0].0, first[0].1),
            vec![0u8],
            "the stale generation is fenced by the session guard"
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 0);
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, second[0].0, second[0].1),
            vec![1u8]
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
    }

    #[test]
    fn a_poison_message_is_parked_and_skipped_in_the_fetch() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 1)); // max_deliver = 1
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        produce(&e, b"poison");

        // First fetch delivers (delivery 1).
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_tokens(&out).len(), 1);

        // Expire it; the next fetch's claim is delivery 2 > max_deliver, so it is parked
        // (committed past) and NOT delivered: an empty batch (FlowEnd with no Deliver frames).
        clock.advance_monotonic_nanos(40);
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_tokens(&out).is_empty(),
            "the poison message is not delivered"
        );
        assert_eq!(
            e.engine_mut().committed_offset().get(),
            1,
            "the poison message is parked past"
        );
    }

    #[test]
    fn flow_fetches_messages_as_deliver_frames_then_flow_end() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        produce(&e, b"a");
        produce(&e, b"b");
        out.clear();
        // Fetch up to 5: two messages are available, then the batch terminates with FlowEnd(2).
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        assert_eq!(
            frames.len(),
            3,
            "two Deliver frames then a FlowEnd terminator"
        );
        assert_eq!(frames[0].0, FrameType::Deliver);
        let d0 = decode_deliver(&frames[0].1).unwrap();
        assert_eq!(d0.offset, 0);
        assert_eq!(d0.payload, b"a");
        assert_eq!(frames[1].0, FrameType::Deliver);
        assert_eq!(decode_deliver(&frames[1].1).unwrap().payload, b"b");
        assert_eq!(frames[2].0, FrameType::FlowEnd);
        assert_eq!(
            frames[2].1,
            2u32.to_le_bytes(),
            "FlowEnd carries the delivered count"
        );
    }

    /// Reads the payloads of the `Deliver` frames in a response, ignoring the `FlowEnd`.
    fn delivered_payloads(out: &[u8]) -> Vec<Vec<u8>> {
        decode_all(out)
            .iter()
            .filter(|(t, _)| *t == FrameType::Deliver)
            .map(|(_, b)| decode_deliver(b).unwrap().payload.to_vec())
            .collect()
    }

    // ---- credit auto-tune over the wire (#552) ----

    /// An engine whose per-GROUP window and per-consumer credit CEILING are both high, so the #552
    /// auto-tune (which grows the per-consumer count window from the 64 floor toward the ceiling) is
    /// the binding constraint a test can observe — `max_in_flight` is generous so the per-group window
    /// never masks the per-consumer window, and `consumer_credit` (the ceiling) is well above 64 so the
    /// window has room to grow. `consumer_credit_bytes` is the caller's choice (0 = byte budget off).
    fn autotune_engine(consumer_credit_bytes: u64) -> Engine<InMemoryFs, ManualClock> {
        Engine::open(
            InMemoryFs::new(),
            ManualClock::new(),
            EngineConfig {
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                max_in_flight: 100_000,
                consumer_credit: 2048,
                consumer_credit_bytes,
                ..test_config()
            },
        )
        .unwrap()
    }

    /// Connects + drives one Flow asking for `requested` credit, ACKING every delivered message (so the
    /// next Flow has a fully-drained window). Returns the count delivered in this batch. Repeated calls
    /// are the "keeping-up consumer": each one drains its whole window, which is the #552 keep-up signal
    /// that grows the window.
    fn flow_and_ack_all<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        requested: u32,
    ) -> usize {
        let mut out = Vec::new();
        s.process(
            e,
            &frame(FrameType::Flow, &requested.to_le_bytes()),
            &mut out,
        )
        .unwrap();
        let toks = delivered_tokens(&out);
        for (offset, generation) in &toks {
            ack_reply(s, e, AckOp::Ack, *offset, *generation);
        }
        toks.len()
    }

    #[test]
    fn a_keeping_up_consumers_window_grows_past_64_toward_the_ceiling() {
        // THE CORE #552 CLAIM over the wire: a consumer that keeps draining its whole window grows the
        // per-consumer count window WELL past the old fixed 64, so a single Flow can eventually deliver
        // more than 64 records — throughput is no longer pinned at 64/RTT. With a static 64 ceiling this
        // would be impossible (a Flow could never exceed 64 in one batch).
        let e = DirectEngine::new(autotune_engine(0));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // Seed plenty so the window, not the log, is the binding constraint every round.
        for i in 0..5000u32 {
            produce(&e, &i.to_le_bytes());
        }
        // Round 0 is capped at the floor (64): ask for a huge credit; only the window binds.
        let first = flow_and_ack_all(&mut s, &e, 100_000);
        assert_eq!(first, 64, "the first batch is bounded by the 64 floor");
        // Keep draining full windows; the window grows by the step each round.
        let mut last = first;
        for _ in 0..10 {
            last = flow_and_ack_all(&mut s, &e, 100_000);
        }
        assert!(
            last > 64,
            "a keeping-up consumer's window must grow past the old 64 floor, got a {last}-record batch"
        );
    }

    #[test]
    fn the_byte_budget_stays_a_hard_cap_as_the_window_grows() {
        // #552 RAM-BOUND: even as the COUNT window auto-tunes upward, the per-consumer BYTE budget is a
        // firm cap on in-flight bytes. With a budget of 10 * payload bytes, a Flow never leases more than
        // ~10 unacked messages regardless of how high the count window grows, so in-flight RAM stays
        // bounded by the byte budget, NOT the (growing) count.
        let payload = [0u8; 100];
        let budget = 10 * 100; // 10 messages' worth of payload bytes
        let e = DirectEngine::new(autotune_engine(budget));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        for _ in 0..5000u32 {
            produce(&e, &payload);
        }
        // Drain many full windows WITHOUT acking on the LAST one, so we can read the in-flight set the
        // byte budget actually allowed. First grow the window over several acked rounds.
        for _ in 0..20 {
            flow_and_ack_all(&mut s, &e, 100_000);
        }
        // Now a Flow that does NOT ack: the delivered (and thus leased) count is bounded by the byte
        // budget's floor-of-one semantics (at-or-below-budget delivery overshoots by at most one), so
        // even with a window grown far past 64 the batch is ~the byte-budget's worth, not the window's.
        out.clear();
        s.process(
            &e,
            &frame(FrameType::Flow, &100_000u32.to_le_bytes()),
            &mut out,
        )
        .unwrap();
        let delivered = delivered_payloads(&out).len();
        assert!(
            delivered <= 11,
            "the byte budget (10 msgs) must cap in-flight regardless of the grown count window, got {delivered}"
        );
        assert!(delivered >= 1, "the floor-of-one always makes progress");
    }

    #[test]
    fn a_non_draining_consumer_backs_the_window_off() {
        // #552 BACK-OFF: a consumer that NACKs (cannot process) sheds its grown window back toward the
        // floor. After growing the window, a burst of nacks must shrink the per-batch size a later
        // fully-acked Flow can reach — the window halved.
        let e = DirectEngine::new(autotune_engine(0));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        for _ in 0..5000u32 {
            produce(&e, b"p");
        }
        // Grow the window well past 64.
        let mut grown = 0;
        for _ in 0..12 {
            grown = flow_and_ack_all(&mut s, &e, 100_000);
        }
        assert!(
            grown > 64,
            "precondition: the window grew past 64, got {grown}"
        );
        // A non-draining round: Flow then NACK every delivered message (the consumer could not process).
        out.clear();
        s.process(
            &e,
            &frame(FrameType::Flow, &100_000u32.to_le_bytes()),
            &mut out,
        )
        .unwrap();
        for (offset, generation) in delivered_tokens(&out) {
            ack_reply(&mut s, &e, AckOp::Nack, offset, generation);
        }
        // The window backed off (each nack halves it), so a subsequent fully-acked Flow delivers FEWER
        // than the grown peak — backpressure shed the window.
        let after = flow_and_ack_all(&mut s, &e, 100_000);
        assert!(
            after < grown,
            "a non-draining (nacking) consumer must back the window off below its grown peak: \
             grown={grown}, after-backoff={after}"
        );
    }

    #[test]
    fn the_autotune_preserves_at_least_once_no_message_is_lost() {
        // #552 AT-LEAST-ONCE: a larger auto-tuned window only means more in-flight at once; every record
        // is still leased and acked exactly once. Drain the WHOLE log through the auto-tuning path and
        // assert every produced offset arrives exactly once, in order, with none lost or duplicated.
        let total = 1000u32;
        let e = DirectEngine::new(autotune_engine(0));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        for i in 0..total {
            produce(&e, &i.to_le_bytes());
        }
        let mut seen: Vec<u32> = Vec::new();
        // Drain until the log is empty, acking every record (the keeping-up path that also grows the
        // window). The growing window changes batch sizes but never which records are delivered.
        loop {
            out.clear();
            s.process(
                &e,
                &frame(FrameType::Flow, &100_000u32.to_le_bytes()),
                &mut out,
            )
            .unwrap();
            let toks = delivered_tokens(&out);
            if toks.is_empty() {
                break;
            }
            for (offset, generation) in &toks {
                seen.push(u32::try_from(*offset).unwrap());
                ack_reply(&mut s, &e, AckOp::Ack, *offset, *generation);
            }
        }
        let expected: Vec<u32> = (0..total).collect();
        assert_eq!(
            seen, expected,
            "every produced record must arrive exactly once, in order (at-least-once preserved)"
        );
    }

    #[test]
    fn an_explicit_low_consumer_credit_is_byte_for_byte_the_historical_fixed_window() {
        // A consumer whose negotiated ceiling is the historical 64 (the `test_config` default) never
        // grows past 64: the auto-tune floor == ceiling == 64, so its behavior is byte-for-byte the
        // pre-#552 fixed window. This pins that the auto-tune NEVER over-delivers past a configured cap.
        let e = DirectEngine::new(engine()); // test_config(): consumer_credit 64, max_in_flight 10
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        for _ in 0..500u32 {
            produce(&e, b"p");
        }
        // Even after many fully-drained rounds, a Flow never delivers more than the per-group window (10
        // here) and never exceeds the 64 ceiling — there is no room above 64 to grow into.
        for _ in 0..20 {
            let n = flow_and_ack_all(&mut s, &e, 100_000);
            assert!(
                n <= 64,
                "a 64-ceiling consumer must never exceed 64 in a batch, got {n}"
            );
        }
    }

    #[test]
    fn two_groups_over_the_wire_each_see_every_message() {
        // Broadcast fan-out over the wire (#9, golden-path #133 step 4): two connections
        // subscribed to different groups each independently receive every message. Neither
        // acks, so if the groups shared one cursor and lease set the second would find the
        // offsets in-flight and get nothing; getting both proves the groups are independent.
        let e = DirectEngine::new(engine());
        produce(&e, b"a");
        produce(&e, b"b");
        for group in [&b"alpha"[..], &b"beta"[..]] {
            let mut s = Session::new();
            let mut out = Vec::new();
            s.process(&e, &frame(FrameType::Connect, b""), &mut out)
                .unwrap();
            out.clear();
            s.process(&e, &frame(FrameType::Sub, group), &mut out)
                .unwrap();
            assert_eq!(one_response(&out).0, FrameType::Ok, "SUB is acked");
            out.clear();
            s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
                .unwrap();
            assert_eq!(
                delivered_payloads(&out),
                vec![b"a".to_vec(), b"b".to_vec()],
                "group {group:?} independently sees the whole log"
            );
        }
    }

    #[test]
    fn broadcast_cumulative_ack_releases_the_per_connection_leases_it_commits() {
        // Regression for the credit leak in the #288 bulk-commit path: the messages that a cumulative
        // ack committed still counted for the connection, unlike those of a per-message ack/nack/term.
        // A broadcast consumer that fetches-then-cumulative-acks therefore held more and more, and once
        // it reached its credit ceiling its fetches starved. The ack must release them.
        use ironbus_proto::message::{encode_cumulative_ack, CumulativeAckBody};
        let e = DirectEngine::new(engine());
        for p in [&b"a"[..], b"b", b"c", b"d"] {
            produce(&e, p);
        }
        e.with(|eng| eng.set_broadcast_in("g", true))
            .unwrap()
            .unwrap();
        let mut a = connect_and_sub(&e, MemberId::new(1), b"g");
        let mut out = Vec::new();
        // A fetch leases offsets 0, 1, 2 to the connection.
        a.process(&e, &frame(FrameType::Flow, &3u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            "three records leased"
        );
        assert_eq!(
            held(&a, &e).messages,
            3,
            "three leases held before the cumulative ack"
        );
        // Cumulative ack up to 3 (exclusive) commits 0,1,2 AND must release their leases.
        out.clear();
        let mut body = Vec::new();
        encode_cumulative_ack(
            &CumulativeAckBody {
                up_to: 3,
                group: b"g",
            },
            &mut body,
        );
        a.process(&e, &frame(FrameType::CumulativeAck, &body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "broadcast ack is Ok");
        assert_eq!(
            held(&a, &e).messages,
            0,
            "the committed leases are released, restoring the connection's in-flight credit"
        );
        // Not starved: the consumer keeps fetching, and the uncommitted offset 3 is delivered.
        out.clear();
        a.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"d".to_vec()],
            "fetch still works after the bulk ack -- the credit was reclaimed"
        );
    }

    #[test]
    fn cumulative_ack_over_the_wire_commits_a_broadcast_group_and_rejects_a_work_group() {
        // The tag-19 CumulativeAck verb (#288) end to end through the session: the body carries its
        // own group name and the exclusive `up_to`. A group marked broadcast accepts it (reply Ok and
        // the cursor moves); a competing group is rejected with a typed Err and its cursor is
        // untouched; a re-ack is an idempotent Ok no-op.
        use ironbus_proto::message::{encode_cumulative_ack, CumulativeAckBody};
        let e = DirectEngine::new(engine());
        for p in [&b"a"[..], b"b", b"c", b"d"] {
            produce(&e, p);
        }
        // Mark the "bcast" group broadcast server-side (the v1 mode-wiring seam).
        e.with(|eng| eng.set_broadcast_in("bcast", true))
            .unwrap()
            .unwrap();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        // Cumulative ack the broadcast group up to 3 (exclusive): reply Ok, cursor moves to 3.
        let mut body = Vec::new();
        encode_cumulative_ack(
            &CumulativeAckBody {
                up_to: 3,
                group: b"bcast",
            },
            &mut body,
        );
        s.process(&e, &frame(FrameType::CumulativeAck, &body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "broadcast ack is Ok");
        assert_eq!(
            e.with(|eng| eng.committed_offset_in("bcast")).unwrap(),
            Offset::new(3)
        );
        // A re-ack at a lower offset is an idempotent Ok no-op (no regression).
        out.clear();
        let mut body = Vec::new();
        encode_cumulative_ack(
            &CumulativeAckBody {
                up_to: 1,
                group: b"bcast",
            },
            &mut body,
        );
        s.process(&e, &frame(FrameType::CumulativeAck, &body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "re-ack is Ok");
        assert_eq!(
            e.with(|eng| eng.committed_offset_in("bcast")).unwrap(),
            Offset::new(3),
            "no regression"
        );
        // A competing group (default, never marked broadcast) is rejected with a typed Err and its
        // cursor is untouched, so the work-group safety trap holds over the wire too (#63).
        out.clear();
        let mut body = Vec::new();
        encode_cumulative_ack(
            &CumulativeAckBody {
                up_to: 2,
                group: b"",
            },
            &mut body,
        );
        s.process(&e, &frame(FrameType::CumulativeAck, &body), &mut out)
            .unwrap();
        let (ty, msg) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "a work-group cumulative ack is rejected"
        );
        assert!(
            String::from_utf8_lossy(&msg).contains("competing work-group"),
            "the typed reason is surfaced: {}",
            String::from_utf8_lossy(&msg)
        );
        assert_eq!(
            e.with(|eng| eng.committed_offset()).unwrap(),
            Offset::new(0),
            "the rejected work-group ack commits nothing"
        );
    }

    #[test]
    fn exploit_a_a_second_sub_to_a_broadcast_group_is_rejected_over_the_wire() {
        // EXPLOIT A end to end (#288): the silent-drop sequence needs TWO concurrent subscribers on
        // a broadcast group. Over the wire, the second SUB is now rejected with a typed Err, so the
        // sequence (A leases 0, B leases 1, B acks 1, cumulative ack to 2 skips A's offset 0) can
        // never begin. No produced record is silently dropped: the lone consumer drains them all.
        let e = DirectEngine::new(engine());
        for p in [&b"a"[..], b"b", b"c"] {
            produce(&e, p);
        }
        e.with(|eng| eng.set_broadcast_in("g", true))
            .unwrap()
            .unwrap();
        // Consumer A (member 1) subscribes: accepted, it is the lone subscriber, and leases offset 0.
        let mut a = connect_and_sub(&e, MemberId::new(1), b"g");
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"a".to_vec()],
            "A leases offset 0"
        );
        assert_eq!(
            e.with(|eng| eng.subscriber_count_in_stream("", "g"))
                .unwrap(),
            1
        );
        // Consumer B (member 2) subscribes to the SAME broadcast group: the SUB is REJECTED (the
        // exploit's step 3), so B never gets to lease offset 1.
        let mut b = Session::with_member_id(MemberId::new(2));
        let mut out = Vec::new();
        b.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        b.process(&e, &frame(FrameType::Sub, b"g"), &mut out)
            .unwrap();
        let (ty, msg) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "the second SUB to a broadcast group is rejected"
        );
        assert!(
            String::from_utf8_lossy(&msg).contains("group-of-one"),
            "the typed reason is surfaced: {}",
            String::from_utf8_lossy(&msg)
        );
        // Still exactly one subscriber; B never registered.
        assert_eq!(
            e.with(|eng| eng.subscriber_count_in_stream("", "g"))
                .unwrap(),
            1
        );
        // The lone consumer A drains the rest in order: no offset is skipped.
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"b".to_vec(), b"c".to_vec()],
            "every remaining record is delivered to the lone consumer, none silently dropped"
        );
    }

    #[test]
    fn a_disconnect_frees_a_broadcast_groups_group_of_one_slot_over_the_wire() {
        // LIVENESS over the wire (#288): the disconnect-deregister must FREE a broadcast group's
        // group-of-one slot, not just an explicit UNSUB. A SUBs the broadcast group (taking the lone
        // slot), A's connection DROPS, then B SUBs the SAME group and SUCCEEDS. Without the disconnect
        // cleanup the slot would stay taken and B's SUB would be rejected `BroadcastGroupBusy`
        // forever, bricking the group; this pins that a future refactor dropping the cleanup fails
        // here. It exercises the real SUB frame path and the real per-connection disconnect cleanup
        // (`leave_current_key_shared` + `leave_current_subscription`), the exact pair the connection
        // handler runs on EVERY exit (clean close, timeout, or malformed frame) in `server.rs`.
        let e = DirectEngine::new(engine());
        for p in [&b"a"[..], b"b", b"c"] {
            produce(&e, p);
        }
        e.with(|eng| eng.set_broadcast_in("g", true))
            .unwrap()
            .unwrap();
        // Consumer A (member 1) subscribes: accepted, it is the lone subscriber.
        let mut a = connect_and_sub(&e, MemberId::new(1), b"g");
        assert_eq!(
            e.with(|eng| eng.subscriber_count_in_stream("", "g"))
                .unwrap(),
            1,
            "A holds the group-of-one slot"
        );
        // A's connection DROPS. The server runs this exact cleanup pair on every connection exit
        // (see `handle_connection`), so calling it here replays an abrupt disconnect, not a graceful
        // UNSUB. Both are best-effort and idempotent.
        a.leave_group(&e).unwrap();
        drop(a);
        assert_eq!(
            e.with(|eng| eng.subscriber_count_in_stream("", "g"))
                .unwrap(),
            0,
            "the disconnect freed the slot"
        );
        // Consumer B (member 2) subscribes to the SAME broadcast group: it now SUCCEEDS because the
        // slot was freed on A's disconnect. (If the disconnect cleanup were removed, the slot would
        // still be held by A and this SUB would answer a typed `BroadcastGroupBusy` Err instead.)
        let mut b = Session::with_member_id(MemberId::new(2));
        let mut out = Vec::new();
        b.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        b.process(&e, &frame(FrameType::Sub, b"g"), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "B's SUB to the freed broadcast group succeeds"
        );
        assert_eq!(
            e.with(|eng| eng.subscriber_count_in_stream("", "g"))
                .unwrap(),
            1,
            "B now holds the group-of-one slot"
        );
        // B (the new lone consumer) can drain every record in order: the group is live, not bricked.
        let mut out = Vec::new();
        b.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            "the freed group still delivers every record to its new lone consumer"
        );
    }

    #[test]
    fn a_pause_group_frame_gates_flow_delivery_and_a_resume_frame_restores_it() {
        // The #771 wire path end-to-end: PauseGroup (tag 52) answers a body-less Ok and gates the
        // group's delivery so a Flow drains NOTHING; a `pause_ms = 0` re-issue answers Ok and the
        // same Flow then drains everything in order — nothing lost, nothing skipped. (The
        // lease-clock stop and eviction interplay are pinned by the engine-level #771 tests; this
        // pins the frame decode -> scope -> engine routing -> reply path.)
        use ironbus_proto::message::{encode_pause_group, PauseGroupBody};
        let e = DirectEngine::new(engine());
        for p in [&b"a"[..], b"b"] {
            produce(&e, p);
        }
        let mut s = connect_and_sub(&e, MemberId::new(1), b"g");
        let mut body = Vec::new();
        encode_pause_group(
            &PauseGroupBody {
                stream_id: b"",
                group: b"g",
                pause_ms: 60_000,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::PauseGroup, &body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "the pause is accepted");
        // A Flow now delivers NOTHING: the GROUP is gated (this is not connection flow control).
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            Vec::<Vec<u8>>::new(),
            "paused: the Flow drains nothing"
        );
        // RESUME over the same verb (`pause_ms = 0`).
        let mut body = Vec::new();
        encode_pause_group(
            &PauseGroupBody {
                stream_id: b"",
                group: b"g",
                pause_ms: 0,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::PauseGroup, &body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "the resume is accepted"
        );
        // The same Flow now drains both records in order.
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"a".to_vec(), b"b".to_vec()],
            "resume continues exactly where the cursor left off"
        );
    }

    #[test]
    fn a_pause_group_frame_fails_closed_on_malformed_default_and_ungated_stream_bodies() {
        // Fail-closed wire hygiene for the new verb (#771): a malformed body, the default/empty
        // group, and a NAMED-stream address without the negotiated streams capability are each a
        // typed Err — and the connection stays usable throughout.
        use ironbus_proto::message::{encode_pause_group, PauseGroupBody};
        let e = DirectEngine::new(engine());
        let mut s = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // Malformed body.
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::PauseGroup, b"\xff"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err, "malformed body");
        // The default/empty group is refused with the engine's typed reason.
        let mut body = Vec::new();
        encode_pause_group(
            &PauseGroupBody {
                stream_id: b"",
                group: b"",
                pause_ms: 5,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::PauseGroup, &body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "default group refused"
        );
        // A NAMED stream address without `understands_streams` is fail-closed, exactly like the
        // other stream-addressed verbs (#588).
        let mut body = Vec::new();
        encode_pause_group(
            &PauseGroupBody {
                stream_id: b"orders",
                group: b"g",
                pause_ms: 5,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::PauseGroup, &body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "streams not negotiated"
        );
        // The connection is still healthy: a default-stream pause of a NAMED group succeeds.
        let mut body = Vec::new();
        encode_pause_group(
            &PauseGroupBody {
                stream_id: b"",
                group: b"g",
                pause_ms: 5,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::PauseGroup, &body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "the connection survived"
        );
    }

    /// Builds a `Connect` frame body advertising the streaming capability (#543) and, optionally, a
    /// connection-default consume tier. For the tier-negotiation session tests.
    fn tier_connect_body(
        understands_streaming: bool,
        default_tier: Option<ConsumeTier>,
    ) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming,
                default_tier: default_tier.map(ConsumeTier::as_u8),
                understands_deliver_batch: false,
                understands_streams: false,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut body,
        );
        body
    }

    #[test]
    fn a_streaming_default_connection_marks_an_unmarked_subscription_tier_s() {
        // #543, V2-M1: a streaming-CAPABLE client that negotiated a Tier-S connection default has its
        // unmarked SUB automatically placed on the streaming tier, and the server echoes both the
        // capability and the default in Info. This is the "one log serves both tiers" wiring: the SUB
        // never explicitly picked a tier, yet it streams because the connection default says so.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(
                FrameType::Connect,
                &tier_connect_body(true, Some(ConsumeTier::Streaming)),
            ),
            &mut out,
        )
        .unwrap();
        // Info confirms the capability AND echoes the Tier-S default.
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info);
        let info = ironbus_proto::message::decode_info(&body).unwrap();
        assert!(
            info.streaming,
            "the server confirms the streaming capability"
        );
        assert_eq!(
            info.default_tier.map(ConsumeTier::from_u8),
            Some(ConsumeTier::Streaming),
            "the server echoes the negotiated Tier-S default"
        );

        // SUB to a named group WITHOUT picking a tier: it adopts the connection default (Tier-S).
        out.clear();
        s.process(&e, &frame(FrameType::Sub, b"orders"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert!(
            e.engine_mut().is_streaming_in_stream("", "orders"),
            "the unmarked subscription consumes at the connection's Tier-S default"
        );
    }

    #[test]
    fn an_explicit_per_subscription_tier_overrides_the_connection_default() {
        // #543 + #544: the explicit per-subscription selection (#544 `set_streaming_in`) OVERRIDES the
        // connection default. A connection whose default is Tier-W (it advertised the capability but
        // requested no Tier-S default) never un-marks a group that was explicitly placed on Tier-S, so
        // the explicit choice wins. Symmetrically, a Tier-S default does not require the explicit call.
        let e = DirectEngine::new(engine());
        // The explicit per-subscription Tier-S selection lands FIRST (as #544 exposes it on the engine).
        e.with(|eng| eng.set_streaming_in_stream("", "orders", true).unwrap())
            .unwrap();
        assert!(e.engine_mut().is_streaming_in_stream("", "orders"));

        // A streaming-capable client with a Tier-W (default) connection default subscribes to it.
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &tier_connect_body(true, None)),
            &mut out,
        )
        .unwrap();
        let info = ironbus_proto::message::decode_info(&one_response(&out).1).unwrap();
        assert!(info.streaming, "the capability is confirmed");
        assert_eq!(
            info.default_tier, None,
            "a Tier-W default echoes no tier byte (byte-identical to before)"
        );
        out.clear();
        s.process(&e, &frame(FrameType::Sub, b"orders"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert!(
            e.engine_mut().is_streaming_in_stream("", "orders"),
            "the explicit per-subscription Tier-S selection is NOT cleared by a Tier-W-default SUB: \
             the explicit tier overrides the connection default"
        );
    }

    #[test]
    fn a_pre_streaming_client_always_gets_tier_w_even_with_a_tier_s_default() {
        // BACK-COMPAT: a client that did NOT advertise the streaming capability is ALWAYS served
        // Tier-W, byte-for-byte today's behavior, EVEN IF its Connect body carried a Tier-S default —
        // the server ignores a default it cannot honor, so a pre-streaming client can never be moved
        // onto a tier it does not understand. An old (empty) Connect and a capability-clear Connect
        // both leave every subscribed group on the work-queue tier.
        let e = DirectEngine::new(engine());

        // (a) A capability-CLEAR Connect that nonetheless asks for a Tier-S default: ignored.
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(
                FrameType::Connect,
                &tier_connect_body(false, Some(ConsumeTier::Streaming)),
            ),
            &mut out,
        )
        .unwrap();
        let info = ironbus_proto::message::decode_info(&one_response(&out).1).unwrap();
        assert!(
            !info.streaming,
            "the capability is NOT confirmed for a pre-streaming client"
        );
        assert_eq!(
            info.default_tier, None,
            "a Tier-S default from a capability-clear client is ignored (no echo)"
        );
        out.clear();
        s.process(&e, &frame(FrameType::Sub, b"orders"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert!(
            !e.engine_mut().is_streaming_in_stream("", "orders"),
            "a pre-streaming client's subscription stays Tier-W despite the Tier-S default"
        );

        // (b) An OLD (empty) Connect: the historical case, also Tier-W.
        let mut old = Session::new();
        let mut out2 = Vec::new();
        old.process(&e, &frame(FrameType::Connect, b""), &mut out2)
            .unwrap();
        out2.clear();
        old.process(&e, &frame(FrameType::Sub, b"legacy"), &mut out2)
            .unwrap();
        assert_eq!(one_response(&out2).0, FrameType::Ok);
        assert!(
            !e.engine_mut().is_streaming_in_stream("", "legacy"),
            "an old client's subscription is Tier-W, byte-for-byte today's behavior"
        );
    }

    // ----- Tier-S DeliverBatch raw-framed delivery (#541, M1-I5) -----

    /// A `Connect` body advertising the streaming and/or `DeliverBatch` capabilities (#541), for the
    /// batch-delivery session tests.
    fn batch_connect_body(understands_streaming: bool, understands_deliver_batch: bool) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming,
                default_tier: None,
                understands_deliver_batch,
                understands_streams: false,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut body,
        );
        body
    }

    /// Produces a record with explicit key/headers/payload through the engine, so the batch differential
    /// exercises non-empty variable fields.
    fn produce_kh<C: Clock + Clone>(
        e: &DirectEngine<InMemoryFs, C>,
        key: &[u8],
        headers: &[u8],
        payload: &[u8],
    ) {
        e.engine_mut()
            .produce(&Append {
                timestamp_ms: 42,
                flags: RecordFlags::EMPTY,
                key,
                headers,
                payload,
            })
            .unwrap();
    }

    /// Decodes a `DeliverBatch` (tag 26) frame body into the per-record `(offset, DeliverBody-equivalent)`
    /// the way a batch-capable client does: decode the header, then each on-disk frame (CRC-VERIFIED by
    /// `codec::decode`), reconstructing the offset POSITIONALLY (`first_offset + i`). Returns
    /// `(offset, generation, flags, ts, key, headers, payload)` per record. Panics on a CRC/length
    /// mismatch — exactly the integrity check a real client makes.
    #[allow(clippy::type_complexity)]
    fn decode_batch_records(body: &[u8]) -> Vec<(u64, u64, u8, u64, Vec<u8>, Vec<u8>, Vec<u8>)> {
        let (header, record_bytes) =
            ironbus_proto::message::decode_deliver_batch(body).expect("batch header decodes");
        let mut out = Vec::new();
        let mut cursor = 0usize;
        let mut offset = header.first_offset;
        while cursor < record_bytes.len() {
            // `codec::decode` validates the frame's HEADER and BODY CRC before returning a view, so a
            // record that decodes here is integrity-verified end-to-end.
            let (view, consumed) =
                ironbus_core::codec::decode(&record_bytes[cursor..]).expect("record CRC verifies");
            out.push((
                offset,
                header.generation,
                view.flags.bits(),
                view.timestamp_ms,
                view.key.to_vec(),
                view.headers.to_vec(),
                view.payload.to_vec(),
            ));
            offset += 1;
            cursor += consumed;
        }
        assert_eq!(
            cursor,
            record_bytes.len(),
            "batch body is exactly whole frames"
        );
        assert_eq!(
            out.len() as u64,
            u64::from(header.record_count),
            "count matches"
        );
        out
    }

    /// Connects a batch-capable session, marks `group` streaming, subscribes, and returns the session.
    fn batch_session(e: &DirectEngine<InMemoryFs, ManualClock>, group: &[u8]) -> Session {
        e.with({
            let g = String::from_utf8(group.to_vec()).unwrap();
            move |eng| eng.set_streaming_in_stream("", &g, true).unwrap()
        })
        .unwrap();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            e,
            &frame(FrameType::Connect, &batch_connect_body(true, true)),
            &mut out,
        )
        .unwrap();
        let info = ironbus_proto::message::decode_info(&one_response(&out).1).unwrap();
        assert!(
            info.deliver_batch,
            "the server confirms the DeliverBatch capability"
        );
        out.clear();
        s.process(e, &frame(FrameType::Sub, group), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        s
    }

    // ===== NAMED-stream Tier-S STREAMING consume (#681 follow-up) ================================
    //
    // These mirror the DEFAULT-stream Tier-S suite above, but drive a NAMED stream: the same
    // consumer-managed-offset StreamFetch / StreamCommit, served off the named stream's OWN log via the
    // engine's `*_in_stream` twins, keyed by (stream, group). A pull/competing named consumer is
    // unaffected (it never marks its group streaming), and the streaming path composes with the named
    // key-shared / filter modes exactly as the default stream's streaming path does (routing/filter are
    // INERT on the contiguous streaming read — the same choice `stream_fetch_in` makes).

    /// A streams-capable + streaming-capable connect body for the named Tier-S tests: advertises
    /// `understands_streaming` (negotiate the streaming tier), `understands_streams` (so `SubTo` binds a
    /// named stream), an optional connection `default_tier`, and optionally the `DeliverBatch` capability.
    fn named_streaming_connect_body(
        default_tier: Option<ConsumeTier>,
        understands_deliver_batch: bool,
    ) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: true,
                default_tier: default_tier.map(ConsumeTier::as_u8),
                understands_deliver_batch,
                understands_streams: true,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut body,
        );
        body
    }

    /// Produces a record with explicit key/headers/payload to a NAMED stream (declares-on-first-produce),
    /// the named twin of `produce_kh`.
    fn produce_named_kh<C: Clock + Clone>(
        e: &DirectEngine<InMemoryFs, C>,
        stream: &str,
        key: &[u8],
        headers: &[u8],
        payload: &[u8],
    ) {
        e.engine_mut()
            .produce_in_stream(
                stream,
                &Append {
                    timestamp_ms: 42,
                    flags: RecordFlags::EMPTY,
                    key,
                    headers,
                    payload,
                },
            )
            .unwrap();
    }

    /// Marks the named `stream`'s `group` streaming, connects a streams+streaming-capable session (with
    /// the `DeliverBatch` capability iff `deliver_batch`), and `SubTo`s the named group. The named twin of
    /// `batch_session`; the stream must already be resident (produce to it first).
    fn named_streaming_session<C: Clock + Clone + 'static>(
        e: &DirectEngine<InMemoryFs, C>,
        stream: &[u8],
        group: &[u8],
        deliver_batch: bool,
    ) -> Session {
        let st = core::str::from_utf8(stream).unwrap();
        let g = core::str::from_utf8(group).unwrap();
        e.engine_mut().set_streaming_in_stream(st, g, true).unwrap();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            e,
            &frame(
                FrameType::Connect,
                &named_streaming_connect_body(None, deliver_batch),
            ),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(e, &sub_to_frame(stream, group), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "SubTo accepted");
        s
    }

    /// A `StreamFetch` wire frame for the consumer-managed window `[start, start+max_records)`.
    fn stream_fetch_frame(start: u64, max_records: u32, max_bytes: u64) -> Vec<u8> {
        let mut b = Vec::new();
        ironbus_proto::message::encode_stream_fetch(
            &ironbus_proto::message::StreamFetchBody {
                start_offset: start,
                max_records,
                max_bytes,
                ..Default::default()
            },
            &mut b,
        );
        frame(FrameType::StreamFetch, &b)
    }

    /// The offsets of the per-record `Deliver` frames in `out`, in order.
    fn delivered_offsets(out: &[u8]) -> Vec<u64> {
        decode_all(out)
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, body)| decode_deliver(body).unwrap().offset)
            .collect()
    }

    #[test]
    fn named_stream_tier_s_per_record_delivers_the_contiguous_run() {
        // A NAMED-stream Tier-S consumer receives the whole contiguous run off the named stream's OWN log
        // as per-record `Deliver` frames terminated by one FlowEnd — the streaming path, keyed by
        // (stream, group). The DEFAULT stream's same-named group is untouched (cross-stream isolation).
        let e = DirectEngine::new(engine());
        for i in 0..12u8 {
            produce_named_kh(&e, "orders", &[i, 7], &[i, 9], &[i; 5]);
        }
        // A record on the DEFAULT stream's `g` must NOT leak into the named consumer's run.
        produce(&e, b"default-only");

        let mut s = named_streaming_session(&e, b"orders", b"g", false);
        let mut out = Vec::new();
        s.process(&e, &stream_fetch_frame(0, 100, 0), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        // Per-record Deliver frames (no DeliverBatch: this consumer is batch-incapable) + one FlowEnd(12).
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "a batch-incapable named consumer gets per-record Deliver frames"
        );
        let offs = delivered_offsets(&out);
        assert_eq!(
            offs,
            (0..12).collect::<Vec<_>>(),
            "the whole named run, in order"
        );
        // Payloads reconstruct exactly (proving it read the NAMED log, not the default one).
        let payloads: Vec<Vec<u8>> = decode_all(&out)
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, b)| decode_deliver(b).unwrap().payload.to_vec())
            .collect();
        assert_eq!(payloads, (0..12u8).map(|i| vec![i; 5]).collect::<Vec<_>>());
        let end = frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap();
        assert_eq!(
            end.1,
            12u32.to_le_bytes(),
            "FlowEnd counts every named record"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn named_stream_tier_s_batch_matches_per_record() {
        // #681 follow-up DIFFERENTIAL (mirrors the default `deliver_batch_yields_the_same_records...`): a
        // batch-capable NAMED consumer's StreamFetch is answered with a `DeliverBatch` whose decoded
        // records are BYTE-FOR-BYTE the records a per-record NAMED consumer gets as N `Deliver` frames.
        let e = DirectEngine::new(engine());
        for i in 0..12u8 {
            produce_named_kh(&e, "orders", &[i, 7], &[i, 9, 9], &[i; 5]);
        }
        let mut batch_s = named_streaming_session(&e, b"orders", b"g", true);
        let mut plain_s = named_streaming_session(&e, b"orders", b"g2", false);

        let req = stream_fetch_frame(0, 100, 0);

        let mut batch_out = Vec::new();
        batch_s.process(&e, &req, &mut batch_out).unwrap();
        let batch_frames = decode_all(&batch_out);
        assert!(
            batch_frames
                .iter()
                .any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "a batch-capable named consumer is served a DeliverBatch"
        );
        assert!(
            !batch_frames.iter().any(|(ty, _)| *ty == FrameType::Deliver),
            "the whole sealed named run ships as ONE batch, no per-record Deliver"
        );
        let batch_body = &batch_frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::DeliverBatch)
            .unwrap()
            .1;
        let from_batch = decode_batch_records(batch_body);

        let mut plain_out = Vec::new();
        plain_s.process(&e, &req, &mut plain_out).unwrap();
        let plain_frames = decode_all(&plain_out);
        let from_plain: Vec<_> = plain_frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, body)| {
                let d = decode_deliver(body).unwrap();
                (
                    d.offset,
                    d.generation,
                    d.flags,
                    d.timestamp_ms,
                    d.key.to_vec(),
                    d.headers.to_vec(),
                    d.payload.to_vec(),
                )
            })
            .collect();

        assert_eq!(from_batch.len(), 12, "all 12 named records delivered");
        assert_eq!(
            from_batch, from_plain,
            "the named batch decodes to EXACTLY the per-record Deliver run (offsets, CRC verified)"
        );
        let batch_end = batch_frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap();
        let plain_end = plain_frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap();
        assert_eq!(batch_end.1, plain_end.1, "same FlowEnd delivered count");
        assert_eq!(batch_end.1, 12u32.to_le_bytes());
    }

    #[test]
    fn named_stream_tier_s_reconstructs_offsets_and_resumes_from_a_mid_run_start() {
        // Consumer-managed offset on a NAMED stream: a batch starting at a non-zero offset reconstructs
        // each offset positionally and a bounded fetch resumes exactly where it left off (no gap/overlap).
        let e = DirectEngine::new(engine());
        for i in 0..20u8 {
            produce_named_kh(&e, "orders", b"", b"", &[i]);
        }
        let mut s = named_streaming_session(&e, b"orders", b"g", true);

        let fetch = |s: &mut Session, start: u64, max: u32| -> Vec<u64> {
            let mut out = Vec::new();
            s.process(&e, &stream_fetch_frame(start, max, 0), &mut out)
                .unwrap();
            let mut offs = Vec::new();
            for (ty, body) in decode_all(&out) {
                if ty == FrameType::DeliverBatch {
                    for r in decode_batch_records(&body) {
                        offs.push(r.0);
                    }
                }
            }
            offs
        };
        assert_eq!(fetch(&mut s, 5, 5), vec![5, 6, 7, 8, 9]);
        assert_eq!(fetch(&mut s, 10, 5), vec![10, 11, 12, 13, 14]);
        assert_eq!(fetch(&mut s, 0, 100), (0..20).collect::<Vec<_>>());
    }

    #[test]
    fn named_stream_tier_s_flow_control_matches_the_default() {
        // FLOW-CONTROL / CREDIT: a named streaming fetch is bounded by the SAME per-consumer credit
        // window as the default stream (#552/#464 floor). With more records than the initial window, a
        // huge `max_records` still delivers only a window's worth — and the count is IDENTICAL to a
        // default-stream consumer given the same record count, proving the credit path is shared.
        let e = DirectEngine::new(engine());
        for i in 0..150u32 {
            produce(&e, &i.to_le_bytes()); // default stream `gd`
            produce_named_kh(&e, "orders", b"", b"", &i.to_le_bytes());
        }
        // Default-stream streaming consumer.
        e.engine_mut()
            .set_streaming_in_stream("", "gd", true)
            .unwrap();
        let mut def_s = Session::new();
        let mut def_out = Vec::new();
        def_s
            .process(
                &e,
                &frame(
                    FrameType::Connect,
                    &named_streaming_connect_body(None, false),
                ),
                &mut def_out,
            )
            .unwrap();
        def_out.clear();
        def_s
            .process(&e, &frame(FrameType::Sub, b"gd"), &mut def_out)
            .unwrap();
        def_out.clear();
        def_s
            .process(&e, &stream_fetch_frame(0, 100_000, 0), &mut def_out)
            .unwrap();
        let def_count = delivered_offsets(&def_out).len();

        // Named-stream streaming consumer, identical fetch.
        let mut nm_s = named_streaming_session(&e, b"orders", b"g", false);
        let mut nm_out = Vec::new();
        nm_s.process(&e, &stream_fetch_frame(0, 100_000, 0), &mut nm_out)
            .unwrap();
        let nm_count = delivered_offsets(&nm_out).len();

        assert!(
            def_count < 150,
            "the credit window bound the default fetch (flow-control engaged)"
        );
        assert_eq!(
            nm_count, def_count,
            "the named streaming fetch is bounded by the SAME credit window as the default"
        );
        // The FlowEnd count matches the delivered count on the named path.
        let nm_end = decode_all(&nm_out)
            .into_iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap()
            .1;
        assert_eq!(nm_end, u32::try_from(nm_count).unwrap().to_le_bytes());
    }

    #[test]
    fn named_stream_tier_s_commit_advances_only_that_streams_cursor() {
        // StreamCommit on a NAMED streaming group advances THAT stream's per-stream cursor (durably
        // pinned, #681) and NOTHING else: the default stream's same-named cursor stays at zero, and a
        // re-commit is an idempotent no-op success.
        let e = DirectEngine::new(engine());
        for i in 0..10u8 {
            produce_named_kh(&e, "orders", b"", b"", &[i]);
        }
        let mut s = named_streaming_session(&e, b"orders", b"g", false);
        let mut out = Vec::new();
        // Commit up_to = 6 (exclusive) on the named group.
        let mut cb = Vec::new();
        ironbus_proto::message::encode_stream_commit(
            &ironbus_proto::message::StreamCommitBody {
                up_to: 6,
                group: b"g",
            },
            &mut cb,
        );
        s.process(&e, &frame(FrameType::StreamCommit, &cb), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "named streaming commit succeeds"
        );
        assert_eq!(
            e.engine_mut()
                .committed_offset_in_stream("orders", "g")
                .get(),
            6,
            "the NAMED stream's cursor advanced to the committed offset"
        );
        assert_eq!(
            e.engine_mut().committed_offset_in_stream("", "g").get(),
            0,
            "the DEFAULT stream's same-named cursor is untouched (cross-stream isolation)"
        );
        // Idempotent re-commit below the watermark: still Ok, cursor unchanged.
        out.clear();
        let mut cb2 = Vec::new();
        ironbus_proto::message::encode_stream_commit(
            &ironbus_proto::message::StreamCommitBody {
                up_to: 3,
                group: b"g",
            },
            &mut cb2,
        );
        s.process(&e, &frame(FrameType::StreamCommit, &cb2), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "a re-commit is an idempotent success"
        );
        assert_eq!(
            e.engine_mut()
                .committed_offset_in_stream("orders", "g")
                .get(),
            6,
            "the cursor never regresses on a lower re-commit"
        );
    }

    #[test]
    fn named_stream_tier_s_rejects_a_fetch_on_a_non_streaming_group_and_pull_is_unchanged() {
        // A pull/competing NAMED consumer is UNCHANGED: its group is never marked streaming, a StreamFetch
        // on it is rejected wrong-mode (the client must use Flow/poll), and a plain Flow still delivers +
        // acks byte-for-byte the historical named pull path.
        let e = DirectEngine::new(engine());
        for i in 0..5u8 {
            produce_named_kh(&e, "orders", b"", b"", &[i]);
        }
        // A streams-capable consumer that did NOT mark its group streaming (a pull consumer).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(
                FrameType::Connect,
                &named_streaming_connect_body(None, false),
            ),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(&e, &sub_to_frame(b"orders", b"pull"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        out.clear();
        // StreamFetch on the non-streaming named group is rejected (wrong-mode), never a silent serve.
        s.process(&e, &stream_fetch_frame(0, 100, 0), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a streaming fetch on a NON-streaming named group is rejected"
        );
        assert!(
            !e.engine_mut().is_streaming_in_stream("orders", "pull"),
            "a pull named group is never streaming"
        );
        out.clear();
        // The pull path is unchanged: a plain Flow delivers the named run.
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_offsets(&out),
            (0..5).collect::<Vec<_>>(),
            "the pull named consumer still receives its run via Flow, unchanged"
        );
    }

    #[test]
    fn named_stream_tier_s_composes_with_key_shared_like_the_default() {
        // COMPOSE (streaming + key-shared): a named group that is BOTH key_shared (#1111) and streaming
        // serves the FULL contiguous run — key routing is INERT on the consumer-managed streaming read,
        // exactly as `stream_fetch_in` ignores the member on the default stream. Distinct keys, all
        // delivered in offset order.
        let e = DirectEngine::new(engine());
        for i in 0..8u8 {
            // Distinct keys so key_shared routing WOULD split them across members on the pull path.
            produce_named_kh(&e, "orders", &[i], b"", &[i]);
        }
        e.engine_mut()
            .set_key_ordering_in_stream("orders", "g", KeyOrdering::KeyShared)
            .unwrap();
        let mut s = named_streaming_session(&e, b"orders", b"g", false);
        let mut out = Vec::new();
        s.process(&e, &stream_fetch_frame(0, 100, 0), &mut out)
            .unwrap();
        assert_eq!(
            delivered_offsets(&out),
            (0..8).collect::<Vec<_>>(),
            "streaming serves the full contiguous run regardless of key routing (routing inert)"
        );
    }

    #[test]
    fn named_stream_tier_s_composes_with_filter_like_the_default() {
        // COMPOSE (streaming + filter): a named group with a per-subject filter (#594-B) that is ALSO
        // streaming delivers EVERY record in the contiguous window — the filter is INERT on the streaming
        // read, matching the default stream's streaming path (which also ignores the group filter).
        let e = DirectEngine::new(engine());
        // Interleave matching and non-matching subjects; the pull path would skip the non-matching ones.
        let subjects: [&[u8]; 6] = [b"a.b", b"z.z", b"a.b", b"z.z", b"a.b", b"z.z"];
        for (i, subj) in subjects.iter().enumerate() {
            e.engine_mut()
                .produce_in_stream_with_subject(
                    "orders",
                    &Append {
                        timestamp_ms: 0,
                        flags: RecordFlags::EMPTY,
                        key: b"",
                        headers: b"",
                        payload: &[u8::try_from(i).unwrap()],
                    },
                    subj,
                )
                .unwrap();
        }
        // Bind a filter that matches only "a.b" — inert on the streaming path.
        e.engine_mut()
            .set_subject_filter_in_stream("orders", "g", Some("a.b"))
            .unwrap();
        let mut s = named_streaming_session(&e, b"orders", b"g", false);
        let mut out = Vec::new();
        s.process(&e, &stream_fetch_frame(0, 100, 0), &mut out)
            .unwrap();
        assert_eq!(
            delivered_offsets(&out),
            (0..6).collect::<Vec<_>>(),
            "streaming delivers EVERY record in the window; the group filter is inert on this tier"
        );
    }

    #[test]
    fn named_stream_tier_s_default_tier_marks_the_group_on_sub_to() {
        // Connection DEFAULT tier (#543) on the NAMED path: a streaming-default connection that `SubTo`s a
        // named stream WITHOUT explicitly selecting a tier has that named group marked streaming, the twin
        // of the default stream's `handle_sub` marking — so an unmarked named SUB streams.
        let e = DirectEngine::new(engine());
        produce_named_kh(&e, "orders", b"", b"", b"x");
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(
                FrameType::Connect,
                &named_streaming_connect_body(Some(ConsumeTier::Streaming), false),
            ),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(&e, &sub_to_frame(b"orders", b"g"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "SubTo accepted");
        assert!(
            e.engine_mut().is_streaming_in_stream("orders", "g"),
            "an unmarked named SUB adopts the connection's Tier-S default"
        );
        // And it consumes at Tier-S: a StreamFetch is served (not wrong-mode rejected).
        out.clear();
        s.process(&e, &stream_fetch_frame(0, 100, 0), &mut out)
            .unwrap();
        assert_eq!(
            delivered_offsets(&out),
            vec![0],
            "the Tier-S-default named group streams"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn deliver_batch_yields_the_same_records_as_n_per_record_delivers() {
        // #541 DIFFERENTIAL (the headline correctness proof): a batch-capable consumer's StreamFetch is
        // answered with a `DeliverBatch` whose decoded records are BYTE-FOR-BYTE the records a per-record
        // (batch-incapable) consumer gets as N `Deliver` frames — same offsets, generation, flags,
        // timestamp, key, headers, payload, same order. Variable key/headers/payload exercise the codec.
        let e = DirectEngine::new(engine());
        for i in 0..12u8 {
            produce_kh(&e, &[i, 7], &[i, 9, 9], &[i; 5]);
        }
        let mut batch_s = batch_session(&e, b"s");
        let mut plain_s = {
            // A batch-INCAPABLE (streaming-only) consumer: it gets per-record Deliver frames.
            e.with(|eng| eng.set_streaming_in_stream("", "s", true).unwrap())
                .unwrap();
            let mut s = Session::new();
            let mut out = Vec::new();
            s.process(
                &e,
                &frame(FrameType::Connect, &batch_connect_body(true, false)),
                &mut out,
            )
            .unwrap();
            let info = ironbus_proto::message::decode_info(&one_response(&out).1).unwrap();
            assert!(
                !info.deliver_batch,
                "a batch-incapable client gets no confirmation"
            );
            out.clear();
            s.process(&e, &frame(FrameType::Sub, b"s"), &mut out)
                .unwrap();
            s
        };

        let req = {
            let mut b = Vec::new();
            ironbus_proto::message::encode_stream_fetch(
                &ironbus_proto::message::StreamFetchBody {
                    start_offset: 0,
                    max_records: 100,
                    max_bytes: 0,
                    ..Default::default()
                },
                &mut b,
            );
            b
        };

        // The batch-capable response: ONE DeliverBatch (the whole sealed run) then a FlowEnd.
        let mut batch_out = Vec::new();
        batch_s
            .process(&e, &frame(FrameType::StreamFetch, &req), &mut batch_out)
            .unwrap();
        let batch_frames = decode_all(&batch_out);
        assert!(
            batch_frames
                .iter()
                .any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "a batch-capable consumer is served a DeliverBatch"
        );
        assert!(
            !batch_frames.iter().any(|(ty, _)| *ty == FrameType::Deliver),
            "the whole sealed run ships as ONE batch, no per-record Deliver"
        );
        let batch_body = &batch_frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::DeliverBatch)
            .unwrap()
            .1;
        let from_batch = decode_batch_records(batch_body);

        // The per-record response: N Deliver frames then a FlowEnd.
        let mut plain_out = Vec::new();
        plain_s
            .process(&e, &frame(FrameType::StreamFetch, &req), &mut plain_out)
            .unwrap();
        let plain_frames = decode_all(&plain_out);
        assert!(
            !plain_frames
                .iter()
                .any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "a batch-incapable consumer NEVER gets a DeliverBatch (back-compat)"
        );
        let from_plain: Vec<_> = plain_frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, body)| {
                let d = decode_deliver(body).unwrap();
                (
                    d.offset,
                    d.generation,
                    d.flags,
                    d.timestamp_ms,
                    d.key.to_vec(),
                    d.headers.to_vec(),
                    d.payload.to_vec(),
                )
            })
            .collect();

        assert_eq!(from_batch.len(), 12, "all 12 records delivered");
        assert_eq!(
            from_batch, from_plain,
            "the batch decodes to EXACTLY the per-record Deliver run (offsets reconstructed, CRC verified)"
        );
        // Both responses terminate with one FlowEnd carrying the same delivered count.
        let batch_end = batch_frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap();
        let plain_end = plain_frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap();
        assert_eq!(batch_end.1, plain_end.1, "same FlowEnd delivered count");
        assert_eq!(
            batch_end.1,
            12u32.to_le_bytes(),
            "FlowEnd counts every record"
        );
    }

    #[test]
    fn deliver_batch_reconstructs_offsets_and_resumes_from_a_mid_run_start() {
        // Per-record offset reconstruction: a batch starting at a non-zero offset reconstructs each
        // record's offset POSITIONALLY from the header's first_offset, and a bounded batch resumes
        // exactly where it left off, contiguous with the previous batch (no gap, no overlap).
        let e = DirectEngine::new(engine());
        for i in 0..20u8 {
            produce_kh(&e, b"", b"", &[i]);
        }
        let mut s = batch_session(&e, b"s");

        let fetch_from = |s: &mut Session, start: u64, max: u32| -> Vec<u64> {
            let mut b = Vec::new();
            ironbus_proto::message::encode_stream_fetch(
                &ironbus_proto::message::StreamFetchBody {
                    start_offset: start,
                    max_records: max,
                    max_bytes: 0,
                    ..Default::default()
                },
                &mut b,
            );
            let mut out = Vec::new();
            s.process(&e, &frame(FrameType::StreamFetch, &b), &mut out)
                .unwrap();
            let mut offs = Vec::new();
            for (ty, body) in decode_all(&out) {
                if ty == FrameType::DeliverBatch {
                    for r in decode_batch_records(&body) {
                        offs.push(r.0);
                    }
                }
            }
            offs
        };

        // A batch of 5 starting at offset 5 reconstructs offsets [5, 10).
        assert_eq!(fetch_from(&mut s, 5, 5), vec![5, 6, 7, 8, 9]);
        // Resuming at 10 with no overlap/gap.
        assert_eq!(fetch_from(&mut s, 10, 5), vec![10, 11, 12, 13, 14]);
        // The full run from 0.
        assert_eq!(fetch_from(&mut s, 0, 100), (0..20).collect::<Vec<_>>());
    }

    #[test]
    fn deliver_batch_tolerates_a_future_appended_header_field() {
        // FORWARD-COMPAT: a future server may append fields to the DeliverBatch header; a client decodes
        // its known fields and the record bytes still begin right after the DECLARED header block. Build a
        // batch frame whose header block is one byte longer than v1, then assert it decodes correctly.
        let e = DirectEngine::new(engine());
        for i in 0..3u8 {
            produce_kh(&e, b"", b"", &[i]);
        }
        let mut s = batch_session(&e, b"s");
        let mut req = Vec::new();
        ironbus_proto::message::encode_stream_fetch(
            &ironbus_proto::message::StreamFetchBody {
                start_offset: 0,
                max_records: 100,
                max_bytes: 0,
                ..Default::default()
            },
            &mut req,
        );
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::StreamFetch, &req), &mut out)
            .unwrap();
        let batch_body = decode_all(&out)
            .into_iter()
            .find(|(ty, _)| *ty == FrameType::DeliverBatch)
            .unwrap()
            .1;
        // Splice a future header byte INSIDE the declared block: bump field_len, insert a byte after the
        // v1 fields, and shift the record bytes after it. The header (version, field_len) is the first 3
        // bytes; the v1 block is the next 20 (first_offset 8 + generation 8 + record_count 4).
        let mut extended = Vec::new();
        extended.push(batch_body[0]); // version
        let new_field_len = (20u16) + 1;
        extended.extend_from_slice(&new_field_len.to_le_bytes());
        extended.extend_from_slice(&batch_body[3..3 + 20]); // the v1 block
        extended.push(0xEE); // a FUTURE appended header byte, inside the declared block
        extended.extend_from_slice(&batch_body[3 + 20..]); // the record bytes, unchanged
                                                           // The client decoder recovers the same records despite the future header field.
        let records = decode_batch_records(&extended);
        assert_eq!(records.len(), 3);
        assert_eq!(
            records.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
            vec![vec![0], vec![1], vec![2]]
        );
    }

    /// An engine with a SMALL segment cap, so a run of records spans several sealed segments plus the
    /// active tail — the boundary the raw batch (single-segment) splits on.
    fn small_segment_engine() -> Engine<InMemoryFs, ManualClock> {
        Engine::open(
            InMemoryFs::new(),
            ManualClock::new(),
            EngineConfig {
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                log: LogConfig {
                    max_segment_bytes: 160,
                    ..LogConfig::default()
                },
                ..test_config()
            },
        )
        .unwrap()
    }

    #[test]
    fn deliver_batch_spans_a_sealed_segment_then_a_per_record_active_tail_partial_batch() {
        // BOUNDARY / PARTIAL BATCH: with a small segment cap the run spans several sealed segments and the
        // active tail. The raw batch is bounded to ONE sealed segment, so the response is a SEQUENCE of
        // DeliverBatch frames (each a sealed segment's run) and per-record Deliver frames (the active
        // tail), and decoding the whole response in order yields EXACTLY the records — same offsets, same
        // order — that a per-record-only consumer gets. Integrity (CRC) is verified per record.
        let e = DirectEngine::new(small_segment_engine());
        for i in 0..16u8 {
            produce_kh(&e, &[i], &[i, 1], &[i; 6]);
        }
        assert!(
            e.engine_mut().segment_count() >= 2,
            "the small cap must have rolled into several segments"
        );
        let mut batch_s = batch_session(&e, b"s");
        let mut plain_s = {
            e.with(|eng| eng.set_streaming_in_stream("", "s", true).unwrap())
                .unwrap();
            let mut s = Session::new();
            let mut out = Vec::new();
            s.process(
                &e,
                &frame(FrameType::Connect, &batch_connect_body(true, false)),
                &mut out,
            )
            .unwrap();
            out.clear();
            s.process(&e, &frame(FrameType::Sub, b"s"), &mut out)
                .unwrap();
            s
        };
        let mut req = Vec::new();
        ironbus_proto::message::encode_stream_fetch(
            &ironbus_proto::message::StreamFetchBody {
                start_offset: 0,
                max_records: 100,
                max_bytes: 0,
                ..Default::default()
            },
            &mut req,
        );

        // Decode the batch-capable response in order: each DeliverBatch expands to its records, each
        // Deliver is one record; the concatenation is the whole run.
        let mut batch_out = Vec::new();
        batch_s
            .process(&e, &frame(FrameType::StreamFetch, &req), &mut batch_out)
            .unwrap();
        let batch_frames = decode_all(&batch_out);
        assert!(
            batch_frames
                .iter()
                .any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "at least one sealed segment ships as a DeliverBatch"
        );
        let mut from_batch: Vec<(u64, Vec<u8>)> = Vec::new();
        for (ty, body) in &batch_frames {
            match ty {
                FrameType::DeliverBatch => {
                    for r in decode_batch_records(body) {
                        from_batch.push((r.0, r.6));
                    }
                }
                FrameType::Deliver => {
                    let d = decode_deliver(body).unwrap();
                    from_batch.push((d.offset, d.payload.to_vec()));
                }
                _ => {}
            }
        }

        let mut plain_out = Vec::new();
        plain_s
            .process(&e, &frame(FrameType::StreamFetch, &req), &mut plain_out)
            .unwrap();
        let from_plain: Vec<(u64, Vec<u8>)> = decode_all(&plain_out)
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .map(|(_, body)| {
                let d = decode_deliver(body).unwrap();
                (d.offset, d.payload.to_vec())
            })
            .collect();

        assert_eq!(
            from_batch.len(),
            16,
            "every record delivered across the boundary"
        );
        assert_eq!(
            from_batch, from_plain,
            "batch (sealed segments) + per-record tail == the per-record-only run, in order"
        );
        // The offsets are exactly 0..16 with no gap or overlap across the sealed/active boundary.
        assert_eq!(
            from_batch.iter().map(|r| r.0).collect::<Vec<_>>(),
            (0..16).collect::<Vec<_>>()
        );
    }

    // ===== Linux sendfile(2) zero-copy Tier-S delivery (#1034 / #658) =============================
    // These prove the WIRING at the session buffer level over a REAL disk (`StdFs`) backend whose sealed
    // segments have spliceable fds: the header-only `out` plus the recorded splice directives reconstruct
    // BYTE-FOR-BYTE the wire the materialize+encode copy path produces, the batch body never enters `out`,
    // and the fallback (a memory backend / the kill-switch) emits no directives and ships the full-frame
    // copy path. The REAL `sendfile` syscall + partial-write loop + fd-lifetime tests live in `server.rs`;
    // the storage byte-range differential (incl. the encryption / compacted / remote fail-closes) lives in
    // `ironbus-storage`'s `read_range_fd_range_byte_range_is_identical_to_read_range_raw`.
    #[cfg(target_os = "linux")]
    mod sendfile_zerocopy {
        use super::*;
        use ironbus_core::compress::{compress_payload, CompressConfig};
        use ironbus_storage::fs::StdFs;

        /// A disk-backed engine with a SMALL segment cap so a run SEALS several segments (the raw fd path
        /// serves only the SEALED/indexed prefix) plus an active tail. `StdFs` gives each sealed segment a
        /// real spliceable fd (unlike `InMemoryFs`, whose `splice_fd` is `None`). Min-splice threshold OFF
        /// (`test_config`'s `0`), so the tiny runs these tests build still exercise the splice.
        fn disk_engine(dir: &std::path::Path) -> Engine<StdFs, ManualClock> {
            disk_engine_with_min_splice(dir, 0)
        }

        /// [`disk_engine`] with an EXPLICIT `sendfile(2)` min-splice threshold (#1198), for the
        /// threshold-routing tests.
        fn disk_engine_with_min_splice(
            dir: &std::path::Path,
            min_splice_bytes: u64,
        ) -> Engine<StdFs, ManualClock> {
            Engine::open(
                StdFs::new(dir.to_path_buf()),
                ManualClock::new(),
                EngineConfig {
                    log: LogConfig {
                        max_segment_bytes: 160,
                        ..LogConfig::default()
                    },
                    min_splice_bytes,
                    ..test_config()
                },
            )
            .unwrap()
        }

        fn produce_disk(
            e: &DirectEngine<StdFs, ManualClock>,
            key: &[u8],
            headers: &[u8],
            payload: &[u8],
        ) {
            e.engine_mut()
                .produce(&Append {
                    timestamp_ms: 42,
                    flags: RecordFlags::EMPTY,
                    key,
                    headers,
                    payload,
                })
                .unwrap();
        }

        /// A batch-capable Tier-S session over a disk engine, with `sendfile(2)` splicing on or off. It reads
        /// compressed messages, as nothing is spliced otherwise.
        fn disk_batch_session(
            e: &DirectEngine<StdFs, ManualClock>,
            group: &[u8],
            splice: bool,
        ) -> Session {
            e.with({
                let g = String::from_utf8(group.to_vec()).unwrap();
                move |eng| eng.set_streaming_in_stream("", &g, true).unwrap()
            })
            .unwrap();
            let mut s = Session::new().with_splice_enabled(splice);
            let mut out = Vec::new();
            s.process(
                e,
                &frame(FrameType::Connect, &batch_connect_body(true, true)),
                &mut out,
            )
            .unwrap();
            s.compressed_delivery_enabled = true;
            out.clear();
            s.process(e, &frame(FrameType::Sub, group), &mut out)
                .unwrap();
            s
        }

        fn stream_fetch_req() -> Vec<u8> {
            let mut req = Vec::new();
            ironbus_proto::message::encode_stream_fetch(
                &ironbus_proto::message::StreamFetchBody {
                    start_offset: 0,
                    max_records: 100,
                    max_bytes: 0,
                    ..Default::default()
                },
                &mut req,
            );
            req
        }

        /// Reads exactly `len` bytes at `offset` from a raw fd (a positioned `pread`), the userspace twin
        /// of what `sendfile(2)` splices — used to RECONSTRUCT the full wire from the header-only `out`
        /// plus the splice directives, so the test compares it to the copy path byte-for-byte.
        fn pread_exact(fd: std::os::fd::RawFd, offset: u64, len: usize) -> Vec<u8> {
            let mut buf = vec![0u8; len];
            let mut done = 0usize;
            while done < len {
                let at = libc::off_t::try_from(offset + done as u64).unwrap_or(libc::off_t::MAX);
                // SAFETY: `fd` is a valid open segment descriptor kept alive by the directive's holder;
                // `buf[done..]` has `len - done` bytes; `pread` reads at an explicit offset without moving
                // the fd cursor. Test-only reconstruction of the spliced bytes.
                #[allow(unsafe_code)]
                let n = unsafe { libc::pread(fd, buf[done..].as_mut_ptr().cast(), len - done, at) };
                assert!(n > 0, "pread short read reconstructing the spliced body");
                done += usize::try_from(n).unwrap_or(0);
            }
            buf
        }

        /// Rebuilds the FULL wire bytes the server would put on the socket: `out` (header-only where a
        /// splice was recorded) with each directive's spliced body `pread` back in at its `out_pos`.
        pub(super) fn reconstruct_wire(out: &[u8], splices: &[super::SpliceDirective]) -> Vec<u8> {
            let mut wire = Vec::new();
            let mut cursor = 0usize;
            for d in splices {
                wire.extend_from_slice(&out[cursor..d.out_pos]);
                wire.extend_from_slice(&pread_exact(
                    d.holder.splice_raw_fd(),
                    d.file_offset,
                    d.len,
                ));
                cursor = d.out_pos;
            }
            wire.extend_from_slice(&out[cursor..]);
            wire
        }

        #[test]
        fn socket_bytes_are_byte_identical_to_the_copy_path() {
            // (1) HEADLINE DIFFERENTIAL: the wire the sendfile path produces (header-only `out` + spliced
            // bodies) is BYTE-FOR-BYTE the wire the materialize+encode copy path produces for the SAME
            // window. Two disk engines with identical records; one splices, one copies.
            let dir_s = tempfile::tempdir().unwrap();
            let dir_c = tempfile::tempdir().unwrap();
            let es = DirectEngine::new(disk_engine(dir_s.path()));
            let ec = DirectEngine::new(disk_engine(dir_c.path()));
            for i in 0..16u8 {
                produce_disk(&es, &[i], &[i, 1], &[i; 6]);
                produce_disk(&ec, &[i], &[i, 1], &[i; 6]);
            }
            assert!(
                es.engine_mut().segment_count() >= 2,
                "the small cap must have sealed several segments"
            );
            let mut ss = disk_batch_session(&es, b"s", true);
            let mut sc = disk_batch_session(&ec, b"s", false);

            let mut out_splice = Vec::new();
            ss.process(
                &es,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out_splice,
            )
            .unwrap();
            let splices = ss.take_splices();
            assert!(
                !splices.is_empty(),
                "the disk sealed prefix was delivered via sendfile (directives emitted)"
            );

            let mut out_copy = Vec::new();
            sc.process(
                &ec,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out_copy,
            )
            .unwrap();
            assert!(
                sc.take_splices().is_empty(),
                "the copy session emits no directives"
            );

            assert_eq!(
                reconstruct_wire(&out_splice, &splices),
                out_copy,
                "the spliced wire == the copy-path wire, byte for byte"
            );
        }

        /// What is spliced keeps a file open until it is sent. So a pass ends after an answer with a spliced batch, however
        /// short it is, and the next one goes on with the rest of the requests. Apart from that, a consumer gets the same
        /// as without `sendfile`, also if it limits how many bytes it wants.
        #[test]
        fn a_pass_ends_after_a_spliced_answer() {
            let (dir_s, dir_c) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let es = DirectEngine::new(disk_engine(dir_s.path()));
            let ec = DirectEngine::new(disk_engine(dir_c.path()));
            for number in 0..16u8 {
                let payload = vec![number; usize::from(number % 5) * 10];
                produce_disk(&es, &[number], &[number, 1], &payload);
                produce_disk(&ec, &[number], &[number, 1], &payload);
            }
            let mut ss = disk_batch_session(&es, b"s", true);
            let mut sc = disk_batch_session(&ec, b"s", false);
            let mut ended_early = 0;
            for start in 0..16 {
                for max_bytes in [0, 1, 60, 120, 250, 500] {
                    let request = stream_fetch_frame(start, 100, max_bytes);
                    let (requests, mut consumed) = (request.repeat(2), 0);
                    let (mut answers, mut expected) = (Vec::new(), Vec::new());
                    for _ in 0..2 {
                        sc.process(&ec, &request, &mut expected).unwrap();
                        let mut out = Vec::new();
                        let rest = &requests[consumed..];
                        let progress = ss.process(&es, rest, &mut out).unwrap();
                        let splices = ss.take_splices();
                        answers.extend(reconstruct_wire(&out, &splices));
                        if splices.is_empty() {
                            assert!(progress.needed > 0 && progress.consumed == rest.len());
                        } else {
                            assert_eq!((splices.len(), progress.needed), (1, 0));
                            assert_eq!(progress.consumed, request.len());
                            ended_early += 1;
                        }
                        consumed += progress.consumed;
                    }
                    assert_eq!(answers, expected, "from {start}, {max_bytes} bytes");
                }
            }
            assert!(ended_early > 100, "{ended_early}");
        }

        #[test]
        fn body_bytes_are_absent_from_out_when_spliced() {
            // (2) ZERO-COPY HAPPENS: when a splice directive is emitted, the batch BODY (the sealed record
            // bytes) is NOT present in `out` — the body never entered userspace; only the frame header did.
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = disk_batch_session(&e, b"s", true);
            let mut out = Vec::new();
            s.process(
                &e,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out,
            )
            .unwrap();
            let splices = s.take_splices();
            assert!(!splices.is_empty());
            for d in &splices {
                let body = pread_exact(d.holder.splice_raw_fd(), d.file_offset, d.len);
                assert!(d.len > 0, "a splice carries a non-empty body");
                assert!(
                    !out.windows(body.len()).any(|w| w == body.as_slice()),
                    "the spliced body must NOT appear in `out` (zero user-space copy)"
                );
                assert!(d.out_pos <= out.len(), "the splice injects within `out`");
            }
        }

        /// A consumer that cannot read compressed messages gets them decompressed (#1066). So its messages cannot come
        /// straight from the disk.
        #[test]
        fn only_a_consumer_that_reads_compressed_messages_gets_spliced_bodies() {
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            let text = lz4_compressible_payload();
            let stored = compress_payload(&text, &CompressConfig::default()).unwrap();
            for _ in 0..4 {
                e.engine_mut()
                    .produce(&Append {
                        timestamp_ms: 0,
                        flags: stored.flag(),
                        key: b"",
                        headers: b"",
                        payload: &stored.stored,
                    })
                    .unwrap();
            }
            for reads_compressed in [false, true] {
                let mut s = disk_batch_session(&e, b"s", true);
                s.compressed_delivery_enabled = reads_compressed;
                let mut out = Vec::new();
                let request = frame(FrameType::StreamFetch, &stream_fetch_req());
                s.process(&e, &request, &mut out).unwrap();
                assert_eq!(s.take_splices().is_empty(), !reads_compressed);
                if !reads_compressed {
                    let plain = (RecordFlags::EMPTY.bits(), text.clone());
                    assert!(
                        delivered_flags_and_payloads(&out) == vec![plain; 4],
                        "all of them"
                    );
                }
            }
        }

        #[test]
        fn splice_sits_between_the_batch_header_and_the_tail_no_torn_frames() {
            // (5) NO TORN FRAMES / ORDERING: with several sealed segments + an active tail, the response is
            // a sequence of DeliverBatch (spliced) + tail Deliver frames. The directives are ordered by
            // `out_pos`, and reconstructing + decoding the wire in order yields EXACTLY the records the
            // copy path does — the splice sits precisely between each batch header and the following frames.
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = disk_batch_session(&e, b"s", true);
            let mut out = Vec::new();
            s.process(
                &e,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out,
            )
            .unwrap();
            let splices = s.take_splices();
            assert!(!splices.is_empty());
            for w in splices.windows(2) {
                assert!(
                    w[0].out_pos < w[1].out_pos,
                    "directives are strictly ordered by out_pos (no interleave)"
                );
            }
            let wire = reconstruct_wire(&out, &splices);
            let frames = decode_all(&wire);
            assert!(frames.iter().any(|(t, _)| *t == FrameType::DeliverBatch));
            let mut got: Vec<u64> = Vec::new();
            for (ty, body) in &frames {
                match ty {
                    FrameType::DeliverBatch => {
                        for r in decode_batch_records(body) {
                            got.push(r.0);
                        }
                    }
                    FrameType::Deliver => got.push(decode_deliver(body).unwrap().offset),
                    _ => {}
                }
            }
            assert_eq!(
                got,
                (0..16).collect::<Vec<_>>(),
                "every offset in order across the sealed/active boundary — no torn or duplicated frame"
            );
        }

        #[test]
        fn memory_backend_fails_closed_to_the_copy_path() {
            // (3a) FALLBACK — a MEMORY backend has no spliceable fd, so even with splicing ENABLED the
            // engine fail-closes to the copy path: NO directives, and the wire carries full DeliverBatch
            // frames byte-identical to the splice-off run.
            let e = DirectEngine::new(small_segment_engine()); // InMemoryFs
            for i in 0..16u8 {
                produce_kh(&e, &[i], &[i, 1], &[i; 6]);
            }
            e.with(|eng| eng.set_streaming_in_stream("", "s", true).unwrap())
                .unwrap();
            let mut s = Session::new().with_splice_enabled(true);
            let mut scratch = Vec::new();
            s.process(
                &e,
                &frame(FrameType::Connect, &batch_connect_body(true, true)),
                &mut scratch,
            )
            .unwrap();
            s.compressed_delivery_enabled = true;
            scratch.clear();
            s.process(&e, &frame(FrameType::Sub, b"s"), &mut scratch)
                .unwrap();

            let mut out = Vec::new();
            s.process(
                &e,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out,
            )
            .unwrap();
            assert!(
                s.take_splices().is_empty(),
                "a memory backend never splices (no spliceable fd)"
            );
            assert!(
                decode_all(&out)
                    .iter()
                    .any(|(t, _)| *t == FrameType::DeliverBatch),
                "the sealed run still ships as a DeliverBatch via the copy path"
            );
        }

        #[test]
        fn kill_switch_forces_the_full_frame_copy_path() {
            // (3b) FALLBACK — with splicing DISABLED (a TLS wire, a non-Linux build, or the operator
            // kill-switch) the session emits NO directives and the batch BODY is present in `out` (the
            // full-frame copy path), byte-identical to what the splice-off wire always was.
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = disk_batch_session(&e, b"s", false);
            let mut out = Vec::new();
            s.process(
                &e,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out,
            )
            .unwrap();
            assert!(
                s.take_splices().is_empty(),
                "a disabled connection never emits a splice directive"
            );
            // The whole run decodes straight out of `out` (bodies present) — the copy path.
            let mut got: Vec<u64> = Vec::new();
            for (ty, body) in decode_all(&out) {
                match ty {
                    FrameType::DeliverBatch => {
                        for r in decode_batch_records(&body) {
                            got.push(r.0);
                        }
                    }
                    FrameType::Deliver => got.push(decode_deliver(&body).unwrap().offset),
                    _ => {}
                }
            }
            assert_eq!(got, (0..16).collect::<Vec<_>>());
        }

        // ===== Tier-W work-queue sendfile(2) parity (#1175) ======================================
        // The Tier-W (lease/reseal) `flush_run` batch path splices its DeliverBatch body from the page
        // cache on a splice-enabled plaintext Linux connection, exactly as the Tier-S path does — but the
        // batch carries the reseal generation and the ACTIVE-tail remainder ships per-record from the
        // decoded records. These mirror the Tier-S suite above, driven by a batch-capable WORK-QUEUE
        // consumer (NOT streaming) through a `Fetch`.

        /// A batch-capable Tier-W WORK-QUEUE session over a disk engine, with `sendfile(2)` splicing on or
        /// off. Unlike [`disk_batch_session`] the group is NOT marked streaming, so a `Fetch` drains it
        /// through the lease/reseal `flush_run` batch path (the Tier-W splice seam) rather than the
        /// cursor-based Tier-S stream fetch.
        fn disk_work_batch_session(
            e: &DirectEngine<StdFs, ManualClock>,
            group: &[u8],
            splice: bool,
        ) -> Session {
            let mut s = Session::new().with_splice_enabled(splice);
            let mut out = Vec::new();
            s.process(
                e,
                &frame(FrameType::Connect, &batch_connect_body(true, true)),
                &mut out,
            )
            .unwrap();
            out.clear();
            s.process(e, &frame(FrameType::Sub, group), &mut out)
                .unwrap();
            s
        }

        #[test]
        fn tier_w_socket_bytes_are_byte_identical_to_the_copy_path() {
            // (a) HEADLINE DIFFERENTIAL: the wire the Tier-W sendfile path produces (header-only `out` +
            // spliced bodies) is BYTE-FOR-BYTE the wire the materialize+encode copy path produces for the
            // SAME lease batch. Two disk engines with identical records; one splices, one copies.
            let dir_s = tempfile::tempdir().unwrap();
            let dir_c = tempfile::tempdir().unwrap();
            let es = DirectEngine::new(disk_engine(dir_s.path()));
            let ec = DirectEngine::new(disk_engine(dir_c.path()));
            for i in 0..16u8 {
                produce_disk(&es, &[i], &[i, 1], &[i; 6]);
                produce_disk(&ec, &[i], &[i, 1], &[i; 6]);
            }
            assert!(
                es.engine_mut().segment_count() >= 2,
                "the small cap must have sealed several segments"
            );
            let mut ss = disk_work_batch_session(&es, b"w", true);
            let mut sc = disk_work_batch_session(&ec, b"w", false);

            let mut out_splice = Vec::new();
            ss.process(&es, &fetch_frame(100, 0, 0, true), &mut out_splice)
                .unwrap();
            let splices = ss.take_splices();
            assert!(
                !splices.is_empty(),
                "the disk sealed prefix of the lease batch was delivered via sendfile (directives emitted)"
            );

            let mut out_copy = Vec::new();
            sc.process(&ec, &fetch_frame(100, 0, 0, true), &mut out_copy)
                .unwrap();
            assert!(
                sc.take_splices().is_empty(),
                "the copy session emits no directives"
            );
            assert!(!out_copy.is_empty(), "the copy path produced a response");

            assert_eq!(
                reconstruct_wire(&out_splice, &splices),
                out_copy,
                "the Tier-W spliced wire == the copy-path wire, byte for byte (incl. the reseal generation)"
            );
        }

        #[test]
        fn tier_w_body_bytes_are_absent_from_out_when_spliced() {
            // (b) ZERO-COPY HAPPENS: when a Tier-W splice directive is emitted, the batch BODY (the sealed
            // record bytes) is NOT present in `out` — the body never entered userspace; only the frame
            // header did.
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = disk_work_batch_session(&e, b"w", true);
            let mut out = Vec::new();
            s.process(&e, &fetch_frame(100, 0, 0, true), &mut out)
                .unwrap();
            let splices = s.take_splices();
            assert!(!splices.is_empty());
            for d in &splices {
                let body = pread_exact(d.holder.splice_raw_fd(), d.file_offset, d.len);
                assert!(d.len > 0, "a splice carries a non-empty body");
                assert!(
                    !out.windows(body.len()).any(|w| w == body.as_slice()),
                    "the spliced body must NOT appear in `out` (zero user-space copy)"
                );
                assert!(d.out_pos <= out.len(), "the splice injects within `out`");
            }
        }

        #[test]
        fn tier_w_memory_backend_fails_closed_to_the_copy_path() {
            // (c) FALLBACK — a MEMORY backend has no spliceable fd, so even with splicing ENABLED the
            // engine fail-closes to the copy path: NO directives, and the wire carries full DeliverBatch
            // frames byte-identical to the splice-off run.
            let e = DirectEngine::new(small_segment_engine()); // InMemoryFs
            for i in 0..16u8 {
                produce_kh(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = Session::new().with_splice_enabled(true);
            let mut scratch = Vec::new();
            s.process(
                &e,
                &frame(FrameType::Connect, &batch_connect_body(true, true)),
                &mut scratch,
            )
            .unwrap();
            scratch.clear();
            s.process(&e, &frame(FrameType::Sub, b"w"), &mut scratch)
                .unwrap();

            let mut out = Vec::new();
            s.process(&e, &fetch_frame(100, 0, 0, true), &mut out)
                .unwrap();
            assert!(
                s.take_splices().is_empty(),
                "a memory backend never splices (no spliceable fd)"
            );
            assert!(
                decode_all(&out)
                    .iter()
                    .any(|(t, _)| *t == FrameType::DeliverBatch),
                "the sealed run still ships as a DeliverBatch via the copy path"
            );
        }

        #[test]
        fn tier_w_kill_switch_forces_the_full_frame_copy_path() {
            // (c) FALLBACK — with splicing DISABLED (a TLS wire, a non-Linux build, or the operator
            // kill-switch) the Tier-W session emits NO directives and the batch BODY is present in `out`
            // (the full-frame copy path); decoding it yields exactly the records the splice run does.
            let dir_off = tempfile::tempdir().unwrap();
            let dir_on = tempfile::tempdir().unwrap();
            let e_off = DirectEngine::new(disk_engine(dir_off.path()));
            let e_on = DirectEngine::new(disk_engine(dir_on.path()));
            for i in 0..16u8 {
                produce_disk(&e_off, &[i], &[i, 1], &[i; 6]);
                produce_disk(&e_on, &[i], &[i, 1], &[i; 6]);
            }
            let mut s_off = disk_work_batch_session(&e_off, b"w", false);
            let mut out_off = Vec::new();
            s_off
                .process(&e_off, &fetch_frame(100, 0, 0, true), &mut out_off)
                .unwrap();
            assert!(
                s_off.take_splices().is_empty(),
                "a disabled connection never emits a splice directive"
            );
            // The whole run decodes straight out of `out_off` (bodies present) — the copy path.
            let decode_offsets = |wire: &[u8]| -> Vec<u64> {
                let mut got: Vec<u64> = Vec::new();
                for (ty, body) in decode_all(wire) {
                    match ty {
                        FrameType::DeliverBatch => {
                            for r in decode_batch_records(&body) {
                                got.push(r.0);
                            }
                        }
                        FrameType::Deliver => got.push(decode_deliver(&body).unwrap().offset),
                        _ => {}
                    }
                }
                got
            };
            let off_offsets = decode_offsets(&out_off);
            assert!(!off_offsets.is_empty(), "the copy path delivered records");

            // The splice-ON run delivers the SAME offsets (reconstructing its spliced bodies).
            let mut s_on = disk_work_batch_session(&e_on, b"w", true);
            let mut out_on = Vec::new();
            s_on.process(&e_on, &fetch_frame(100, 0, 0, true), &mut out_on)
                .unwrap();
            let splices = s_on.take_splices();
            assert!(!splices.is_empty());
            let on_offsets = decode_offsets(&reconstruct_wire(&out_on, &splices));
            assert_eq!(
                off_offsets, on_offsets,
                "kill-switch copy path and splice path deliver identical offsets"
            );
        }

        #[test]
        fn tier_w_a_flipped_stored_body_byte_is_rejected_by_the_client_crc() {
            // (d) CRC END-TO-END: the sendfile path ships each stored record frame (its header + body CRC)
            // VERBATIM, so a single corrupted body byte is caught by the client's per-record CRC check
            // exactly as for a per-record Deliver. Splice the Tier-W batch, reconstruct the wire, then flip
            // one byte of a spliced record's frame and confirm it no longer decodes.
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = disk_work_batch_session(&e, b"w", true);
            let mut out = Vec::new();
            s.process(&e, &fetch_frame(100, 0, 0, true), &mut out)
                .unwrap();
            let splices = s.take_splices();
            assert!(!splices.is_empty(), "the sealed prefix spliced");
            let wire = reconstruct_wire(&out, &splices);
            let batch = decode_all(&wire)
                .into_iter()
                .find(|(t, _)| *t == FrameType::DeliverBatch)
                .expect("a DeliverBatch on the wire")
                .1;
            let (_hdr, record_bytes) =
                ironbus_proto::message::decode_deliver_batch(&batch).expect("batch header decodes");
            // The intact first record decodes (its CRC verifies) — the control.
            let (_view, consumed) =
                ironbus_core::codec::decode(record_bytes).expect("the intact stored body decodes");
            // Flip one byte inside that record's frame: the client's per-record CRC must now reject it.
            let mut corrupted = record_bytes.to_vec();
            corrupted[consumed / 2] ^= 0xFF;
            assert!(
                ironbus_core::codec::decode(&corrupted).is_err(),
                "a flipped stored body byte fails the client's per-record CRC check"
            );
        }

        #[test]
        fn tier_w_splice_holder_survives_a_concurrent_segment_retire() {
            // (e) fd LIFETIME / RETIRE RACE: the Tier-W splice directive's holder owns a FRESH, INDEPENDENT
            // segment fd (a `FdRun` opened by `work_batch_fd_in`), so dropping the whole engine AND
            // unlinking every segment file (what a concurrent compaction retire does) does NOT close it —
            // the kernel keeps the inode alive for the open fd, and the spliced bytes are still readable.
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            let mut s = disk_work_batch_session(&e, b"w", true);
            let mut out = Vec::new();
            s.process(&e, &fetch_frame(100, 0, 0, true), &mut out)
                .unwrap();
            let splices = s.take_splices();
            assert!(!splices.is_empty());
            // Capture the ORIGINAL spliced bytes before the retire.
            let d = &splices[0];
            let before = pread_exact(d.holder.splice_raw_fd(), d.file_offset, d.len);
            assert!(!before.is_empty(), "a splice carries a non-empty body");
            // Drop the session and the whole engine, then RETIRE every segment file on disk (an unlink),
            // while the directive's owned fd stays open.
            drop(s);
            drop(e);
            for entry in std::fs::read_dir(dir.path()).unwrap() {
                let path = entry.unwrap().path();
                if path.is_file() {
                    let _ = std::fs::remove_file(&path);
                }
            }
            // The held fd still reads the ORIGINAL bytes: the retire did not close it (the holder keeps it
            // open across the whole splice — the retire-race guarantee the server's writer relies on).
            let after = pread_exact(d.holder.splice_raw_fd(), d.file_offset, d.len);
            assert_eq!(
                before, after,
                "the spliced fd survives the engine drop + segment retire (holder keeps it open)"
            );
        }

        // ===== Min-splice auto-on threshold (#1198) ==============================================
        // A spliceable run BELOW `min_splice_bytes` routes to the byte-identical copy path (the
        // splice's fixed per-run costs only pay above it); at or above, it splices. The operator
        // kill-switch (splice_enabled = false) forcing the copy path regardless is pinned by
        // `kill_switch_forces_the_full_frame_copy_path` / `tier_w_kill_switch_forces_the_full_frame_
        // copy_path` above, unchanged.

        #[test]
        fn min_splice_threshold_routes_a_small_run_to_the_copy_path() {
            // Tier-S: a splice-ENABLED session over an engine whose threshold exceeds every run in the
            // window emits NO directives — and the wire is byte-for-byte the copy engine's (the
            // threshold is pure routing policy, never a wire change).
            let dir_t = tempfile::tempdir().unwrap();
            let dir_c = tempfile::tempdir().unwrap();
            let et = DirectEngine::new(disk_engine_with_min_splice(dir_t.path(), 1 << 20));
            let ec = DirectEngine::new(disk_engine(dir_c.path()));
            for i in 0..16u8 {
                produce_disk(&et, &[i], &[i, 1], &[i; 6]);
                produce_disk(&ec, &[i], &[i, 1], &[i; 6]);
            }
            let mut st = disk_batch_session(&et, b"s", true);
            let mut sc = disk_batch_session(&ec, b"s", false);
            let mut out_thresh = Vec::new();
            st.process(
                &et,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out_thresh,
            )
            .unwrap();
            assert!(
                st.take_splices().is_empty(),
                "every run in this window is below the 1 MiB threshold: no splice directive"
            );
            let mut out_copy = Vec::new();
            sc.process(
                &ec,
                &frame(FrameType::StreamFetch, &stream_fetch_req()),
                &mut out_copy,
            )
            .unwrap();
            assert_eq!(
                out_thresh, out_copy,
                "the threshold-rerouted wire == the copy-path wire, byte for byte"
            );
        }

        #[test]
        fn min_splice_threshold_engages_at_and_only_at_the_boundary() {
            // The `>=` boundary, engine-level for exactness: with the threshold set EXACTLY to a run's
            // on-disk byte length the run still splices (`Fd`); one byte higher routes it to the copy
            // path (`Copy`). Uses the Tier-S engine chokepoint directly so the boundary is exact.
            use crate::engine::StreamFdBatch;
            let dir = tempfile::tempdir().unwrap();
            let e = DirectEngine::new(disk_engine(dir.path()));
            for i in 0..16u8 {
                produce_disk(&e, &[i], &[i, 1], &[i; 6]);
            }
            e.with(|eng| eng.set_streaming_in_stream("", "s", true).unwrap())
                .unwrap();
            // Threshold 0 (`disk_engine`): the first sealed run splices; capture its byte length.
            let len = e
                .with(|eng| {
                    match eng
                        .stream_fetch_fd_in("s", MemberId::default(), Offset::new(0), 100, None)
                        .unwrap()
                    {
                        StreamFdBatch::Fd { len, .. } => len,
                        StreamFdBatch::Copy(_) => panic!("threshold 0 must splice a sealed run"),
                    }
                })
                .unwrap();
            assert!(len > 0);
            // Exactly AT the threshold: still spliced (the gate is `>=`).
            e.with(move |eng| eng.set_min_splice_bytes(len as u64))
                .unwrap();
            let at = e
                .with(|eng| {
                    eng.stream_fetch_fd_in("s", MemberId::default(), Offset::new(0), 100, None)
                        .unwrap()
                })
                .unwrap();
            assert!(
                matches!(at, StreamFdBatch::Fd { .. }),
                "a run exactly at the threshold splices"
            );
            // One byte ABOVE: routed to the byte-identical copy path.
            e.with(move |eng| eng.set_min_splice_bytes(len as u64 + 1))
                .unwrap();
            let above = e
                .with(|eng| {
                    eng.stream_fetch_fd_in("s", MemberId::default(), Offset::new(0), 100, None)
                        .unwrap()
                })
                .unwrap();
            match above {
                StreamFdBatch::Copy(batch) => assert_eq!(
                    batch.raw.bytes.len(),
                    len,
                    "the copy route serves the same run bytes"
                ),
                StreamFdBatch::Fd { .. } => panic!("a run below the threshold must not splice"),
            }
        }

        #[test]
        fn tier_w_min_splice_threshold_routes_a_small_run_to_the_copy_path() {
            // Tier-W twin: the lease/reseal `flush_run` batch path honors the SAME engine chokepoint —
            // a splice-enabled work-queue session over a high-threshold engine emits NO directives and
            // its wire is byte-for-byte the copy engine's (incl. the reseal generation).
            let dir_t = tempfile::tempdir().unwrap();
            let dir_c = tempfile::tempdir().unwrap();
            let et = DirectEngine::new(disk_engine_with_min_splice(dir_t.path(), 1 << 20));
            let ec = DirectEngine::new(disk_engine(dir_c.path()));
            for i in 0..16u8 {
                produce_disk(&et, &[i], &[i, 1], &[i; 6]);
                produce_disk(&ec, &[i], &[i, 1], &[i; 6]);
            }
            let mut st = disk_work_batch_session(&et, b"w", true);
            let mut sc = disk_work_batch_session(&ec, b"w", false);
            let mut out_thresh = Vec::new();
            st.process(&et, &fetch_frame(100, 0, 0, true), &mut out_thresh)
                .unwrap();
            assert!(
                st.take_splices().is_empty(),
                "every Tier-W run in this window is below the 1 MiB threshold: no splice directive"
            );
            let mut out_copy = Vec::new();
            sc.process(&ec, &fetch_frame(100, 0, 0, true), &mut out_copy)
                .unwrap();
            assert!(!out_copy.is_empty(), "the copy path produced a response");
            assert_eq!(
                out_thresh, out_copy,
                "the Tier-W threshold-rerouted wire == the copy-path wire, byte for byte"
            );
        }
    }

    #[test]
    fn an_old_client_never_gets_a_deliver_batch_and_the_wire_is_byte_identical() {
        // BACK-COMPAT: a batch-INCAPABLE consumer (an old client, or one that did not advertise) is
        // served the per-record `Deliver` run byte-for-byte the pre-#541 wire, and NEVER the new tag.
        // BACK-COMPAT: a batch-INCAPABLE consumer (an old client, or one that did not advertise) is
        // served the per-record `Deliver` run byte-for-byte the pre-#541 wire, and NEVER the new tag.
        let e = DirectEngine::new(engine());
        for i in 0..5u8 {
            produce_kh(&e, b"", b"", &[i]);
        }
        // A streaming-but-NOT-batch consumer.
        e.with(|eng| eng.set_streaming_in_stream("", "s", true).unwrap())
            .unwrap();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &batch_connect_body(true, false)),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Sub, b"s"), &mut out)
            .unwrap();
        out.clear();
        let mut req = Vec::new();
        ironbus_proto::message::encode_stream_fetch(
            &ironbus_proto::message::StreamFetchBody {
                start_offset: 0,
                max_records: 100,
                max_bytes: 0,
                ..Default::default()
            },
            &mut req,
        );
        s.process(&e, &frame(FrameType::StreamFetch, &req), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "an old client is NEVER sent the DeliverBatch tag"
        );
        let delivers = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::Deliver)
            .count();
        assert_eq!(delivers, 5, "every record arrives as a per-record Deliver");
        assert_eq!(frames.last().unwrap().0, FrameType::FlowEnd);
    }

    /// Produces a keyed record through the engine, for the `key_shared` session tests.
    fn produce_keyed<C: Clock + Clone>(
        e: &DirectEngine<InMemoryFs, C>,
        key: &[u8],
        payload: &[u8],
    ) {
        e.engine_mut()
            .produce(&Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key,
                headers: b"",
                payload,
            })
            .unwrap();
    }

    /// Connects and subscribes a fresh session (with the given member id) to `group`, returning it.
    fn connect_and_sub(
        e: &DirectEngine<InMemoryFs, ManualClock>,
        member: MemberId,
        group: &[u8],
    ) -> Session {
        let mut s = Session::with_member_id(member);
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(e, &frame(FrameType::Sub, group), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "SUB is acked");
        s
    }

    #[test]
    fn key_shared_over_the_wire_routes_a_key_to_one_member_in_order() {
        // End-to-end over the session layer (#64): a configured key_shared group, two member
        // connections, keyed records. A key's records all go to its one owner, in offset order, and
        // the non-owner never sees them. The default (unconfigured) behavior is untouched.
        let e = DirectEngine::new(engine());
        e.engine_mut()
            .set_configured_key_shared_groups(["shared".to_string()]);
        let m1 = MemberId::new(101);
        let m2 = MemberId::new(202);
        let mut s1 = connect_and_sub(&e, m1, b"shared");
        let mut s2 = connect_and_sub(&e, m2, b"shared");
        // The SUB put the group into key_shared mode and joined both members.
        assert_eq!(
            e.engine_mut().key_ordering_in_stream("", "shared"),
            KeyOrdering::KeyShared
        );
        // Find a key owned by m1.
        let key = (0..2000u32)
            .map(|n| format!("k{n}").into_bytes())
            .find(|k| {
                matches!(
                    e.engine_mut().route_decision_in_stream(
                        "",
                        "shared",
                        m1,
                        k,
                        ironbus_core::types::Offset::ZERO
                    ),
                    Some(ironbus_core::keyshared::RouteDecision::Deliver)
                )
            })
            .expect("a key owned by m1");
        produce_keyed(&e, &key, b"first");
        produce_keyed(&e, &key, b"second");
        // m2 (the non-owner) fetches: it gets nothing for this key.
        let mut out = Vec::new();
        s2.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "the non-owner sees no record for the owner's key"
        );
        // m1 (the owner) fetches: it gets the first record (only one, since the key is then busy).
        out.clear();
        s1.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        let got = delivered_payloads(&out);
        assert_eq!(
            got,
            vec![b"first".to_vec()],
            "owner gets the first record only"
        );
        // Ack it, then the second delivers (per-key order over the wire).
        let frames = decode_all(&out);
        let d = decode_deliver(&frames[0].1).unwrap();
        let mut ack_body = Vec::new();
        encode_ack(
            &AckBody {
                offset: d.offset,
                generation: d.generation,
                op: AckOp::Ack,
                delay_ms: 0,
            },
            &mut ack_body,
        );
        out.clear();
        s1.process(&e, &frame(FrameType::Ack, &ack_body), &mut out)
            .unwrap();
        out.clear();
        s1.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"second".to_vec()],
            "the second record delivers only after the first is acked"
        );
    }

    /// Connects a streams-capable session with a given member id and `SubTo`-binds it to a NAMED
    /// stream's work-group, for the named-stream `key_shared` wire test.
    fn connect_streams_and_sub_to(
        e: &DirectEngine<InMemoryFs, ManualClock>,
        member: MemberId,
        stream: &[u8],
        group: &[u8],
    ) -> Session {
        let mut s = Session::with_member_id(member);
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: true,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut body,
        );
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Connect, &body), &mut out)
            .unwrap();
        out.clear();
        s.process(e, &sub_to_frame(stream, group), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "SubTo is acked");
        s
    }

    #[test]
    fn key_shared_over_the_wire_routes_a_named_stream_key_to_one_member_in_order() {
        // End-to-end over the session layer (#64 follow-up): a configured key_shared group `SubTo`-bound
        // on a NAMED stream, two member connections, keyed records. A key's records all go to its one
        // owner, in offset order, and the non-owner never sees them — the named-stream twin of
        // `key_shared_over_the_wire_routes_a_key_to_one_member_in_order`. The ack routes to the stream's
        // own cursor and FREES the key so the next record delivers.
        let e = DirectEngine::new(engine());
        e.engine_mut()
            .set_configured_key_shared_groups(["shared".to_string()]);
        // The named stream must be resident before a SubTo can bind it.
        e.engine_mut().declare_stream("orders").unwrap();
        let m1 = MemberId::new(101);
        let m2 = MemberId::new(202);
        let mut s1 = connect_streams_and_sub_to(&e, m1, b"orders", b"shared");
        let mut s2 = connect_streams_and_sub_to(&e, m2, b"orders", b"shared");
        // The SubTo put the NAMED stream's group into key_shared mode and joined both members.
        assert_eq!(
            e.engine_mut().key_ordering_in_stream("orders", "shared"),
            KeyOrdering::KeyShared
        );
        // Find a key owned by m1 on the named stream.
        let key = (0..2000u32)
            .map(|n| format!("k{n}").into_bytes())
            .find(|k| {
                matches!(
                    e.engine_mut().route_decision_in_stream(
                        "orders",
                        "shared",
                        m1,
                        k,
                        ironbus_core::types::Offset::ZERO
                    ),
                    Some(ironbus_core::keyshared::RouteDecision::Deliver)
                )
            })
            .expect("a key owned by m1");
        for p in [&b"first"[..], b"second"] {
            e.engine_mut()
                .produce_in_stream(
                    "orders",
                    &Append {
                        timestamp_ms: 0,
                        flags: RecordFlags::EMPTY,
                        key: &key,
                        headers: b"",
                        payload: p,
                    },
                )
                .unwrap();
        }
        // m2 (the non-owner) fetches: nothing for this key on the named stream.
        let mut out = Vec::new();
        s2.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "the non-owner sees no record for the owner's key on the named stream"
        );
        // m1 (the owner) fetches: the first record only (the key is then busy).
        out.clear();
        s1.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"first".to_vec()],
            "owner gets the first record only"
        );
        // Ack it (routes to the named stream's own cursor + frees the key); the second then delivers.
        let frames = decode_all(&out);
        let d = decode_deliver(&frames[0].1).unwrap();
        let mut ack_body = Vec::new();
        encode_ack(
            &AckBody {
                offset: d.offset,
                generation: d.generation,
                op: AckOp::Ack,
                delay_ms: 0,
            },
            &mut ack_body,
        );
        out.clear();
        s1.process(&e, &frame(FrameType::Ack, &ack_body), &mut out)
            .unwrap();
        out.clear();
        s1.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"second".to_vec()],
            "the second record delivers only after the first is acked on the named stream"
        );
    }

    #[test]
    fn an_unconfigured_group_stays_plain_competing_over_the_wire() {
        // A group NOT in the configured key_shared set keeps plain competing distribution even
        // though another group is key_shared: the default path is unaffected (#64).
        let e = DirectEngine::new(engine());
        e.engine_mut()
            .set_configured_key_shared_groups(["shared".to_string()]);
        produce_keyed(&e, b"some-key", b"a");
        produce_keyed(&e, b"some-key", b"b");
        let mut s = connect_and_sub(&e, MemberId::new(1), b"plain");
        assert_eq!(
            e.engine_mut().key_ordering_in_stream("", "plain"),
            KeyOrdering::None,
            "an unconfigured group is not key_shared"
        );
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        // Plain competing: both same-key records deliver to the single member with no affinity gate.
        assert_eq!(
            delivered_payloads(&out),
            vec![b"a".to_vec(), b"b".to_vec()],
            "a plain group delivers same-key records normally"
        );
    }

    #[test]
    fn leaving_a_key_shared_group_drops_membership() {
        // UNSUB (and switching subscriptions) leaves the key_shared group's member set (#64).
        let e = DirectEngine::new(engine());
        e.engine_mut()
            .set_configured_key_shared_groups(["shared".to_string()]);
        let m = MemberId::new(5);
        let mut s = connect_and_sub(&e, m, b"shared");
        // Without another consumer, there would be no such group afterwards.
        connect_and_sub(&e, MemberId::new(6), b"shared");
        assert!(
            !e.engine_mut().join_member_in_stream("", "shared", m),
            "the member is already joined via SUB"
        );
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Unsub, b""), &mut out)
            .unwrap();
        assert!(
            e.engine_mut().join_member_in_stream("", "shared", m),
            "after UNSUB the member is no longer in the set (re-join changes it)"
        );
    }

    #[test]
    fn ack_in_a_subscribed_group_commits_only_that_group() {
        let e = DirectEngine::new(engine());
        produce(&e, b"a");
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        s.process(&e, &frame(FrameType::Sub, b"workers"), &mut out)
            .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        let d = decode_deliver(&frames[0].1).unwrap();
        assert_eq!(d.offset, 0);
        let ack = AckBody {
            offset: d.offset,
            generation: d.generation,
            op: AckOp::Ack,
            delay_ms: 0,
        };
        let mut body = Vec::new();
        encode_ack(&ack, &mut body);
        out.clear();
        s.process(&e, &frame(FrameType::Ack, &body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out),
            (FrameType::AckStatus, vec![1]),
            "committed"
        );
        // The subscribed group committed past 0; the default group is untouched.
        assert_eq!(e.engine_mut().committed_offset_in("workers").get(), 1);
        assert_eq!(e.engine_mut().committed_offset().get(), 0);
    }

    #[test]
    fn unsubscribe_reverts_to_the_default_group() {
        let e = DirectEngine::new(engine());
        produce(&e, b"a");
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // Consume the message in a named group (lease, no ack).
        s.process(&e, &frame(FrameType::Sub, b"temp"), &mut out)
            .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_payloads(&out), vec![b"a".to_vec()]);
        // Unsubscribe: back to the default group, which has consumed nothing.
        out.clear();
        s.process(&e, &frame(FrameType::Unsub, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"a".to_vec()],
            "the default group sees offset 0 fresh"
        );
    }

    #[test]
    fn a_non_utf8_subscription_name_is_rejected() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Sub, &[0xff, 0xfe]), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    #[test]
    fn flow_with_nothing_available_replies_ok_zero() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &3u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0, FrameType::FlowEnd);
        assert_eq!(frames[0].1, 0u32.to_le_bytes());
    }

    #[test]
    fn flow_before_connect_is_rejected() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    /// A CoDel-enabled engine over a shared `ManualClock` the test drives, so the controlled-delay
    /// sojourn is deterministic (#68). Everything else is the default `engine()` shape.
    fn codel_engine(clock: Arc<ManualClock>) -> Engine<InMemoryFs, Arc<ManualClock>> {
        Engine::open(
            InMemoryFs::new(),
            clock,
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight: 10,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // CoDel ON (5 ms target / 100 ms interval); the rest inert.
                codel_target_ms: 5,
                codel_interval_ms: 100,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    fn connect_and_pub<C: Clock + Clone + 'static, E: crate::actor::EngineAccess<InMemoryFs, C>>(
        s: &mut Session,
        e: &E,
        out: &mut Vec<u8>,
    ) {
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"p",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(e, &frame(FrameType::Pub, &pub_body), out)
            .unwrap();
    }

    /// Sends a FIRE-AND-FORGET pub (the QoS-0 flag set) against any mock engine and returns the
    /// raw reply bytes, for the per-disposition no-frame contract tests (#11).
    fn connect_and_pub_faf<
        C: Clock + Clone + 'static,
        E: crate::actor::EngineAccess<InMemoryFs, C>,
    >(
        s: &mut Session,
        e: &E,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: true,
                payload: b"qos0",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        out
    }

    #[test]
    fn distributed_tracing_links_a_produce_span_to_the_matching_consume_span_end_to_end() {
        for connect in [Vec::new(), batch_connect_body(false, true)] {
            for request in [
                frame(FrameType::Flow, &1u32.to_le_bytes()),
                fetch_frame(1, 0, 0, false),
            ] {
                assert_spans_are_linked(&connect, &request);
            }
        }
    }

    fn assert_spans_are_linked(connect: &[u8], request: &[u8]) {
        // The #770 END-TO-END proof: a produce carrying a W3C `traceparent` in its headers, driven
        // THROUGH the session's produce path, emits a PRODUCER span parented to the inbound span id
        // onto the SAME bounded queue the OTLP exporter drains; the matching deliver emits a
        // CONSUMER span carrying a SpanLink back to that producing span. This exercises the real
        // emission sites, not the data model in isolation.
        use crate::obs::{BoundedSpanQueue, SpanKindTag, SpanSink};
        use ironbus_core::trace_context::TraceParent;

        // The known W3C context the "client" stamps into the produce headers (the W3C example vector).
        let traceparent: &[u8] =
            b"traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let expected = TraceParent::from_headers(traceparent).expect("the sample context parses");

        // An engine wired to a REAL span sink at full sampling, so emission actually lands on the queue.
        let queue = Arc::new(BoundedSpanQueue::with_capacity(64));
        let e = DirectEngine::new(engine()).with_span_sink(SpanSink::new(Arc::clone(&queue), 1.0));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, connect), &mut out)
            .unwrap();

        // PRODUCE through the session carrying the traceparent in the headers.
        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: traceparent,
                dedup: None,
                fire_and_forget: false,
                payload: b"p",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();

        // CONSUME: the record is delivered, emitting the Consumer span.
        out.clear();
        s.process(&e, request, &mut out).unwrap();
        assert!(
            !delivered_tokens(&out).is_empty(),
            "the produced record was delivered"
        );
        // ROUND-TRIP (#770 acceptance 2): the traceparent read back off the DURABLE record's stored
        // headers is byte-identical to what the client sent in.
        let frames = decode_all(&out);
        let deliver = frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::Deliver)
            .expect("a Deliver frame");
        let delivered =
            ironbus_proto::message::decode_deliver(&deliver.1).expect("a valid Deliver body");
        assert_eq!(
            delivered.headers, traceparent,
            "the traceparent round-trips byte-identically off the durable record"
        );

        // Drain the queue the exporter would drain, and inspect the emitted spans.
        let spans = queue.drain();
        let producer = spans
            .iter()
            .find(|r| r.ctx.kind == SpanKindTag::Producer)
            .expect("a Producer span was emitted for the produce");
        assert_eq!(
            producer.ctx.trace_id, expected.trace_id,
            "the produce span continues the client's trace"
        );
        assert_eq!(
            producer.ctx.parent_span_id, expected.parent_id,
            "the produce span parents on the inbound span id (not a root)"
        );

        let consumer = spans
            .iter()
            .find(|r| r.ctx.kind == SpanKindTag::Consumer)
            .expect("a Consumer span was emitted for the deliver");
        assert_eq!(
            consumer.ctx.link_count, 1,
            "the consume span links to exactly the producing span"
        );
        assert_eq!(
            consumer.ctx.links[0].trace_id, expected.trace_id,
            "the link is in the producer's trace"
        );
        assert_eq!(
            consumer.ctx.links[0].span_id, expected.parent_id,
            "the link targets the producing span id (producer -> consumer correlation)"
        );
    }

    #[test]
    fn a_malformed_produce_traceparent_is_absent_and_the_produce_still_succeeds() {
        // A malformed `traceparent` in the produce headers is treated as ABSENT: the produce is NOT
        // rejected (it is durably produced and delivered), and its Producer span is a ROOT (no parent),
        // never an error. This is the defensive-parse contract on the live produce path.
        use crate::obs::{BoundedSpanQueue, SpanKindTag, SpanSink};

        let queue = Arc::new(BoundedSpanQueue::with_capacity(16));
        let e = DirectEngine::new(engine()).with_span_sink(SpanSink::new(Arc::clone(&queue), 1.0));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();

        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"traceparent: not-a-valid-w3c-value",
                dedup: None,
                fire_and_forget: false,
                payload: b"p",
            },
            &mut pub_body,
        )
        .unwrap();
        // The produce SUCCEEDS (process returns Ok, the connection stays open) despite the bad context.
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .expect("a malformed traceparent must not reject the produce");

        // The record is durably produced: a Flow delivers it.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            !delivered_tokens(&out).is_empty(),
            "the produce still committed and delivered despite the malformed traceparent"
        );

        // The Producer span is a ROOT: the malformed context was dropped (absent), not adopted.
        let spans = queue.drain();
        let producer = spans
            .iter()
            .find(|r| r.ctx.kind == SpanKindTag::Producer)
            .expect("a Producer span was still emitted");
        assert_eq!(
            producer.ctx.parent_span_id, [0u8; 8],
            "a malformed traceparent yields a root producer span (no parent)"
        );
        assert_eq!(
            producer.ctx.trace_id, [0u8; 16],
            "a malformed traceparent yields a root trace (derived from the span id)"
        );
    }

    /// A mock whose produce path always reports the durable-log byte cap (drop-new) shed.
    struct AtCapacityEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for AtCapacityEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            Ok(ProduceOutcome::AtCapacity)
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
    }

    /// A mock whose produce path always fences (a stale producer epoch, #33).
    struct FencedEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for FencedEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            Ok(ProduceOutcome::Fenced)
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
    }

    #[test]
    fn a_fire_and_forget_pub_sends_no_frame_on_every_non_appended_disposition() {
        // THE QoS-0 NO-FRAME CONTRACT (#11, the review blocker): a fire-and-forget producer never
        // reads a reply, so ANY frame on ANY disposition (a CoDel shed, the byte-cap shed, the
        // fsync-headroom shed, a dedup fence) would permanently desync its reply stream. Each mock
        // forces one disposition; all must produce ZERO reply bytes while the session stays open.
        let mut s = Session::new();
        let out = connect_and_pub_faf(&mut s, &ShedEngine);
        assert!(
            out.is_empty(),
            "CoDel shed sent a frame to a QoS-0 pub: {out:?}"
        );

        let mut s = Session::new();
        let out = connect_and_pub_faf(&mut s, &HeadroomShedEngine);
        assert!(
            out.is_empty(),
            "headroom shed sent a frame to a QoS-0 pub: {out:?}"
        );

        let mut s = Session::new();
        let out = connect_and_pub_faf(&mut s, &AtCapacityEngine);
        assert!(
            out.is_empty(),
            "at-capacity sent a frame to a QoS-0 pub: {out:?}"
        );

        let mut s = Session::new();
        let out = connect_and_pub_faf(&mut s, &FencedEngine);
        assert!(
            out.is_empty(),
            "a fence sent a frame to a QoS-0 pub: {out:?}"
        );
    }

    /// A mock whose produce path always reports a dedup HIT (`AppendedDuplicate`), with a cluster ack
    /// gate present that PARKS the ack (the original offset is below quorum). For #917.
    struct DedupParkingEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for DedupParkingEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            Ok(ProduceOutcome::AppendedDuplicate(Offset::new(5)))
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
        fn has_client_ack_gate(&self) -> bool {
            true
        }
        fn client_ack_disposition(
            &self,
            _member: MemberId,
            _offset: u64,
            _reply_bytes: Vec<u8>,
        ) -> Option<crate::cluster::dataplane::AckDisposition> {
            Some(crate::cluster::dataplane::AckDisposition::Parked)
        }
    }

    /// Same dedup hit, but the gate RELEASES the duplicate-ack now (the original is already
    /// quorum-committed): the `PubAckDuplicate` is written, byte-identical to the immediate path (#917).
    struct DedupReleasingEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for DedupReleasingEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            Ok(ProduceOutcome::AppendedDuplicate(Offset::new(5)))
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
        fn has_client_ack_gate(&self) -> bool {
            true
        }
        fn client_ack_disposition(
            &self,
            _member: MemberId,
            _offset: u64,
            reply_bytes: Vec<u8>,
        ) -> Option<crate::cluster::dataplane::AckDisposition> {
            Some(crate::cluster::dataplane::AckDisposition::WriteNow(
                reply_bytes,
            ))
        }
    }

    #[test]
    fn a_dedup_hit_c2_fsync_produce_routes_through_the_quorum_gate() {
        // #917: a dedup-hit (AppendedDuplicate) on a clustered C2-fsync serve must clear the SAME quorum
        // gate as a fresh Appended. Below quorum the duplicate-ack is WITHHELD (no immediate
        // PubAckDuplicate for a record durable only on the leader); at quorum it is written.
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &DedupParkingEngine,
            &frame(FrameType::Connect, b""),
            &mut out,
        )
        .unwrap();
        out.clear();
        connect_and_pub(&mut s, &DedupParkingEngine, &mut out);
        assert!(
            out.is_empty(),
            "a dedup hit below quorum must withhold the PubAckDuplicate: {out:?}"
        );

        // When the gate releases (the original IS quorum-committed), the PubAckDuplicate IS written.
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &DedupReleasingEngine,
            &frame(FrameType::Connect, b""),
            &mut out,
        )
        .unwrap();
        out.clear();
        connect_and_pub(&mut s, &DedupReleasingEngine, &mut out);
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAckDuplicate,
            "a dedup hit at quorum writes the duplicate-ack"
        );

        // A FIRE-AND-FORGET produce that dedup-hits sends NO frame (the QoS-0 no-frame contract), even
        // with a cluster gate present: the actor returns `AppendedDuplicate` regardless of the flag, so
        // a QoS-0 duplicate must never be quorum-gated or written (it would desync the reply stream).
        let mut s = Session::new();
        let out = connect_and_pub_faf(&mut s, &DedupParkingEngine);
        assert!(
            out.is_empty(),
            "a fire-and-forget dedup hit must send no frame: {out:?}"
        );
    }

    /// A mock whose fresh produce clears the actor (`Appended`) but whose cluster ack gate REJECTS the
    /// quorum-commit (the parked-ack backlog is at its cap under an unsatisfiable ISR): the reply site
    /// must emit the RETRYABLE `ERR_NOT_ENOUGH_ISR`-coded Err, not a `PubAck`. For #965.
    struct IsrRejectingEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for IsrRejectingEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            Ok(ProduceOutcome::Appended(Offset::new(7)))
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
        fn has_client_ack_gate(&self) -> bool {
            true
        }
        fn client_ack_disposition(
            &self,
            _member: MemberId,
            _offset: u64,
            _reply_bytes: Vec<u8>,
        ) -> Option<crate::cluster::dataplane::AckDisposition> {
            Some(crate::cluster::dataplane::AckDisposition::Rejected)
        }
    }

    #[test]
    fn an_isr_rejected_produce_carries_the_stable_retryable_code() {
        // #965: the ISR-rejected quorum-commit (`AckDisposition::Rejected`) is a genuinely RETRYABLE
        // condition. It must reply with an Err carrying the STABLE `ERR_NOT_ENOUGH_ISR` code in front of
        // the human message, so a client branches on the code (retry) instead of substring-matching prose
        // — never a PubAck (the record is durable only on the leader, so acking it would be a lie).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &IsrRejectingEngine,
            &frame(FrameType::Connect, b""),
            &mut out,
        )
        .unwrap();
        out.clear();
        connect_and_pub(&mut s, &IsrRejectingEngine, &mut out);

        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "an ISR reject must be an Err, not a PubAck"
        );
        let decoded = ironbus_proto::err::decode_err_body(&body);
        assert_eq!(
            decoded.code,
            Some(ironbus_proto::err::ServerErrorCode::NotEnoughIsr),
            "the ISR reject must carry the stable retryable code",
        );
        assert_eq!(
            decoded.message, "not enough in-sync replicas to quorum-commit; retry",
            "the human message is preserved verbatim",
        );
    }

    #[test]
    fn the_half_open_slot_is_released_when_the_connect_handshake_resolves() {
        use crate::preauth::{PreAuthConfig, PreAuthGuard};
        // #880: a well-formed Connect must release the half-open (#633) slot when the handshake
        // resolves, so `--max-preauth-connections` measures connections still mid-handshake, NOT
        // authenticated long-lived ones. With a cap of 1, an authed connection that kept its slot would
        // block every later accept — a self-inflicted availability outage.
        let cfg = PreAuthConfig {
            per_ip_rate_per_sec: 0,
            per_ip_burst: 0,
            half_open_cap: 1,
            lockout_threshold: 0,
            lockout_window_ms: 0,
            lockout_cooldown_ms: 0,
        };
        let connz = Arc::new(crate::connz::ConnectionMetrics::new());
        let guard = Arc::new(PreAuthGuard::new(
            cfg,
            Arc::new(ManualClock::new()) as Arc<dyn Clock>,
            connz,
        ));
        let slot = guard.on_accept("1.2.3.4".parse().unwrap()).unwrap();
        assert_eq!(
            guard.half_open_count(),
            1,
            "the accept reserved the half-open slot"
        );
        // The cap of 1 is full while the first connection is mid-handshake: a second accept is refused.
        assert!(guard.on_accept("5.6.7.8".parse().unwrap()).is_err());

        // The connection sends a well-formed Connect: the handshake resolves and the slot is released.
        let mut s = Session::new().with_half_open_slot(slot);
        let mut out = Vec::new();
        s.process(&AtCapacityEngine, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        assert_eq!(
            guard.half_open_count(),
            0,
            "the slot was released when the Connect handshake resolved (#880)"
        );

        // The cap is free again: a new accept succeeds even though the first connection is still open
        // and authenticated. Pre-fix the slot stayed held for the whole connection and this failed.
        assert!(guard.on_accept("5.6.7.8".parse().unwrap()).is_ok());
    }

    #[test]
    fn the_half_open_slot_releases_after_the_auth_verdict_on_both_success_and_failure() {
        use crate::preauth::{PreAuthConfig, PreAuthGuard};
        // #880 (post-verdict release): on an AUTH-REQUIRED broker the half-open slot is dropped only
        // AFTER the auth verdict (so the #633 cap stays the global backstop on concurrent unauthenticated
        // Argon2id verifies). It is released on BOTH a FAILED Connect (through the auth-failure branch)
        // and a successful one — but never before the verify runs.
        let cfg = PreAuthConfig {
            per_ip_rate_per_sec: 0,
            per_ip_burst: 0,
            half_open_cap: 4,
            lockout_threshold: 0,
            lockout_window_ms: 0,
            lockout_cooldown_ms: 0,
        };
        let connz = Arc::new(crate::connz::ConnectionMetrics::new());
        let guard = Arc::new(PreAuthGuard::new(
            cfg,
            Arc::new(ManualClock::new()) as Arc<dyn Clock>,
            connz,
        ));
        let e = DirectEngine::new(engine());
        let token = b"a-secret-token-of-32-bytes-len!!";

        // A FAILED auth (no credential on an auth-required broker) still releases the slot — through the
        // auth-failure branch, AFTER the verify.
        let slot_fail = guard.on_accept("1.1.1.1".parse().unwrap()).unwrap();
        assert_eq!(guard.half_open_count(), 1);
        let mut s = Session::with_member_id_and_auth(
            MemberId::new(0),
            bearer_auth(token, &[Scope::Publish]),
            None,
        )
        .with_half_open_slot(slot_fail);
        let mut out = Vec::new();
        assert!(matches!(
            s.process(&e, &frame(FrameType::Connect, b""), &mut out)
                .unwrap_err(),
            SessionError::AuthViolation
        ));
        assert_eq!(
            guard.half_open_count(),
            0,
            "a failed auth releases the slot (in the auth-failure branch, after the verify)"
        );

        // A SUCCESSFUL auth releases the slot too.
        let slot_ok = guard.on_accept("2.2.2.2".parse().unwrap()).unwrap();
        assert_eq!(guard.half_open_count(), 1);
        let mut s2 = Session::with_member_id_and_auth(
            MemberId::new(1),
            bearer_auth(token, &[Scope::Publish]),
            None,
        )
        .with_half_open_slot(slot_ok);
        let mut out2 = Vec::new();
        s2.process(&e, &connect_with_bearer(token), &mut out2)
            .unwrap();
        assert!(s2.authenticated);
        assert_eq!(
            guard.half_open_count(),
            0,
            "a successful auth releases the slot"
        );
    }

    #[test]
    fn a_codel_enabled_session_still_pub_acks_under_normal_load() {
        // The safe-default-when-on property at the session layer: a CoDel-enabled broker under normal
        // admission latency (a zero sojourn, the direct path's enqueue == dequeue) still PubAcks every
        // produce. CoDel never false-sheds a healthy producer.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(codel_engine(Arc::clone(&clock)));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        for _ in 0..50 {
            out.clear();
            connect_and_pub(&mut s, &e, &mut out);
            assert_eq!(
                one_response(&out).0,
                FrameType::PubAck,
                "a healthy produce is acked"
            );
        }
    }

    /// A mock [`EngineAccess`] that ALWAYS returns a given [`ProduceOutcome`] for a produce (and
    /// records nothing else), so the session's outcome-to-wire mapping can be tested in isolation. It
    /// proves the `ProduceOutcome::Shed` mapping surfaces the typed "shed under load" `Err`. The
    /// `with`/`now_monotonic_nanos` paths are unused by a produce-only test, so they return inert
    /// values.
    struct ShedEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for ShedEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            // The engine decided to SHED this NEW produce under load (#68): the reply is a typed,
            // self-announcing signal, and NOTHING was appended (the mock has no log to advance), so
            // the no-data-loss property holds by construction.
            Ok(ProduceOutcome::Shed)
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            // The default caps, read locally (this mock has no engine to query): the #292 handshake
            // negotiation uses these without an actor round-trip, so a produce-only test is unaffected.
            (64, 0)
        }
    }

    #[test]
    fn a_codel_shed_surfaces_the_typed_shed_under_load_err_over_the_session() {
        // The wire-facing #68 property: a `ProduceOutcome::Shed` (the CoDel load-shed) maps to a
        // typed, self-announcing "shed under load" `Err` frame, NOT a silent drop and NOT a generic
        // failure, so a producer can distinguish a latency-load shed and back off. The connection
        // stays open (the session keeps processing).
        let e = ShedEngine;
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        connect_and_pub(&mut s, &e, &mut out);
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "a CoDel shed is a typed Err, not a silent drop"
        );
        assert_eq!(
            body, b"shed under load",
            "the shed Err is self-announcing and distinct from `at capacity` and a generic failure"
        );
        // The session keeps going (the shed did not end the connection): a follow-up frame is still
        // processed (here a Ping -> Pong).
        out.clear();
        s.process(&e, &frame(FrameType::Ping, b""), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Pong,
            "the connection stays open after a shed"
        );
    }

    /// A mock [`EngineAccess`] that ALWAYS returns [`ProduceOutcome::WalHeadroomShed`] for a produce
    /// (#378), so the session's outcome-to-wire mapping for the fsync-headroom shed is tested in
    /// isolation: it must surface the typed, distinct `wal fsync headroom exhausted` `Err`. The
    /// `with`/`now_monotonic_nanos` paths are unused by a produce-only test.
    struct HeadroomShedEngine;
    impl crate::actor::EngineAccess<InMemoryFs, ManualClock> for HeadroomShedEngine {
        fn produce(
            &self,
            _append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            // The engine shed this NEW produce because the un-fsynced backlog hit the headroom and a
            // drain could not free it (#378). Nothing was appended (the mock has no log), so the
            // no-data-loss property holds by construction.
            Ok(ProduceOutcome::WalHeadroomShed)
        }
        fn with<R, J>(&self, _job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(crate::actor::ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
    }

    #[test]
    fn an_fsync_headroom_shed_surfaces_the_typed_distinct_err_over_the_session() {
        // The wire-facing #378 property: a `ProduceOutcome::WalHeadroomShed` maps to a typed,
        // self-announcing `wal fsync headroom exhausted` `Err`, DISTINCT from the CoDel "shed under
        // load" and the byte-cap "at capacity", so a producer can tell which control fired and back
        // off. The connection stays open (the session keeps processing).
        let e = HeadroomShedEngine;
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        connect_and_pub(&mut s, &e, &mut out);
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "an fsync-headroom shed is a typed Err, not a silent drop"
        );
        assert_eq!(
            body, b"wal fsync headroom exhausted",
            "the headroom shed Err is self-announcing and distinct from `shed under load` and `at capacity`"
        );
        // The session keeps going (the shed did not end the connection).
        out.clear();
        s.process(&e, &frame(FrameType::Ping, b""), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Pong,
            "the connection stays open after an fsync-headroom shed"
        );
    }

    #[test]
    fn end_to_end_produce_fetch_ack_over_the_session() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // Produce via the session (PUB).
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"round-trip",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        out.clear();
        // Fetch it.
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        let delivered = decode_deliver(&frames[0].1).unwrap();
        assert_eq!(delivered.payload, b"round-trip");
        // Ack it with the delivered token; the cursor commits.
        let mut ack_body = Vec::new();
        encode_ack(
            &AckBody {
                op: AckOp::Ack,
                offset: delivered.offset,
                generation: delivered.generation,
                delay_ms: 0,
            },
            &mut ack_body,
        );
        out.clear();
        s.process(&e, &frame(FrameType::Ack, &ack_body), &mut out)
            .unwrap();
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
    }

    /// Encodes a PUB body carrying an opt-in dedup block (#33), for the wire dedup tests.
    fn dedup_pub_body(producer_id: &[u8], epoch: u64, msg_id: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: Some(PubDedup {
                    producer_id,
                    epoch,
                    msg_id,
                    seq: None,
                }),
                fire_and_forget: false,
                payload,
            },
            &mut body,
        )
        .unwrap();
        body
    }

    /// Encodes a PUB body carrying an opt-in idempotent SEQUENCE block (V2-M8), for the wire
    /// sequenced-idempotence tests.
    fn seq_pub_body(producer_id: &[u8], epoch: u64, seq: u64, payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: Some(PubDedup {
                    producer_id,
                    epoch,
                    msg_id: b"",
                    seq: Some(seq),
                }),
                fire_and_forget: false,
                payload,
            },
            &mut body,
        )
        .unwrap();
        body
    }

    #[test]
    fn a_sequenced_retry_over_the_wire_replies_pub_ack_duplicate_and_an_out_of_order_replies_err() {
        // V2-M8 wire properties: a fresh sequenced produce replies PubAck; a RETRY of the same
        // (producer, epoch, seq) replies PubAckDuplicate (tag 20) with the ORIGINAL offset and adds
        // NO record; a GAP (out-of-order seq) replies Err and adds no record.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        // Fresh seq 0: PubAck(0).
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"p", 1, 0, b"v0")),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::PubAck);
        assert_eq!(body, 0u64.to_le_bytes());
        out.clear();
        // A RETRY of seq 0: PubAckDuplicate(0), no second record.
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"p", 1, 0, b"v0-retry")),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::PubAckDuplicate,
            "a sequenced retry uses the tag 20 duplicate frame"
        );
        assert_eq!(body, 0u64.to_le_bytes(), "the original offset");
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the sequenced retry appended nothing"
        );
        out.clear();
        // A GAP (seq 2, expected 1): Err, no record.
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"p", 1, 2, b"skip")),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "an out-of-order sequence is rejected with an Err"
        );
        let code = ironbus_proto::err::ServerErrorCode::OutOfOrderSequence;
        assert_eq!(err_code(&out), Some(code));
        // The producer learns which one is missing.
        assert!(body.ends_with(b"the next one is 1"));
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the out-of-order produce appended nothing"
        );
        assert_eq!(e.engine_mut().producer_out_of_order(), 1);
    }

    #[test]
    fn a_sequenced_zombie_epoch_over_the_wire_is_fenced_while_the_new_epoch_writes() {
        // V2-M8: a restarted producer's higher epoch supersedes; a zombie at the stale epoch is
        // fenced (Err) and appends nothing, while the new epoch keeps writing.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"p", 5, 0, b"e5")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        // The new session (epoch 6) supersedes.
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"p", 6, 0, b"e6")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        // A zombie at the OLD epoch 5 is fenced.
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"p", 5, 1, b"zombie")),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a stale-epoch zombie is fenced with an Err"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            2,
            "the fenced zombie appended nothing"
        );
    }

    #[test]
    fn a_sequenced_publish_with_an_empty_producer_id_is_rejected_at_the_wire_boundary() {
        // V2-M8 fail-closed gate: a `seq` requires a non-empty producer_id (the durable high-water is
        // keyed by it), else a typed Err and no record (the connection stays open).
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::Pub, &seq_pub_body(b"", 0, 0, b"v")),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a sequenced publish with an empty producer_id is rejected"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            0,
            "the rejected sequenced publish appended nothing"
        );
    }

    #[test]
    fn a_duplicate_msg_id_over_the_wire_replies_pub_ack_duplicate_with_the_original_offset() {
        // The headline #33 wire property: a fresh dedup produce replies PubAck(0); the same
        // (producer, msg_id) replies the NEW PubAckDuplicate frame (tag 20) carrying the ORIGINAL
        // offset, and the durable log gains NO second record.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        // Fresh produce: PubAck with offset 0.
        s.process(
            &e,
            &frame(FrameType::Pub, &dedup_pub_body(b"p1", 1, b"idem", b"v1")),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::PubAck);
        assert_eq!(body, 0u64.to_le_bytes());
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "one record durable"
        );
        out.clear();
        // The SAME msg_id again (different payload): a PubAckDuplicate (tag 20) with the ORIGINAL
        // offset 0, and NO second record appended.
        s.process(
            &e,
            &frame(
                FrameType::Pub,
                &dedup_pub_body(b"p1", 1, b"idem", b"v2-ignored"),
            ),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::PubAckDuplicate,
            "a dedup hit uses the new tag 20 frame"
        );
        assert_eq!(
            body,
            0u64.to_le_bytes(),
            "the duplicate carries the ORIGINAL offset"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the durable head did NOT advance on the dedup hit"
        );
        assert_eq!(e.engine_mut().dedup_hits(), 1);
    }

    #[test]
    fn a_no_msg_id_produce_over_the_wire_is_unchanged_and_never_dedups() {
        // Two identical no-msg-id produces both PubAck with DISTINCT offsets (today's behavior); the
        // dedup hit counter never moves.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        for expected in [0u64, 1] {
            out.clear();
            let mut body = Vec::new();
            encode_pub(
                &PubBody {
                    flags: 0,
                    timestamp_ms: 0,
                    key: b"",
                    headers: b"",
                    dedup: None,
                    fire_and_forget: false,
                    payload: b"same",
                },
                &mut body,
            )
            .unwrap();
            s.process(&e, &frame(FrameType::Pub, &body), &mut out)
                .unwrap();
            let (ty, ack) = one_response(&out);
            assert_eq!(ty, FrameType::PubAck);
            assert_eq!(
                ack,
                expected.to_le_bytes(),
                "each no-dedup produce gets a fresh offset"
            );
        }
        assert_eq!(e.engine_mut().flushed_offset().get(), 2, "both appended");
        assert_eq!(e.engine_mut().dedup_hits(), 0, "no msg_id, no dedup");
    }

    #[test]
    fn a_stale_epoch_produce_over_the_wire_is_fenced_with_an_err() {
        // Epoch fencing over the wire: epoch 5 establishes the producer; a produce at the older epoch
        // 4 replies Err (fenced) and appends nothing.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::Pub, &dedup_pub_body(b"p1", 5, b"m1", b"a")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        s.process(
            &e,
            &frame(FrameType::Pub, &dedup_pub_body(b"p1", 4, b"m2", b"b")),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a stale epoch is fenced with an Err"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the fenced produce appended nothing"
        );
    }

    #[test]
    fn an_oversized_producer_id_is_rejected_at_the_wire_boundary() {
        // The #33 memory-exhaustion length cap: a producer_id over MAX_PRODUCER_ID_LEN is rejected
        // with a typed Err (the connection stays open) and appends nothing, so a hostile 64 KiB id
        // never reaches the dedup map as a key. A producer_id exactly at the cap is accepted.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        let too_long = vec![b'p'; MAX_PRODUCER_ID_LEN + 1];
        s.process(
            &e,
            &frame(FrameType::Pub, &dedup_pub_body(&too_long, 1, b"m", b"v")),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "an oversized producer_id is a typed rejection"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            0,
            "the rejected produce appended nothing"
        );
        out.clear();
        // A producer_id exactly at the cap is fine (the boundary is inclusive).
        let at_cap = vec![b'p'; MAX_PRODUCER_ID_LEN];
        s.process(
            &e,
            &frame(FrameType::Pub, &dedup_pub_body(&at_cap, 1, b"m", b"v")),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAck,
            "at-cap is accepted"
        );
    }

    #[test]
    fn an_oversized_msg_id_is_rejected_at_the_wire_boundary() {
        // The msg_id length cap mirror of the producer_id cap: an oversized msg_id is a typed
        // rejection and appends nothing.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        let too_long = vec![b'm'; MAX_MSG_ID_LEN + 1];
        s.process(
            &e,
            &frame(FrameType::Pub, &dedup_pub_body(b"p1", 1, &too_long, b"v")),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "an oversized msg_id is a typed rejection"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            0,
            "the rejected produce appended nothing"
        );
    }

    #[test]
    fn ping_is_answered_with_pong() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let input = frame(FrameType::Ping, b"");
        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(progress.consumed, input.len());
        assert_eq!(one_response(&out).0, FrameType::Pong);
    }

    #[test]
    fn connect_is_answered_with_info() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
    }

    #[test]
    fn pub_after_connect_appends_and_replies_ok_with_the_offset() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let mut input = frame(FrameType::Connect, b"");
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 5,
                key: b"k",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"hello",
            },
            &mut pub_body,
        )
        .unwrap();
        input.extend_from_slice(&frame(FrameType::Pub, &pub_body));

        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(progress.consumed, input.len());
        // Two responses: Info, then PubAck with offset 0.
        let info = decode_frame(&out).unwrap();
        let FrameDecode::Frame { consumed: c0, .. } = info else {
            panic!("info incomplete");
        };
        let (ty, body) = one_response(&out[c0..]);
        assert_eq!(ty, FrameType::PubAck);
        assert_eq!(body, 0u64.to_le_bytes());
        // The message is durable in the engine and deliverable.
        let polled = e.engine_mut().poll(0).unwrap();
        match polled {
            Poll::Message(d) => assert_eq!(d.record.payload.as_ref(), b"hello"),
            other => panic!("expected the produced message, got {other:?}"),
        }
    }

    /// Encodes and sends one `Pub` over the session and returns the single response frame,
    /// asserting `process` did NOT end the session (a non-fatal reply keeps the connection
    /// open).
    fn pub_reply<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        payload: &[u8],
    ) -> (FrameType, Vec<u8>) {
        let mut body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Pub, &body), &mut out)
            .expect("a non-fatal pub never ends the session");
        let replies = decode_all(&out);
        assert_eq!(replies.len(), 1, "exactly one reply frame");
        replies[0].clone()
    }

    #[test]
    fn an_over_cap_pub_replies_at_capacity_and_keeps_the_connection_open() {
        // Cap the broker at one record's worth of durable bytes, so the SECOND wire produce is
        // shed. The reply is a distinct "at capacity" Err frame (not "produce failed"), the
        // session stays open, and a later op still works, the producer can keep going. This is
        // the wire contract a producer relies on to tell a deliberate shed from a transient
        // failure or a connection-ending fatal error.
        let payload = b"capacity";
        // Measure one record's framed durable bytes on a throwaway engine.
        let one = {
            let probe = DirectEngine::new(engine());
            produce(&probe, payload);
            let bytes = probe.engine_mut().durable_record_bytes();
            bytes
        };
        let e = DirectEngine::new(
            Engine::open(
                InMemoryFs::new(),
                ManualClock::new(),
                EngineConfig {
                    min_splice_bytes: 0,
                    consume_longpoll_ms: 0,
                    storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                    compression: ironbus_core::compress::Codec::None,
                    log: LogConfig::default().with_max_total_bytes(one),
                    lease: LeaseConfig {
                        visibility_nanos: 30,
                        hard_cap_nanos: 100,
                    },
                    delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                    max_in_flight: 10,
                    consumer_credit: 64,
                    consumer_credit_bytes: 0,
                    checkpoint_interval: 1024,
                    max_acked_ahead_runs: 1024,
                    max_retained_bytes: 0,
                    max_age_ms: 0,
                    max_messages: 0,
                    max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                    // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                    max_streams: 0,
                    max_open_streams: 0,
                    max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                    group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                    ram_ceiling_bytes: 0,
                    disk_full_policy: DiskFullPolicy::DropNew,
                    dedup: ironbus_core::dedup::DedupConfig::default(),
                    durability_level: crate::engine::DurabilityLevel::Sync,
                    flush_interval_ms: 0,
                    flush_max_bytes: 0,
                    // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                    // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                    codel_target_ms: 0,
                    codel_interval_ms: 0,
                    retry_budget_ratio_per_million: 0,
                    retry_budget_window_ms: 0,
                    fire_and_forget_msg_rate: 0,
                    fire_and_forget_byte_rate: 0,
                    fire_and_forget_refill_ms: 0,
                    egress_limit: 0,
                    wal_fsync_headroom_bytes: 0,
                    sync_max_dirty_bytes: 0,
                    // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                    // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                    default_message_ttl_ms: 0,
                    max_delay_ms: 0,
                    dead_letter_exchange: None,
                    dead_letter_expired: false,
                },
            )
            .unwrap(),
        );
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();

        // The first produce fits: a PubAck with offset 0.
        let (ty, body) = pub_reply(&mut s, &e, payload);
        assert_eq!(ty, FrameType::PubAck);
        assert_eq!(body, 0u64.to_le_bytes());

        // The second is over the cap: a distinct Err frame marking the capacity shed, NOT the
        // generic "produce failed". The session did NOT end (pub_reply asserts process is Ok).
        let (ty, body) = pub_reply(&mut s, &e, payload);
        assert_eq!(ty, FrameType::Err);
        // #883: the shed now carries the STABLE `ERR_AT_CAPACITY` code in front of the human message,
        // so a client branches on the code instead of substring-matching "at capacity". The message is
        // preserved verbatim.
        let decoded = ironbus_proto::err::decode_err_body(&body);
        assert_eq!(
            decoded.code,
            Some(ironbus_proto::err::ServerErrorCode::AtCapacity)
        );
        assert_eq!(decoded.message, "at capacity");
        assert_ne!(
            body, b"produce failed",
            "a shed must be distinguishable from a transient failure"
        );

        // The connection is still usable: a follow-up Ping is answered (the session never
        // closed), and another over-cap produce is still a shed, not a fatal error.
        out.clear();
        s.process(&e, &frame(FrameType::Ping, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Pong);
        let (ty, body) = pub_reply(&mut s, &e, payload);
        assert_eq!(ty, FrameType::Err);
        // #883: the shed now carries the STABLE `ERR_AT_CAPACITY` code in front of the human message,
        // so a client branches on the code instead of substring-matching "at capacity". The message is
        // preserved verbatim.
        let decoded = ironbus_proto::err::decode_err_body(&body);
        assert_eq!(
            decoded.code,
            Some(ironbus_proto::err::ServerErrorCode::AtCapacity)
        );
        assert_eq!(decoded.message, "at capacity");
        // The shed counter reflects both rejections; the one success was counted once.
        assert_eq!(e.engine_mut().counters().produce_rejected, 2);
        assert_eq!(e.engine_mut().counters().produced, 1);
    }

    #[test]
    fn pub_before_connect_is_rejected() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"x",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    #[test]
    fn ack_commits_a_delivered_message() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        produce(&e, b"m");
        // Deliver THROUGH the session (Flow) so it owns the lease, then ack it.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let toks = delivered_tokens(&out);
        assert_eq!(toks.len(), 1);
        let (offset, generation) = toks[0];
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, offset, generation),
            vec![1u8],
            "status 1 = committed"
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
    }

    #[test]
    fn a_wire_pub_with_a_delay_request_is_invisible_until_due_then_delivers() {
        // #555 over the WIRE: a Pub whose headers carry the `DLY1` delay request rides the session's
        // off-actor precomputed-body-checksum path (#830), so this pins the resolution seam's
        // checksum discipline end to end — the broker PATCHES the headers to the resolved `DUE1`
        // instant, DROPS the now-stale precomputed checksum, and the stored record still reads back
        // checksum-clean (a wrong stored checksum would fail this read). Delivery-wise: Flow before
        // the due instant delivers nothing; at the instant it delivers, attempt 1.
        let clock = Arc::new(ManualClock::at_unix_millis(0));
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // Publish with a 500 ms delay request in the headers blob (the producer surface).
        let headers = ironbus_core::delay::encode_delay_headers(
            ironbus_core::delay::Delay::from_millis(500),
            b"user-headers",
        );
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                // A wildly skewed producer wall clock: MUST NOT shift visibility (broker-anchored).
                timestamp_ms: u64::MAX,
                key: b"",
                headers: &headers,
                dedup: None,
                fire_and_forget: false,
                payload: b"delayed-over-the-wire",
            },
            &mut pub_body,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck, "accepted");
        // Un-due: a Flow delivers nothing.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_tokens(&out).is_empty(),
            "invisible before the broker-anchored due instant"
        );
        // At the due instant (broker wall 0 + 500): delivered, checksum-clean read-back.
        clock.set_unix_millis(500);
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_tokens(&out).len(), 1, "due: delivered");
    }

    #[test]
    fn a_wire_pub_over_the_max_delay_carries_the_stable_reject_code() {
        // #555: an over-max `DLY1` request is a TYPED, connection-preserving wire rejection — an Err
        // frame carrying the frozen `ERR_DELAY_TOO_LONG` code + the bound-naming message, never a
        // PubAck and never a session teardown, so the producer can branch (resubmit under the bound).
        let clock = Arc::new(ManualClock::new());
        let cfg = EngineConfig {
            max_delay_ms: 500,
            ..test_config()
        };
        let e =
            DirectEngine::new(Engine::open(InMemoryFs::new(), Arc::clone(&clock), cfg).unwrap());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let headers = ironbus_core::delay::encode_delay_headers(
            ironbus_core::delay::Delay::from_millis(501),
            b"",
        );
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: &headers,
                dedup: None,
                fire_and_forget: false,
                payload: b"too-far-out",
            },
            &mut pub_body,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "an over-max delay is an Err, not a PubAck"
        );
        let decoded = ironbus_proto::err::decode_err_body(&body);
        assert_eq!(
            decoded.code,
            Some(ironbus_proto::err::ServerErrorCode::DelayTooLong),
            "the reject carries the stable code"
        );
        assert!(
            decoded.message.contains("501") && decoded.message.contains("500"),
            "the message names both the request and the bound: {}",
            decoded.message
        );
        // The connection is preserved: a compliant publish right after succeeds.
        let ok_headers = ironbus_core::delay::encode_delay_headers(
            ironbus_core::delay::Delay::from_millis(500),
            b"",
        );
        let mut ok_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: &ok_headers,
                dedup: None,
                fire_and_forget: false,
                payload: b"at-the-bound",
            },
            &mut ok_body,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Pub, &ok_body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAck,
            "at the bound: accepted on the same connection"
        );
    }

    #[test]
    fn a_wire_pub_with_a_raw_due1_block_carries_the_injection_reject_code() {
        // #555 injection hardening over the WIRE: a Pub whose headers open with a raw broker-only
        // `DUE1` block (a self-scheduled absolute due-instant, dodging the max-delay bound and the
        // broker-clock anchor) is a TYPED, connection-preserving Err carrying the frozen
        // `ERR_INVALID_DELAY_HEADER` code — never a PubAck, never stored, never held.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let mut injected = Vec::new();
        injected.extend_from_slice(&ironbus_core::delay::DUE_HEADER_MAGIC);
        injected.extend_from_slice(&u64::MAX.to_le_bytes());
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: &injected,
                dedup: None,
                fire_and_forget: false,
                payload: b"self-scheduled",
            },
            &mut pub_body,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "an injected DUE1 is an Err, not a PubAck"
        );
        let decoded = ironbus_proto::err::decode_err_body(&body);
        assert_eq!(
            decoded.code,
            Some(ironbus_proto::err::ServerErrorCode::InvalidDelayHeader),
            "the reject carries the stable code"
        );
        assert!(
            decoded.message.contains("DLY1"),
            "the message steers to the legitimate request form: {}",
            decoded.message
        );
        // Nothing was stored, so nothing can ever be held: a consumer sees an empty stream.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(delivered_tokens(&out).is_empty(), "nothing was appended");
        // The connection is preserved and a LEGITIMATE `DLY1` request right after is accepted.
        let legit = ironbus_core::delay::encode_delay_headers(
            ironbus_core::delay::Delay::from_millis(100),
            b"",
        );
        let mut ok_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: &legit,
                dedup: None,
                fire_and_forget: false,
                payload: b"legit-delay",
            },
            &mut ok_body,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Pub, &ok_body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAck,
            "a DLY1 request on the same connection is accepted"
        );
    }

    #[test]
    fn a_partial_trailing_frame_is_not_consumed() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let ping = frame(FrameType::Ping, b"");
        let mut input = ping.clone();
        input.extend_from_slice(&frame(FrameType::Ping, b"")[..2]); // half of a second frame
        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(
            progress.consumed,
            ping.len(),
            "only the complete frame is consumed"
        );
        assert_eq!(one_response(&out).0, FrameType::Pong);
    }

    #[test]
    fn the_needed_hint_reports_the_trailing_frames_full_length_for_the_n_squared_fix() {
        // The #176 O(n^2) re-decode fix: after a pass that leaves a partial trailing frame, `process`
        // reports `needed` (the bytes that frame still wants, relative to the post-drain buffer). The
        // connection loop uses it to avoid re-decoding a trickled near-cap frame until it is whole.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        // A complete Ping, then the first 2 bytes of a 6-byte-ish Pub frame (a partial trailing frame).
        let ping = frame(FrameType::Ping, b"");
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"trickled-payload",
            },
            &mut pub_body,
        )
        .unwrap();
        let full_pub = frame(FrameType::Pub, &pub_body);
        let mut input = ping.clone();
        // Enough of the Pub frame for its 4-byte length prefix to be readable (so the parser knows the
        // full frame length) but not the whole frame: the partial trailing frame.
        input.extend_from_slice(&full_pub[..6]);
        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(
            progress.consumed,
            ping.len(),
            "the complete ping is consumed"
        );
        // After draining the ping prefix, the partial Pub sits at the front and needs its FULL framed
        // length before another pass can make progress: that is exactly the `needed` hint, so the loop
        // waits for the whole frame rather than re-decoding per trickled byte.
        assert_eq!(
            progress.needed,
            full_pub.len(),
            "the needed hint is the trailing frame's full length once its prefix is readable"
        );
        assert!(
            !progress.committed_progress,
            "a ping advances no committed cursor, so the interval checkpoint (and the actor) is skipped"
        );
    }

    #[test]
    fn empty_input_consumes_nothing() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        assert_eq!(s.process(&e, &[], &mut out).unwrap().consumed, 0);
        assert!(out.is_empty());
    }

    #[test]
    fn ack_before_connect_is_rejected() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let mut ack_body = Vec::new();
        encode_ack(
            &AckBody {
                op: AckOp::Ack,
                offset: 0,
                generation: 0,
                delay_ms: 0,
            },
            &mut ack_body,
        );
        s.process(&e, &frame(FrameType::Ack, &ack_body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    #[test]
    fn a_fenced_ack_replies_ok_with_status_zero() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        // A token never delivered to this session is fenced: status 0, the client must not
        // drop state (and nothing is committed).
        let mut ack_body = Vec::new();
        encode_ack(
            &AckBody {
                op: AckOp::Ack,
                offset: 999,
                generation: 42,
                delay_ms: 0,
            },
            &mut ack_body,
        );
        s.process(&e, &frame(FrameType::Ack, &ack_body), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::AckStatus);
        assert_eq!(body, vec![0u8], "status 0 = fenced");
        assert_eq!(e.engine_mut().committed_offset().get(), 0);
    }

    #[test]
    fn a_malformed_body_does_not_desync_the_stream() {
        // [Connect][Pub with a truncated body][Ping] in one buffer: the bad body is
        // contained (Err reply), and the trailing Ping still gets a Pong.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let mut input = frame(FrameType::Connect, b"");
        input.extend_from_slice(&frame(FrameType::Pub, b"\x01")); // 1 byte: not a valid pub body
        input.extend_from_slice(&frame(FrameType::Ping, b""));

        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(
            progress.consumed,
            input.len(),
            "all three frames consumed, no desync"
        );
        // Responses: Info, Err (bad pub), Pong.
        let mut off = 0;
        let mut types = Vec::new();
        while off < out.len() {
            match decode_frame(&out[off..]).unwrap() {
                FrameDecode::Frame {
                    type_tag,
                    consumed: n,
                    ..
                } => {
                    types.push(FrameType::from_u8(type_tag).unwrap());
                    off += n;
                }
                FrameDecode::Incomplete { .. } => break,
            }
        }
        assert_eq!(
            types,
            vec![FrameType::Info, FrameType::Err, FrameType::Pong]
        );
    }

    #[test]
    fn a_second_connection_cannot_ack_a_message_delivered_to_another() {
        // #175 regression: acks are connection-scoped. A message delivered to session A cannot
        // be committed by session B presenting the same token; only A, the owner, can ack it.
        let e = DirectEngine::new(engine());
        let mut a = Session::new();
        let mut b = Session::new();
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        b.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        produce(&e, b"m");
        // Deliver to A via its Flow.
        out.clear();
        a.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let toks = delivered_tokens(&out);
        assert_eq!(toks.len(), 1);
        let (offset, generation) = toks[0];

        // B never received this lease: every disposition from B is fenced (status 0) by the
        // guard that runs before the op match, and commits/requeues nothing.
        assert_eq!(
            ack_reply(&mut b, &e, AckOp::Ack, offset, generation),
            vec![0u8],
            "B cannot commit A's message"
        );
        assert_eq!(
            ack_reply(&mut b, &e, AckOp::Nack, offset, generation),
            vec![0u8],
            "B cannot requeue A's message"
        );
        assert_eq!(
            ack_reply(&mut b, &e, AckOp::Term, offset, generation),
            vec![0u8],
            "B cannot drop A's message"
        );
        assert_eq!(
            ack_reply(&mut b, &e, AckOp::Progress, offset, generation),
            vec![0u8],
            "B cannot extend A's lease"
        );
        assert_eq!(
            e.engine_mut().committed_offset().get(),
            0,
            "none of B's foreign ops committed"
        );

        // A, the owner, commits it.
        assert_eq!(
            ack_reply(&mut a, &e, AckOp::Ack, offset, generation),
            vec![1u8],
            "A owns the lease and commits"
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
    }

    #[test]
    fn a_malformed_frame_ends_the_session() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        let bad = [0u8, 0, 0, 0]; // zero-length prefix
        assert!(matches!(
            s.process(&e, &bad, &mut out),
            Err(SessionError::BadFrame(_))
        ));
    }

    #[test]
    fn an_unsupported_verb_replies_err_without_closing() {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        // Info is a response-only verb; a client must not send it.
        s.process(&e, &frame(FrameType::Info, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    // ----- Per-consumer credit and in-flight window (refs #65, #9, #10) -----

    /// An engine with an explicit per-consumer `consumer_credit` and a roomy per-group
    /// `max_in_flight`, so the per-CONSUMER credit is the binding constraint (not the group window)
    /// and the #65 credit behavior is exercised in isolation. A long visibility timeout keeps
    /// leases live unless the test advances the clock past it.
    fn engine_credit(
        clock: Arc<ManualClock>,
        consumer_credit: u32,
        max_in_flight: u32,
    ) -> Engine<InMemoryFs, Arc<ManualClock>> {
        Engine::open(
            InMemoryFs::new(),
            clock,
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight,
                consumer_credit,
                // Unlimited byte budget (#275): the message-credit tests below exercise the
                // message-count bound in isolation, so the byte budget must never bind here.
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    /// An engine with an explicit per-consumer message credit AND byte budget (#275), so the byte
    /// budget can be made the binding constraint. A roomy `max_in_flight` keeps the per-group window
    /// from binding; a long visibility timeout keeps leases live unless the test advances the clock.
    fn engine_credit_bytes(
        clock: Arc<ManualClock>,
        consumer_credit: u32,
        consumer_credit_bytes: u64,
        max_in_flight: u32,
    ) -> Engine<InMemoryFs, Arc<ManualClock>> {
        Engine::open(
            InMemoryFs::new(),
            clock,
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight,
                consumer_credit,
                consumer_credit_bytes,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    /// Connects a fresh session and returns it. The credit ceiling is read from the engine on the
    /// first Flow, so a session built here starts with full credit.
    fn connected_session<C: Clock + Clone + 'static>(e: &DirectEngine<InMemoryFs, C>) -> Session {
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        s
    }

    /// Runs one Flow of `credit` for `s` against `e` and returns the (offset, generation) of each
    /// delivered message in the batch.
    fn fetch<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        credit: u32,
    ) -> Vec<(u64, u64)> {
        delivered_tokens(&flow(s, e, credit))
    }

    #[test]
    fn a_flow_is_capped_at_the_per_consumer_credit() {
        // A single connection cannot hold more than its credit un-acked: a Flow asking for a huge
        // credit is capped at the connection's ceiling (4 here), not the group window (roomy at 64)
        // nor the requested credit (1000).
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 4, 64));
        let mut s = connected_session(&e);
        for _ in 0..20 {
            produce(&e, b"m");
        }
        let batch = fetch(&mut s, &e, 1000);
        assert_eq!(
            batch.len(),
            4,
            "the per-consumer credit of 4 caps the batch, not the requested 1000 or the group 64"
        );
        // A second Flow with the credit still full delivers nothing: at zero remaining credit a
        // Flow delivers nothing even though 16 messages remain available in the group.
        let batch2 = fetch(&mut s, &e, 1000);
        assert!(
            batch2.is_empty(),
            "a saturated consumer gets an empty batch until it frees a slot"
        );
    }

    /// Processes a PUB (built from `msg`) on a connected session against `e`, returning EVERY reply
    /// frame (zero for a fire-and-forget produce). For the #11 QoS-0 wire-tier session tests.
    fn pub_replies<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        msg: &PubBody<'_>,
    ) -> Vec<(FrameType, Vec<u8>)> {
        let mut body = Vec::new();
        encode_pub(msg, &mut body).unwrap();
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Pub, &body), &mut out)
            .expect("a non-fatal pub never ends the session");
        decode_all(&out)
    }

    #[test]
    fn an_old_client_without_the_qos0_flag_gets_the_unchanged_at_least_once_pub_ack() {
        // BACKWARD-COMPAT (#11): a client that never sets the fire-and-forget flag takes the
        // historical at-least-once path and ALWAYS gets a PubAck with the assigned offset, unchanged.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let replies = pub_replies(
            &mut s,
            &e,
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"v",
            },
        );
        assert_eq!(replies.len(), 1, "the at-least-once path always replies");
        assert_eq!(replies[0].0, FrameType::PubAck, "an unchanged PubAck");
        assert_eq!(
            decode_pub_ack(&replies[0].1).unwrap().offset,
            0,
            "the assigned offset"
        );
    }

    #[test]
    fn a_fire_and_forget_pub_gets_no_reply_but_is_durable() {
        // THE TEETH for the QoS-0 wire tier at the session boundary (#11): a fire-and-forget PUB
        // (the additive flag set) produces NO reply frame, yet the record is appended durably (the
        // producer fired and forgot). The default bucket is disabled, so it is appended, not dropped.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let replies = pub_replies(
            &mut s,
            &e,
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: true,
                payload: b"qos0",
            },
        );
        assert!(
            replies.is_empty(),
            "a fire-and-forget produce sends NO frame (the client fired and forgot), got {replies:?}"
        );
        // The record is still durable: the connection appended it, only the ack was withheld.
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the QoS-0 record is durable even though no PubAck was sent"
        );
    }

    #[test]
    fn the_qos0_wire_flag_does_not_leak_into_the_stored_record_flags() {
        // The fire-and-forget bit is WIRE-ONLY (#11): like the dedup bit, it is masked out before the
        // flags byte becomes a stored RecordFlags, so a delivered/stored record never carries it.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let _ = pub_replies(
            &mut s,
            &e,
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: true,
                payload: b"v",
            },
        );
        // Poll the stored record and inspect its delivered flags: the wire-only fire-and-forget bit
        // (64) must NOT be present (it never crossed into the stored record state).
        let d = match e.engine_mut().poll_now().unwrap() {
            Poll::Message(d) => d,
            other => panic!("expected the QoS-0 record to be deliverable, got {other:?}"),
        };
        assert_eq!(
            d.record.flags.bits() & PUB_FLAG_FIRE_AND_FORGET,
            0,
            "the wire-only QoS-0 bit never pollutes the stored record flags"
        );
    }

    // ---- Produce-time COMPRESSED-descriptor shape validation at the wire boundary (#438) ----

    /// An engine with the lz4 write-path compression seam ON (#430), so the #438 wire tests can
    /// pin that a producer-compressed PUB passes THROUGH the seam untouched (the #437
    /// pass-through guard), not merely past a disabled codec.
    fn engine_lz4() -> Engine<InMemoryFs, ManualClock> {
        Engine::open(
            InMemoryFs::new(),
            ManualClock::new(),
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::Lz4,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight: 10,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: crate::engine::DEFAULT_GROUP_IDLE_EVICT_MS,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    /// Builds a raw `descriptor + stream` compressed-object payload for the #438 wire tests.
    fn raw_descriptor(codec_id: u8, dict_id: u32, uncompressed_len: u32, stream: &[u8]) -> Vec<u8> {
        let mut v = vec![codec_id];
        v.extend_from_slice(&dict_id.to_le_bytes());
        v.extend_from_slice(&uncompressed_len.to_le_bytes());
        v.extend_from_slice(stream);
        v
    }

    /// Sends one PUB whose record flags carry the COMPRESSED bit over `payload`, returning every
    /// reply frame.
    fn compressed_pub_replies<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        payload: &[u8],
        fire_and_forget: bool,
    ) -> Vec<(FrameType, Vec<u8>)> {
        pub_replies(
            s,
            e,
            &PubBody {
                flags: RecordFlags::COMPRESSED.bits(),
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget,
                payload,
            },
        )
    }

    #[test]
    fn a_well_formed_producer_compressed_pub_still_round_trips() {
        // The #437 pass-through behavior is UNCHANGED by the #438 gate: a producer-compressed
        // PUB (bit 0 over a real compressed object) is acked, stored byte-identical (never
        // double-wrapped, even through an lz4-compression engine), and one read-side decode
        // recovers the original.
        use ironbus_core::compress::{
            compress_payload, decompress_payload, CompressConfig, NoDictionaries,
        };
        let original = vec![0u8; 1024 * 1024];
        let comp = compress_payload(&original, &CompressConfig::default()).unwrap();
        assert!(comp.compressed, "the fixture genuinely compresses");

        let e = DirectEngine::new(engine_lz4());
        let mut s = connected_session(&e);
        let replies = compressed_pub_replies(&mut s, &e, &comp.stored, false);
        assert_eq!(replies.len(), 1);
        assert_eq!(
            replies[0].0,
            FrameType::PubAck,
            "a legal producer-compressed publish is acked"
        );
        assert_eq!(decode_pub_ack(&replies[0].1).unwrap().offset, 0);

        let d = match e.engine_mut().poll_now().unwrap() {
            Poll::Message(d) => d,
            other => panic!("expected the compressed record, got {other:?}"),
        };
        assert!(d.record.flags.contains(RecordFlags::COMPRESSED));
        assert_eq!(
            d.record.payload, comp.stored,
            "stored verbatim, never double-wrapped"
        );
        let back = decompress_payload(
            d.record.flags,
            &d.record.payload,
            &NoDictionaries,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        )
        .unwrap();
        assert_eq!(back, original, "one decode recovers the original");
    }

    // ---- Compressed-delivery capability gate (#1066) ----

    /// A `Connect` body advertising the compressed-delivery capability (#1066).
    fn compressed_delivery_connect_body() -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                understands_compressed_delivery: true,
                ..Default::default()
            },
            &mut body,
        );
        body
    }

    /// A large, highly compressible payload — well over the raw-store threshold, so a `--compression
    /// lz4` engine stores it COMPRESSED (the #1066 fixture).
    fn lz4_compressible_payload() -> Vec<u8> {
        b"ironbus.telemetry.sensor.v1 compressed-delivery-gate #1066 "
            .iter()
            .copied()
            .cycle()
            .take(8192)
            .collect()
    }

    /// The `(flags, payload)` of every `Deliver` frame in `out` (the wire form the consumer receives).
    fn delivered_flags_and_payloads(out: &[u8]) -> Vec<(u8, Vec<u8>)> {
        decode_all(out)
            .iter()
            .filter(|(t, _)| *t == FrameType::Deliver)
            .map(|(_, b)| {
                let d = decode_deliver(b).unwrap();
                (d.flags, d.payload.to_vec())
            })
            .collect()
    }

    #[test]
    fn a_non_capable_consumer_gets_uncompressed_delivery_from_an_lz4_broker() {
        // THE #1066 FIX: on a `--compression lz4` broker a stored-COMPRESSED record is delivered
        // DECOMPRESSED (the COMPRESSED bit CLEAR, the plain produced payload) to a consumer that did
        // NOT advertise it can decode compression (an old/empty Connect) — never the descriptor bytes
        // it would silently mis-decode. This is the ONE silent-wrong-data path, now closed.
        use ironbus_core::compress::{compress_payload, CompressConfig};
        let original = lz4_compressible_payload();
        // The fixture genuinely compresses, so the lz4 engine stores it COMPRESSED — otherwise this
        // test would be vacuous (a raw store would deliver `original` with no decompression exercised).
        assert!(
            compress_payload(&original, &CompressConfig::default())
                .unwrap()
                .compressed,
            "the fixture must genuinely compress"
        );

        let e = DirectEngine::new(engine_lz4());
        produce(&e, &original);
        // A NON-capable consumer: the empty (old-client) Connect never advertises the capability.
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let delivered = delivered_flags_and_payloads(&out);
        assert_eq!(delivered.len(), 1, "exactly one record delivered");
        assert_eq!(
            delivered[0].0 & RecordFlags::COMPRESSED.bits(),
            0,
            "the COMPRESSED bit is CLEARED for a non-capable consumer"
        );
        assert_eq!(
            delivered[0].1, original,
            "the non-capable consumer receives the PLAIN produced payload, not the descriptor bytes"
        );
    }

    #[test]
    fn a_capable_consumer_gets_compressed_delivery_from_an_lz4_broker() {
        // The complement of the fix: a consumer that ADVERTISES the capability receives the stored
        // record VERBATIM (COMPRESSED bit SET, the codec bytes) — the broker's zero-CPU passthrough —
        // and those bytes decode back to the produced payload end-to-end.
        let e = DirectEngine::new(engine_lz4());
        let original = lz4_compressible_payload();
        produce(&e, &original);
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &compressed_delivery_connect_body()),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let delivered = delivered_flags_and_payloads(&out);
        assert_eq!(delivered.len(), 1, "exactly one record delivered");
        assert_ne!(
            delivered[0].0 & RecordFlags::COMPRESSED.bits(),
            0,
            "the COMPRESSED bit is PRESERVED for a capable consumer"
        );
        assert_ne!(
            delivered[0].1, original,
            "a capable consumer receives the compressed codec bytes, not the plain payload"
        );
        let back = decompress_payload(
            RecordFlags::from_bits(delivered[0].0),
            &delivered[0].1,
            &NoDictionaries,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        )
        .unwrap();
        assert_eq!(
            back, original,
            "the compressed delivery decodes to the produced payload"
        );
    }

    #[test]
    fn a_connect_that_omits_the_compressed_delivery_bit_still_gets_uncompressed_delivery() {
        // The gate keys on the SPECIFIC capability bit, not merely "empty vs non-empty Connect": a
        // consumer that advertises OTHER capabilities (here gap-marker) but NOT compressed-delivery is
        // still served DECOMPRESSED on an lz4 broker — the safe default holds for any client that does
        // not opt into compressed delivery.
        let e = DirectEngine::new(engine_lz4());
        let original = lz4_compressible_payload();
        produce(&e, &original);
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &gap_marker_connect_body()),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let delivered = delivered_flags_and_payloads(&out);
        assert_eq!(delivered.len(), 1, "exactly one record delivered");
        assert_eq!(
            delivered[0].0 & RecordFlags::COMPRESSED.bits(),
            0,
            "a client that did not advertise compressed delivery gets the COMPRESSED bit cleared"
        );
        assert_eq!(delivered[0].1, original, "and the plain produced payload");
    }

    #[test]
    fn a_compressed_pub_over_garbage_is_rejected_and_appends_nothing() {
        // THE #438 TEETH: bit 0 over bytes that are not a descriptor used to be acked durably
        // (the broker is store-and-forward), and post-#430 every consumer group then burned
        // max-deliver visibility-timeout cycles failing to decode the record. The broker now
        // rejects it at produce: a typed, connection-preserving Err, the durable head does not
        // move, and the connection stays usable.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let replies = compressed_pub_replies(&mut s, &e, b"garbage!", false);
        assert_eq!(replies.len(), 1, "exactly one reply frame");
        assert_eq!(
            replies[0].0,
            FrameType::Err,
            "a typed rejection, not an ack"
        );
        assert!(
            replies[0].1.starts_with(b"malformed compressed descriptor"),
            "the Err is self-announcing, got {:?}",
            String::from_utf8_lossy(&replies[0].1)
        );
        // Nothing was appended: the durable head is unchanged and nothing is deliverable.
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            0,
            "the durable head did not move"
        );
        assert_eq!(
            e.engine_mut().counters().produced,
            0,
            "no produce was counted"
        );
        assert!(matches!(e.engine_mut().poll_now().unwrap(), Poll::Idle));
        // The connection is still open and usable: a follow-up legal produce is acked at the
        // offset the rejected publish never consumed.
        let (ty, body) = pub_reply(&mut s, &e, b"after");
        assert_eq!(ty, FrameType::PubAck);
        assert_eq!(
            body,
            0u64.to_le_bytes(),
            "the rejected publish consumed no offset"
        );
    }

    #[test]
    fn a_compressed_pub_with_an_over_cap_claim_is_rejected() {
        // The claimed uncompressed_len binds every reader's bomb guard (#76) BEFORE allocation,
        // so an acked over-cap record would be refused by every consumer on every delivery
        // attempt; the gate uses the same DEFAULT_MAX_DECOMPRESSED_BYTES constant the readers
        // and the #437 write seam use.
        use ironbus_core::compress::CODEC_ID_LZ4;
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let payload = raw_descriptor(CODEC_ID_LZ4, 0, DEFAULT_MAX_DECOMPRESSED_BYTES + 1, b"xx");
        let replies = compressed_pub_replies(&mut s, &e, &payload, false);
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].0, FrameType::Err);
        assert!(
            String::from_utf8_lossy(&replies[0].1).contains("exceeds the decompressed cap"),
            "got {:?}",
            String::from_utf8_lossy(&replies[0].1)
        );
        assert_eq!(e.engine_mut().flushed_offset().get(), 0);
    }

    #[test]
    fn a_compressed_pub_with_an_unregistered_codec_id_is_rejected() {
        // An id outside the append-only registry (none/lz4/zstd, docs/compat/versions.md) is
        // decodable by NO conforming reader: a typo'd future producer fails fast at the source
        // instead of poisoning every consumer group.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let payload = raw_descriptor(9, 0, 4, b"abcd");
        let replies = compressed_pub_replies(&mut s, &e, &payload, false);
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].0, FrameType::Err);
        assert!(
            String::from_utf8_lossy(&replies[0].1).contains("unknown compression codec id 9"),
            "got {:?}",
            String::from_utf8_lossy(&replies[0].1)
        );
        assert_eq!(e.engine_mut().flushed_offset().get(), 0);
    }

    #[test]
    fn wire_legal_descriptor_variants_are_still_acked() {
        // COMPRESSED + codec none with a length-consistent stream is wire-legal (the read side
        // returns the inner bytes verbatim), and the REGISTERED-but-opt-in zstd id (2) must be
        // accepted by a store-and-forward broker on ANY build: a zstd-capable consumer can
        // decode what this broker's own build cannot.
        use ironbus_core::compress::{CODEC_ID_NONE, CODEC_ID_ZSTD};
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let none_codec = raw_descriptor(CODEC_ID_NONE, 0, 2, b"ab");
        let replies = compressed_pub_replies(&mut s, &e, &none_codec, false);
        assert_eq!(replies[0].0, FrameType::PubAck, "codec none is wire-legal");
        let zstd = raw_descriptor(CODEC_ID_ZSTD, 0, 64, b"opaque-to-this-build");
        let replies = compressed_pub_replies(&mut s, &e, &zstd, false);
        assert_eq!(
            replies[0].0,
            FrameType::PubAck,
            "the registered zstd id is accepted on every build"
        );
    }

    #[test]
    fn a_fire_and_forget_compressed_pub_over_garbage_sends_no_frame_and_appends_nothing() {
        // The QoS-0 no-frame contract (#11) holds for the #438 rejection too: a fire-and-forget
        // producer never reads a reply, so even this rejection sends NO frame (one frame would
        // permanently desync the reply stream); the record is dropped, nothing is appended, and
        // the session stays usable. This matches the dedup-id-cap precedent (a silent drop, no
        // counter: the engine's shed counters meter engine-decided load sheds, not
        // wire-malformed input that never reached the engine).
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let replies = compressed_pub_replies(&mut s, &e, b"garbage!", true);
        assert!(
            replies.is_empty(),
            "no frame to a QoS-0 producer, got {replies:?}"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            0,
            "nothing was appended"
        );
        // The session is still open: a ping answers.
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Ping, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Pong);
    }

    /// Connects a session with a `Connect` body REQUESTING a per-consumer credit (#292), returning the
    /// session and the negotiated credit the server advertised in its Info reply.
    fn connected_session_requesting<C: Clock + Clone + 'static>(
        e: &DirectEngine<InMemoryFs, C>,
        requested_credit: Option<u32>,
        requested_credit_bytes: Option<u64>,
    ) -> (Session, CreditAdvert<u32>) {
        let mut s = Session::new();
        let mut connect_body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit,
                requested_credit_bytes,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: false,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut connect_body,
        );
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Connect, &connect_body), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info, "Connect is answered with Info");
        let info = ironbus_proto::message::decode_info(&body).unwrap();
        (s, info.credit.expect("the server advertises its credit"))
    }

    #[test]
    fn a_connect_credit_request_below_the_cap_is_the_negotiated_credit() {
        // #292 negotiation at the session layer: a server cap of 10, a Connect requesting 4 ->
        // negotiated min(4, 10) = 4, advertised in Info, and it GOVERNS the pull (a Flow asking 1000
        // delivers exactly 4).
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 10, 64));
        let (mut s, advert) = connected_session_requesting(&e, Some(4), None);
        assert_eq!(advert.negotiated, 4, "min(request 4, cap 10) = 4");
        assert_eq!(advert.cap, 10, "the server cap is advertised");
        for _ in 0..20 {
            produce(&e, b"m");
        }
        let batch = fetch(&mut s, &e, 1000);
        assert_eq!(
            batch.len(),
            4,
            "the negotiated credit of 4 governs the pull, not the cap 10 or the requested 1000"
        );
    }

    #[test]
    fn a_connect_credit_request_above_the_cap_is_clamped_to_the_cap() {
        // #292: a server cap of 3, a Connect requesting 100 -> negotiated min(100, 3) = 3. A request
        // can only TIGHTEN, never raise, the server cap.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 3, 64));
        let (mut s, advert) = connected_session_requesting(&e, Some(100), None);
        assert_eq!(advert.negotiated, 3, "min(request 100, cap 3) = 3");
        for _ in 0..20 {
            produce(&e, b"m");
        }
        assert_eq!(
            fetch(&mut s, &e, 1000).len(),
            3,
            "the cap of 3 binds the pull regardless of the request"
        );
    }

    #[test]
    fn a_zero_byte_request_cannot_disable_a_finite_cap() {
        // A byte budget of 0 means UNLIMITED. A client requesting 0 against a FINITE server cap
        // must be clamped DOWN to the cap, never granted unlimited, so it cannot turn off the
        // in-flight-byte ceiling the server set (the #275 byte-budget / memory-exhaustion guard).
        assert_eq!(negotiate_credit_bytes(Some(0), 8), 8);
        assert_eq!(negotiate_credit_bytes(Some(0), 64 * 1024), 64 * 1024);
        // Against an unlimited server (cap 0), a 0 request stays unlimited (both off).
        assert_eq!(negotiate_credit_bytes(Some(0), 0), 0);
        // A finite request still only tightens.
        assert_eq!(negotiate_credit_bytes(Some(4), 8), 4);
        assert_eq!(negotiate_credit_bytes(Some(20), 8), 8);
        assert_eq!(negotiate_credit_bytes(None, 8), 8);
    }

    #[test]
    fn a_zero_message_request_falls_back_to_the_server_credit() {
        // A 0-message request carries no budget (delivers nothing), so it takes the server default
        // rather than self-disabling; finite requests tighten.
        assert_eq!(negotiate_credit(Some(0), 64), 64);
        assert_eq!(negotiate_credit(None, 64), 64);
        assert_eq!(negotiate_credit(Some(16), 64), 16);
        assert_eq!(negotiate_credit(Some(100), 64), 64);
    }

    #[test]
    fn an_empty_connect_uses_the_server_default_credit() {
        // #292 backward-compat (client->server): an OLD client sends an EMPTY Connect body, so the
        // negotiated credit is the server default (the cap), advertised in Info and governing the pull.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 5, 64));
        // An empty Connect body, exactly as a pre-#292 client sends.
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info);
        let info = ironbus_proto::message::decode_info(&body).unwrap();
        let advert = info
            .credit
            .expect("the server still advertises on an empty Connect");
        assert_eq!(
            advert.negotiated, 5,
            "an empty Connect -> the server default (5) is the negotiated credit"
        );
        for _ in 0..12 {
            produce(&e, b"m");
        }
        assert_eq!(
            fetch(&mut s, &e, 1000).len(),
            5,
            "the server default of 5 governs the pull for an old client"
        );
    }

    #[test]
    fn a_malformed_connect_body_is_a_typed_error_not_a_panic() {
        // #292 decode safety at the server: a hostile/corrupt Connect body (an unknown handshake
        // version) is answered with a typed Err, never a panic, and the connection stays open.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 5, 64));
        let mut s = Session::new();
        let mut out = Vec::new();
        // version 9 (unknown), then a zero field-length: a typed BadHandshakeVersion inside decode.
        s.process(&e, &frame(FrameType::Connect, &[9u8, 0, 0]), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a malformed Connect body is a typed Err, not a panic"
        );
    }

    #[test]
    fn acking_restores_per_consumer_credit() {
        // After acking, the connection's credit frees and it can fetch more. With a credit of 2,
        // the first Flow delivers 2; acking one frees a slot so the next Flow delivers exactly 1.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 2, 64));
        let mut s = connected_session(&e);
        for _ in 0..10 {
            produce(&e, b"m");
        }
        let batch = fetch(&mut s, &e, 100);
        assert_eq!(batch.len(), 2, "credit 2 caps the first batch");
        // Saturated: nothing more until a slot frees.
        assert!(fetch(&mut s, &e, 100).is_empty(), "no credit left");
        // Ack one of the two: status 1 (committed), freeing exactly one slot.
        let (offset, generation) = batch[0];
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, offset, generation),
            vec![1u8],
            "the ack commits and frees a slot"
        );
        // Exactly one delivery is now available again (the freed slot), not two.
        let batch2 = fetch(&mut s, &e, 100);
        assert_eq!(
            batch2.len(),
            1,
            "acking one freed exactly one credit, so the next Flow delivers exactly one"
        );
    }

    #[test]
    fn nack_and_term_each_restore_per_consumer_credit() {
        // A successful nack and a successful term both free the consumer's slot (#65), exactly like
        // an ack: a credit-1 consumer that nacks (then waits out the requeue delay) or terms can
        // fetch again.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 1, 64));
        let mut s = connected_session(&e);
        for _ in 0..3 {
            produce(&e, b"m");
        }
        // Term path: fetch one (credit now full), term it (frees the slot), fetch one more.
        let first = fetch(&mut s, &e, 10);
        assert_eq!(first.len(), 1, "credit 1 caps the batch");
        assert!(fetch(&mut s, &e, 10).is_empty(), "saturated");
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Term, first[0].0, first[0].1),
            vec![1u8],
            "term drops it and frees the slot"
        );
        let second = fetch(&mut s, &e, 10);
        assert_eq!(second.len(), 1, "term freed the slot");
        // Nack path: nack the second with no delay (the engine has an empty schedule, so it is
        // immediately reclaimable), which frees the slot; a later fetch redelivers it.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Nack, second[0].0, second[0].1),
            vec![1u8],
            "nack requeues and frees the slot"
        );
        let third = fetch(&mut s, &e, 10);
        assert_eq!(third.len(), 1, "the freed slot lets the next Flow deliver");
    }

    #[test]
    fn one_stuck_consumer_does_not_starve_a_peer_in_the_same_group() {
        // THE core property (#65, per-consumer isolation from #10): two connections in the SAME
        // competing group, each with a credit of 2. Consumer A fills its credit and goes stuck (it
        // never acks). Consumer B still receives its FULL credit of deliveries; A's held leases do
        // not reduce B's available budget. The group window is roomy (64), so the only binding
        // bound is each consumer's own credit.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 2, 64));
        let mut a = connected_session(&e);
        let mut b = connected_session(&e);
        for _ in 0..10 {
            produce(&e, b"m");
        }
        // A fills its credit (2) and never acks: it is now stuck at its ceiling.
        let a_batch = fetch(&mut a, &e, 100);
        assert_eq!(a_batch.len(), 2, "A holds its full credit of 2");
        assert!(
            fetch(&mut a, &e, 100).is_empty(),
            "A is saturated and stuck"
        );
        // B, in the same group, still gets its full credit of 2: A's stuck leases did not touch B.
        let b_batch = fetch(&mut b, &e, 100);
        assert_eq!(
            b_batch.len(),
            2,
            "B receives its full credit; the stuck consumer A did not starve it"
        );
        // The two consumers hold disjoint offsets (a competing group hands each message to one
        // member), proving the budgets are independent, not shared.
        let a_offsets: std::collections::BTreeSet<u64> = a_batch.iter().map(|&(o, _)| o).collect();
        let b_offsets: std::collections::BTreeSet<u64> = b_batch.iter().map(|&(o, _)| o).collect();
        assert!(
            a_offsets.is_disjoint(&b_offsets),
            "A and B hold disjoint offsets: {a_offsets:?} vs {b_offsets:?}"
        );
        // B can keep draining as long as it acks; A staying stuck never blocks B. Ack B's two and
        // fetch two more: B makes unbounded progress while A holds its slots forever.
        for &(o, g) in &b_batch {
            assert_eq!(ack_reply(&mut b, &e, AckOp::Ack, o, g), vec![1u8]);
        }
        assert_eq!(
            fetch(&mut b, &e, 100).len(),
            2,
            "B keeps draining at its full credit while A stays stuck"
        );
    }

    #[test]
    fn an_expired_lease_frees_the_original_consumer_and_is_recounted_on_redelivery() {
        // Redelivery accounting (#65): a leased message whose lease EXPIRES frees the original
        // consumer's slot, and on redelivery counts against whoever next receives it. No message is
        // lost or double-counted; at-least-once holds. Credit 1 each, so the accounting is exact.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 1, 64));
        let mut a = connected_session(&e);
        let mut b = connected_session(&e);
        produce(&e, b"only");
        // A leases offset 0 (its single credit is now spent) and goes stuck.
        let a_first = fetch(&mut a, &e, 10);
        assert_eq!(a_first.len(), 1, "A leases offset 0");
        assert_eq!(a_first[0].0, 0);
        assert!(fetch(&mut a, &e, 10).is_empty(), "A is saturated");
        // The lease expires (visibility 30 ns). B fetches: the message redelivers to B under a NEW
        // generation, counting against B's credit. At-least-once: the message is not lost.
        clock.advance_monotonic_nanos(40);
        let b_first = fetch(&mut b, &e, 10);
        assert_eq!(b_first.len(), 1, "the expired message redelivers to B");
        assert_eq!(b_first[0].0, 0, "same offset, redelivered");
        assert_ne!(
            b_first[0].1, a_first[0].1,
            "redelivery fences A's generation with a fresh one for B"
        );
        // B is now saturated (its one credit holds offset 0); A, whose lease expired, has had its
        // slot freed by the start-of-Flow stale-lease prune, so A can fetch again. But the only
        // message is in flight to B, so A gets nothing until it expires again: A's credit is free
        // (proving the slot was released) yet no double-delivery occurs.
        assert!(fetch(&mut b, &e, 10).is_empty(), "B is now saturated");
        let a_after = fetch(&mut a, &e, 10);
        assert!(
            a_after.is_empty(),
            "A's slot is free but offset 0 is leased to B, so no double-delivery"
        );
        // A's stale token is fenced (B owns the live lease now): status 0, nothing committed.
        assert_eq!(
            ack_reply(&mut a, &e, AckOp::Ack, a_first[0].0, a_first[0].1),
            vec![0u8],
            "A's stale generation is fenced"
        );
        assert_eq!(
            e.engine_mut().committed_offset().get(),
            0,
            "nothing committed by the fence"
        );
        // B, the live holder, acks and commits exactly once: no double-count.
        assert_eq!(
            ack_reply(&mut b, &e, AckOp::Ack, b_first[0].0, b_first[0].1),
            vec![1u8],
            "B owns the live lease and commits"
        );
        assert_eq!(
            e.engine_mut().committed_offset().get(),
            1,
            "the message is committed exactly once across the expire-and-redeliver"
        );
    }

    #[test]
    fn a_redelivery_to_the_same_consumer_still_counts_as_one_slot() {
        // An own expired lease redelivered back to the SAME consumer re-occupies exactly ONE slot,
        // not two (#65): the redelivery overwrites the same offset key, so a credit-1 consumer that
        // re-fetches its own expired message holds one, not zero-then-overflow.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 1, 64));
        let mut s = connected_session(&e);
        produce(&e, b"x");
        let first = fetch(&mut s, &e, 10);
        assert_eq!(first.len(), 1);
        // Expire and re-fetch: the same offset redelivers to the same consumer under a new
        // generation, still occupying exactly its one slot.
        clock.advance_monotonic_nanos(40);
        let second = fetch(&mut s, &e, 10);
        assert_eq!(second.len(), 1, "the own expired message redelivers");
        assert_eq!(second[0].0, 0, "same offset");
        assert_ne!(second[0].1, first[0].1, "fresh generation");
        // Still exactly one slot held: a second Flow delivers nothing (credit 1 is full), proving
        // the redelivery did not leak a second slot.
        assert!(
            fetch(&mut s, &e, 10).is_empty(),
            "the redelivery re-occupied one slot, not two"
        );
        // Acking the live token commits and frees the slot.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, second[0].0, second[0].1),
            vec![1u8]
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
    }

    #[test]
    fn the_effective_bound_is_the_min_of_the_group_window_and_the_consumer_credit() {
        // The effective Flow bound is min(producer-side group window, consumer credit). Here the
        // GROUP window (2) is smaller than the consumer credit (64), so a single consumer is capped
        // at the group window, exactly as before #65 (no regression to the per-group bound).
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit(Arc::clone(&clock), 64, 2));
        let mut s = connected_session(&e);
        for _ in 0..10 {
            produce(&e, b"m");
        }
        let batch = fetch(&mut s, &e, 100);
        assert_eq!(
            batch.len(),
            2,
            "the group window of 2 is the binding bound when it is below the consumer credit"
        );
    }

    #[test]
    fn the_default_single_consumer_flow_path_is_unchanged() {
        // The existing single-consumer Flow path (credit defaulted) still works: a connect, a
        // produce, and a fetch deliver the message, with the default credit large enough not to be
        // the binding bound for a small batch.
        let e = DirectEngine::new(engine()); // consumer_credit defaulted to 64 in the test helper
        let mut s = connected_session(&e);
        produce(&e, b"a");
        produce(&e, b"b");
        let batch = fetch(&mut s, &e, 10);
        assert_eq!(
            batch.len(),
            2,
            "both messages delivered on the default path"
        );
        for (o, g) in batch {
            assert_eq!(ack_reply(&mut s, &e, AckOp::Ack, o, g), vec![1u8]);
        }
        assert_eq!(e.engine_mut().committed_offset().get(), 2);
    }

    // ----- Per-consumer BYTE budget (refs #65, #275, #10, #20) -----

    /// Produces a record whose total byte size (key + headers + payload) is exactly `size`: an empty
    /// key and headers, so the payload alone carries the bytes the per-consumer byte budget counts.
    fn produce_sized<C: Clock + Clone>(e: &DirectEngine<InMemoryFs, C>, size: usize) {
        produce(e, &vec![0xab; size]);
    }

    #[test]
    fn the_byte_budget_binds_before_the_message_credit() {
        // The byte budget binds (#275): a roomy MESSAGE credit (64) but a tight BYTE budget (200)
        // with 100-byte messages stops the batch at 2 messages (in-flight reaches 200 = the budget,
        // so the third is refused), even though message credit and the group window are far from
        // exhausted. The byte budget is the binding constraint. Delivery proceeds while in-flight
        // bytes are BELOW the budget and stops once they reach it, so the in-flight total is bounded
        // by the budget rounded up to a whole message.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 200, 64));
        let mut s = connected_session(&e);
        for _ in 0..10 {
            produce_sized(&e, 100);
        }
        let batch = fetch(&mut s, &e, 100);
        assert_eq!(
            batch.len(),
            2,
            "the byte budget of 200 caps the batch at 2x100 bytes, not the message credit of 64"
        );
        // Saturated on bytes: a second Flow delivers nothing until bytes free up.
        assert!(
            fetch(&mut s, &e, 100).is_empty(),
            "in-flight bytes have reached the budget, so no more deliveries"
        );
    }

    #[test]
    fn the_floor_of_one_lets_a_single_over_budget_message_through() {
        // The hard floor of ONE (#275): a single message LARGER than the whole byte budget is still
        // delivered when the connection holds nothing in-flight, so an over-budget message never
        // wedges the consumer. Budget 100, one 500-byte message: it is delivered.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 100, 64));
        let mut s = connected_session(&e);
        produce_sized(&e, 500);
        produce_sized(&e, 500);
        let batch = fetch(&mut s, &e, 100);
        assert_eq!(
            batch.len(),
            1,
            "the floor-of-one delivers one over-budget message so it never wedges the consumer"
        );
        // But ONLY one: with one over-budget message in flight, the floor no longer applies, so the
        // second over-budget message waits until the first frees its bytes.
        assert!(
            fetch(&mut s, &e, 100).is_empty(),
            "the floor is one; the second over-budget message waits for bytes to free"
        );
    }

    #[test]
    fn acking_restores_the_byte_budget() {
        // The byte budget is restored on ack exactly like the message credit (#275): a budget of 100
        // with 100-byte messages holds exactly one (in-flight reaches the budget, so a second is
        // refused); acking it frees its 100 bytes so the next Flow delivers one more.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 100, 64));
        let mut s = connected_session(&e);
        for _ in 0..5 {
            produce_sized(&e, 100);
        }
        let first = fetch(&mut s, &e, 100);
        assert_eq!(first.len(), 1, "100 bytes in flight reaches the budget");
        assert!(fetch(&mut s, &e, 100).is_empty(), "byte-saturated");
        // Ack frees the 100 bytes.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, first[0].0, first[0].1),
            vec![1u8],
            "the ack commits and frees the message's bytes"
        );
        let second = fetch(&mut s, &e, 100);
        assert_eq!(
            second.len(),
            1,
            "acking freed exactly the message's bytes, so the next Flow delivers one"
        );
    }

    #[test]
    fn nack_and_term_each_restore_the_byte_budget() {
        // A successful nack and a successful term both restore the message's bytes (#275), exactly
        // like the message credit: a byte-saturated consumer that nacks or terms can fetch again.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 100, 64));
        let mut s = connected_session(&e);
        for _ in 0..3 {
            produce_sized(&e, 100);
        }
        // Term path: fetch one (byte budget now full), term it (frees its bytes), fetch one more.
        let first = fetch(&mut s, &e, 10);
        assert_eq!(first.len(), 1, "100 bytes in flight caps the batch");
        assert!(fetch(&mut s, &e, 10).is_empty(), "byte-saturated");
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Term, first[0].0, first[0].1),
            vec![1u8],
            "term drops it and frees its bytes"
        );
        let second = fetch(&mut s, &e, 10);
        assert_eq!(second.len(), 1, "term freed the bytes");
        // Nack path: nack with no delay (immediately reclaimable), which frees the bytes.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Nack, second[0].0, second[0].1),
            vec![1u8],
            "nack requeues and frees its bytes"
        );
        let third = fetch(&mut s, &e, 10);
        assert_eq!(third.len(), 1, "the freed bytes let the next Flow deliver");
    }

    #[test]
    fn an_expired_lease_restores_the_byte_budget_on_start_of_flow_release() {
        // The byte budget is restored on the start-of-Flow stale-lease release (#275), the redelivery
        // accounting seam: a byte-saturated consumer whose lease EXPIRES has its bytes freed by the
        // next Flow's stale-lease prune, so it can fetch again. Budget 100, one 100-byte message.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 100, 64));
        let mut s = connected_session(&e);
        produce_sized(&e, 100);
        produce_sized(&e, 50);
        let first = fetch(&mut s, &e, 10);
        assert_eq!(first.len(), 1, "the 100-byte message fills the budget");
        assert!(fetch(&mut s, &e, 10).is_empty(), "byte-saturated");
        // Expire the lease: the next Flow's stale-lease prune frees the 100 bytes, so the 50-byte
        // message (offset 1) is now deliverable. The expired message also redelivers, but to whoever
        // next polls; here the same consumer re-claims offset 0 first (lower offset), then offset 1.
        clock.advance_monotonic_nanos(40);
        let after = fetch(&mut s, &e, 10);
        assert!(
            !after.is_empty(),
            "the start-of-Flow stale-lease prune freed the bytes, so delivery resumes"
        );
        // The first re-delivered offset is 0 (the expired message, re-occupying its 100 bytes once).
        assert_eq!(after[0].0, 0, "the expired message redelivers first");
    }

    #[test]
    fn a_redelivery_re_occupies_its_bytes_exactly_once() {
        // A redelivered message re-occupies its bytes ONCE (#275), so the byte total never doubles.
        // Budget 100, one 100-byte message re-fetched after expiry still holds exactly 100 bytes, not 200.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 100, 64));
        let mut s = connected_session(&e);
        produce_sized(&e, 100);
        let first = fetch(&mut s, &e, 10);
        assert_eq!(first.len(), 1);
        // Expire and re-fetch: the same offset redelivers, re-occupying exactly its 100 bytes.
        clock.advance_monotonic_nanos(40);
        let second = fetch(&mut s, &e, 10);
        assert_eq!(second.len(), 1, "the own expired message redelivers");
        assert_eq!(second[0].0, 0, "same offset");
        assert_ne!(second[0].1, first[0].1, "fresh generation");
        // Still exactly 100 bytes in flight (one slot), so a second Flow delivers nothing: the
        // redelivery did not leak a second 100-byte occupancy.
        assert!(
            fetch(&mut s, &e, 10).is_empty(),
            "the redelivery re-occupied its bytes once, not twice"
        );
    }

    #[test]
    fn the_effective_credit_is_the_min_of_message_and_byte_both_directions() {
        // The effective per-Flow credit is min(message credits remaining, byte credits remaining),
        // verified BOTH directions (#275).
        let clock = Arc::new(ManualClock::new());
        // Direction 1: bytes bind. Message credit 64 (roomy), byte budget 200 with 100-byte
        // messages, group window 64 -> 2 deliveries (the byte budget is the min).
        {
            let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 200, 64));
            let mut s = connected_session(&e);
            for _ in 0..10 {
                produce_sized(&e, 100);
            }
            assert_eq!(
                fetch(&mut s, &e, 100).len(),
                2,
                "bytes bind: min(64 msgs, 200/100 bytes) = 2"
            );
        }
        // Direction 2: the message credit binds. Message credit 2 (tight), byte budget 100_000
        // (roomy) with 100-byte messages, group window 64 -> 2 deliveries (the message credit is the
        // min).
        {
            let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 2, 100_000, 64));
            let mut s = connected_session(&e);
            for _ in 0..10 {
                produce_sized(&e, 100);
            }
            assert_eq!(
                fetch(&mut s, &e, 100).len(),
                2,
                "the message credit binds: min(2 msgs, roomy bytes) = 2"
            );
        }
    }

    #[test]
    fn a_zero_byte_budget_is_unlimited() {
        // `0` = unlimited (#275): the byte budget is off, so only the message credit binds. A roomy
        // message credit (64) with a zero byte budget and many large messages delivers up to the
        // group window, never stopping on bytes.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(Arc::clone(&clock), 64, 0, 64));
        let mut s = connected_session(&e);
        for _ in 0..10 {
            produce_sized(&e, 100_000);
        }
        let batch = fetch(&mut s, &e, 100);
        assert_eq!(
            batch.len(),
            10,
            "a zero byte budget is unlimited, so only the message credit (and availability) bounds"
        );
    }

    #[test]
    fn the_default_byte_budget_does_not_bind_small_messages() {
        // The default 8 MiB byte budget is generous for the small records an edge broker carries: a
        // handful of tiny messages all deliver, the byte budget never binding. Wired with the real
        // production default const so the default path is exercised, not a test-local 0.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_credit_bytes(
            Arc::clone(&clock),
            64,
            crate::engine::DEFAULT_CONSUMER_CREDIT_BYTES,
            64,
        ));
        let mut s = connected_session(&e);
        for _ in 0..5 {
            produce(&e, b"small");
        }
        let batch = fetch(&mut s, &e, 100);
        assert_eq!(
            batch.len(),
            5,
            "the default 8 MiB byte budget does not bind a handful of small messages"
        );
    }

    /// An engine with idle named-group eviction ENABLED (#277), for the explicit-Unsub reclaim test.
    /// The window value is irrelevant to the explicit-Unsub path (it bypasses the idle wait), but it
    /// must be non-zero so the lifecycle policy is on at all.
    fn engine_evict(clock: Arc<ManualClock>) -> Engine<InMemoryFs, Arc<ManualClock>> {
        Engine::open(
            InMemoryFs::new(),
            clock,
            EngineConfig {
                min_splice_bytes: 0,
                consume_longpoll_ms: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(5, false, vec![]).unwrap(),
                max_in_flight: 10,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: crate::engine::DEFAULT_MAX_GROUPS,
                // Named-stream cap OFF (#863, `0` = unlimited): preserves the historical unbounded behavior.
                max_streams: 0,
                max_open_streams: 0,
                max_metric_streams: crate::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: 10, // eviction ON; the explicit-Unsub path ignores the window
                disk_full_policy: DiskFullPolicy::DropNew,
                ram_ceiling_bytes: 0,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: crate::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert, so these test/config builders keep
                // the historical behavior (CoDel off, retry budget off, fire-and-forget ungoverned).
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap()
    }

    #[test]
    fn unsub_reclaims_a_caught_up_named_group_immediately() {
        // The Unsub interaction (#277): a connection that subscribes to a NAMED group, drains and
        // acks it (caught up, lease-free), then UNSUBs has that group reclaimed RIGHT NOW, freeing
        // its slot. A re-subscribe resumes at the head and redelivers nothing it had acked.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_evict(Arc::clone(&clock)));
        produce(&e, b"a");
        produce(&e, b"b");
        let mut s = connected_session(&e);
        // SUB to "orders", FLOW to drain both, then ACK both: the group is caught up and lease-free.
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Sub, b"orders"), &mut out)
            .unwrap();
        assert!(e.engine_mut().has_group("orders"), "SUB creates the group");
        let batch = fetch(&mut s, &e, 10);
        assert_eq!(batch.len(), 2, "both messages delivered to the named group");
        for (offset, generation) in &batch {
            ack_reply(&mut s, &e, AckOp::Ack, *offset, *generation);
        }
        let committed = e.engine_mut().committed_offset_in("orders");
        let flushed = e.engine_mut().flushed_offset();
        assert_eq!(committed, flushed, "caught up");
        // UNSUB: the now-idle, caught-up, lease-free named group is reclaimed immediately.
        out.clear();
        s.process(&e, &frame(FrameType::Unsub, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "UNSUB is acked");
        assert!(
            !e.engine_mut().has_group("orders"),
            "UNSUB reclaimed the caught-up, lease-free named group"
        );
        // Re-subscribe and produce one more: the re-created group resumes at the head and delivers
        // ONLY the new record, never the acked a/b (the never-lose-committed-position invariant).
        produce(&e, b"c");
        s.process(&e, &frame(FrameType::Sub, b"orders"), &mut out)
            .unwrap();
        let again = fetch(&mut s, &e, 10);
        assert_eq!(
            again.len(),
            1,
            "only the new record redelivers, nothing acked"
        );
        assert_eq!(
            again[0].0, 2,
            "resumes at the head (offset 2), not the log start"
        );
    }

    #[test]
    fn unsub_does_not_reclaim_a_group_with_an_unacked_in_flight_lease() {
        // A connection that drained a named group but did NOT ack still holds that delivery as an
        // in-flight lease in the engine; UNSUB must NOT reclaim the group while a lease is live, so
        // the in-flight bookkeeping (and the eventual redelivery after the timeout) is never dropped.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_evict(Arc::clone(&clock)));
        produce(&e, b"a");
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Sub, b"orders"), &mut out)
            .unwrap();
        let batch = fetch(&mut s, &e, 10);
        assert_eq!(batch.len(), 1, "the one message is delivered but NOT acked");
        // UNSUB without acking: the lease is still live in the engine, so the group is kept.
        out.clear();
        s.process(&e, &frame(FrameType::Unsub, b""), &mut out)
            .unwrap();
        assert!(
            e.engine_mut().has_group("orders"),
            "UNSUB must not reclaim a group with an in-flight lease"
        );
    }

    /// Encodes one at-least-once PUB frame carrying `payload`, for the pipelined-window tests
    /// (#450).
    fn pub_frame(payload: &[u8]) -> Vec<u8> {
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload,
            },
            &mut pub_body,
        )
        .unwrap();
        frame(FrameType::Pub, &pub_body)
    }

    /// Encodes one LEVEL-0 (QoS-0, fire-and-forget) PUB frame carrying `payload`, for the server-side
    /// batch-path tests (#775). The only difference from [`pub_frame`] is the fire-and-forget bit
    /// ([`PUB_FLAG_FIRE_AND_FORGET`], which `pub_ack_level` reads as [`AckLevel::NoAck`]), so the session
    /// routes it into the pass-scoped Level-0 batch instead of the parked at-least-once window.
    fn l0_pub_frame(payload: &[u8]) -> Vec<u8> {
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: true,
                payload,
            },
            &mut pub_body,
        )
        .unwrap();
        frame(FrameType::Pub, &pub_body)
    }

    #[test]
    fn pipelined_pubs_in_one_pass_reply_fifo_acks_in_frame_order() {
        // The pipelined window's WIRE contract (#450): N PUB frames in ONE input buffer get N
        // PubAcks with the assigned offsets in FRAME order, and a non-produce frame between them
        // (a Ping) gets its reply IN PLACE: the parked acks before it are released first, so the
        // reply order on the wire is exactly the frame order (the per-connection FIFO contract).
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let mut input = Vec::new();
        input.extend_from_slice(&pub_frame(b"a"));
        input.extend_from_slice(&pub_frame(b"b"));
        input.extend_from_slice(&frame(FrameType::Ping, b""));
        input.extend_from_slice(&pub_frame(b"c"));
        let mut out = Vec::new();
        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(progress.consumed, input.len(), "the whole pass consumed");
        let frames = decode_all(&out);
        let kinds: Vec<FrameType> = frames.iter().map(|(t, _)| *t).collect();
        assert_eq!(
            kinds,
            vec![
                FrameType::PubAck,
                FrameType::PubAck,
                FrameType::Pong,
                FrameType::PubAck
            ],
            "replies in frame order: the parked acks are released before the Pong"
        );
        let offsets: Vec<u64> = frames
            .iter()
            .filter(|(t, _)| *t == FrameType::PubAck)
            .map(|(_, body)| decode_pub_ack(body).unwrap().offset)
            .collect();
        assert_eq!(offsets, vec![0, 1, 2], "FIFO acks carry the FIFO offsets");
    }

    #[test]
    fn a_malformed_pub_mid_window_consumes_its_reply_slot_in_order() {
        // A mid-window rejection must not desync the pipelined reply stream (#450): the malformed
        // PUB's `Err` frame occupies ITS slot in the FIFO reply order (after the first produce's
        // ack, before the next produce's), so a pipelining client can map reply k to message k.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let mut input = Vec::new();
        input.extend_from_slice(&pub_frame(b"a"));
        // A PUB whose body is too short to decode: a typed, connection-preserving reject.
        input.extend_from_slice(&frame(FrameType::Pub, b""));
        input.extend_from_slice(&pub_frame(b"c"));
        let mut out = Vec::new();
        let progress = s.process(&e, &input, &mut out).unwrap();
        assert_eq!(progress.consumed, input.len());
        let frames = decode_all(&out);
        let kinds: Vec<FrameType> = frames.iter().map(|(t, _)| *t).collect();
        assert_eq!(
            kinds,
            vec![FrameType::PubAck, FrameType::Err, FrameType::PubAck],
            "the rejection's Err frame sits in its own reply slot, in frame order"
        );
        assert_eq!(decode_pub_ack(&frames[0].1).unwrap().offset, 0);
        assert_eq!(
            decode_pub_ack(&frames[2].1).unwrap().offset,
            1,
            "the rejected PUB appended nothing, so the next produce takes offset 1"
        );
    }

    /// A test-only [`EngineAccess`] wrapper over the REAL [`crate::actor::EngineHandle`] that opens
    /// the fault-fs sync gate the moment the LAST produce of the expected window has been
    /// SUBMITTED (#450). It is the determinism seam for the fewer-fsyncs-than-N proof: while the
    /// gate is closed the actor is provably parked inside the primer's covering fsync, so every
    /// windowed produce is queued in the channel by the time the gate opens, and the actor's next
    /// drain covers the WHOLE window with one `commit_batch`. No wall-clock sleep anywhere.
    struct GateOpeningHandle {
        inner: crate::actor::EngineHandle<ironbus_storage::fault::FaultFs<InMemoryFs>, ManualClock>,
        control: ironbus_storage::fault::FaultControl,
        /// Produces left before the gate opens; `Cell` suffices because a session drives its
        /// engine access from one thread.
        remaining: std::cell::Cell<usize>,
    }

    impl EngineAccess<ironbus_storage::fault::FaultFs<InMemoryFs>, ManualClock> for GateOpeningHandle {
        fn produce(
            &self,
            append: crate::actor::OwnedAppend,
        ) -> Result<ProduceOutcome, crate::actor::ActorGone> {
            self.inner.produce(append)
        }
        fn produce_submit(
            &self,
            append: crate::actor::OwnedAppend,
        ) -> Result<ProduceSubmission, crate::actor::ActorGone> {
            let submission = self.inner.produce_submit(append)?;
            let left = self.remaining.get().saturating_sub(1);
            self.remaining.set(left);
            if left == 0 {
                // The whole window is in the actor's channel: release the parked primer fsync.
                self.control.open_sync_gate();
            }
            Ok(submission)
        }
        fn with<R, J>(&self, job: J) -> Result<R, crate::actor::ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<ironbus_storage::fault::FaultFs<InMemoryFs>, ManualClock>) -> R
                + Send
                + 'static,
        {
            self.inner.with(job)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            self.inner.now_monotonic_nanos()
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            self.inner.consumer_credit_caps()
        }
    }

    #[test]
    fn a_pipelined_window_from_one_connection_group_commits_with_fewer_fsyncs_than_n() {
        // THE TEETH for the pipelined publish window (#450), at the WIRE/session layer over the
        // REAL append actor: N PUB frames pipelined into ONE process pass from ONE connection are
        // covered by ONE group-commit fsync (not N), every record durably lands, and the acks come
        // back as N correct FIFO PubAcks in frame order. Determinism: the sync gate parks the actor
        // on a primer produce's covering fsync; the GateOpeningHandle opens the gate only after the
        // session has SUBMITTED the whole window, so the actor's next drain provably sees all N.
        use crate::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};
        use ironbus_storage::fault::FaultFs;

        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let engine = Engine::open(fs, ManualClock::new(), test_config()).unwrap();
        let (handle, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);

        // Handshake BEFORE the gate closes (Connect never touches the actor's fsync path).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&handle, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        // Park the actor inside a primer produce's covering fsync: a provable barrier. Until the
        // gate opens the actor consumes NO further command, so the whole window below queues into
        // the channel and is drained as ONE batch (the same trick as the actor group-commit test).
        control.close_sync_gate();
        let primer = handle
            .produce_submit(crate::actor::OwnedAppend {
                timestamp_ms: 0,
                flags: 0,
                key: Bytes::new(),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"primer"),
                body_checksums: None,
                dedup: None,
                enqueue_monotonic_nanos: 0,
                fire_and_forget: false,
                ack_level: ironbus_proto::message::AckLevel::ServerAck,
            })
            .unwrap();
        control.wait_for_sync_gate_entered(1);

        // The pipelined window: N PUB frames in ONE input buffer, ONE process pass. The pass submits
        // all N (opening the gate on the last submission) and PARKS them. Since #1045 the pass no longer
        // block-awaits the window at its end — it releases only the ready front prefix and persists the
        // rest — so the acks are collected with an explicit `flush_all_parked_blocking`, exactly what
        // the connection loop does on a clean EOF or a would-block. The #450 teeth are unchanged: N
        // pipelined produces are still covered by ONE group-commit fsync and acked as N FIFO PubAcks.
        let n: u64 = 8;
        let mut input = Vec::new();
        for i in 0..n {
            input.extend_from_slice(&pub_frame(format!("m{i}").as_bytes()));
        }
        let before = control.sync_count();
        let window_handle = GateOpeningHandle {
            inner: handle.clone(),
            control: control.clone(),
            remaining: std::cell::Cell::new(usize::try_from(n).unwrap()),
        };
        let progress = s.process(&window_handle, &input, &mut out).unwrap();
        assert_eq!(progress.consumed, input.len(), "the whole window consumed");
        // Drain the persistent window (the gate is already open, so the actor group-commits all N and
        // the FIFO acks flush into `out` — combined with any the pass's ready-prefix already released).
        s.flush_all_parked_blocking(&handle, &mut out).unwrap();

        // The primer (awaited only now) and the window are all durable.
        assert!(matches!(primer.wait().unwrap(), ProduceOutcome::Appended(o) if o.get() == 0));

        // N CORRECT FIFO ACKS: one PubAck per PUB, in frame order, with the contiguous offsets
        // after the primer.
        let frames = decode_all(&out);
        assert_eq!(frames.len(), usize::try_from(n).unwrap());
        let offsets: Vec<u64> = frames
            .iter()
            .map(|(t, body)| {
                assert_eq!(*t, FrameType::PubAck);
                decode_pub_ack(body).unwrap().offset
            })
            .collect();
        assert_eq!(
            offsets,
            (1..=n).collect::<Vec<_>>(),
            "FIFO acks with contiguous offsets after the primer"
        );

        // FEWER FSYNCS THAN N: the primer's gated fsync plus ONE covering `commit_batch` for the
        // whole window. (The `before` snapshot was taken while the actor was parked, so the
        // primer's own sync is already counted; the delta is the window's.)
        let window_syncs = control.sync_count() - before;
        assert_eq!(
            window_syncs, 1,
            "the whole pipelined window was covered by ONE group-commit fsync, not {n}"
        );

        // Durability: every record (primer + window) is at or below the flushed head.
        let head = handle.with(|e| e.flushed_offset().get()).unwrap();
        assert_eq!(head, n + 1, "primer + window all durable");

        let _ = handle.shutdown();
        drop(handle);
        let _ = actor.join().unwrap();
    }

    #[test]
    fn overlap_a_second_pass_of_produces_is_in_flight_before_the_first_ack_1045() {
        // #1045 OVERLAP TEETH: a `process` pass no longer block-awaits its parked window at the pass
        // boundary, so ONE connection can submit batch N+1 while batch N's group-commit fdatasync is
        // still in flight — the single-connection ceiling this closes. Proven deterministically with the
        // fault-fs sync gate: park the actor inside a primer's fsync (gate closed), then run TWO
        // SEPARATE process passes of PUBs. Under the OLD block-at-pass-end design the FIRST pass would
        // hang inside its drain; under #1045 both passes RETURN with the actor still parked, so 2*BATCH
        // produces are in flight and ZERO acks have been written. Opening the gate then drains them as
        // 2*BATCH FIFO PubAcks under ONE covering fsync (group commit preserved).
        use crate::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};
        use ironbus_storage::fault::FaultFs;

        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let engine = Engine::open(fs, ManualClock::new(), test_config()).unwrap();
        let (handle, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);

        // Handshake before the gate closes (Connect never touches the fsync path).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&handle, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        // Park the actor inside a primer produce's covering fsync: a provable barrier. Until the gate
        // opens the actor consumes NO further command, so every windowed produce stays queued/parked.
        control.close_sync_gate();
        let primer = handle
            .produce_submit(crate::actor::OwnedAppend {
                timestamp_ms: 0,
                flags: 0,
                key: Bytes::new(),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"primer"),
                body_checksums: None,
                dedup: None,
                enqueue_monotonic_nanos: 0,
                fire_and_forget: false,
                ack_level: ironbus_proto::message::AckLevel::ServerAck,
            })
            .unwrap();
        control.wait_for_sync_gate_entered(1);
        let before = control.sync_count();

        // PASS 1: submit a batch of PUBs. The pass parks them and RETURNS without block-awaiting (the
        // actor is still parked in the primer fsync, so nothing is ready to release).
        let batch: u64 = 4;
        let mut pass1 = Vec::new();
        for i in 0..batch {
            pass1.extend_from_slice(&pub_frame(format!("a{i}").as_bytes()));
        }
        s.process(&handle, &pass1, &mut out).unwrap();
        assert!(
            out.is_empty(),
            "pass 1 wrote no ack — the batch's covering fsync is still gated"
        );
        assert_eq!(
            s.parked_len(),
            usize::try_from(batch).unwrap(),
            "pass 1's batch is parked, not block-awaited"
        );

        // PASS 2: submit a SECOND batch. This pass is only reachable because pass 1 did NOT block on its
        // window (the overlap). The window now spans BOTH passes with the actor still parked.
        let mut pass2 = Vec::new();
        for i in 0..batch {
            pass2.extend_from_slice(&pub_frame(format!("b{i}").as_bytes()));
        }
        s.process(&handle, &pass2, &mut out).unwrap();
        assert!(out.is_empty(), "pass 2 wrote no ack either — still gated");
        assert_eq!(
            s.parked_len(),
            usize::try_from(2 * batch).unwrap(),
            "MORE THAN ONE PASS's worth of produces are in flight before the first ack (the #1045 overlap)"
        );

        // Release the gate: the primer commits, then the actor drains the WHOLE 2*BATCH window and
        // covers it with ONE group-commit fsync. Drain: 2*BATCH FIFO PubAcks, contiguous offsets after
        // the primer.
        control.open_sync_gate();
        assert!(matches!(primer.wait().unwrap(), ProduceOutcome::Appended(o) if o.get() == 0));
        s.flush_all_parked_blocking(&handle, &mut out).unwrap();
        assert_eq!(s.parked_len(), 0, "the whole window drained");
        let offsets: Vec<u64> = decode_all(&out)
            .iter()
            .map(|(t, body)| {
                assert_eq!(*t, FrameType::PubAck);
                decode_pub_ack(body).unwrap().offset
            })
            .collect();
        assert_eq!(
            offsets,
            (1..=2 * batch).collect::<Vec<_>>(),
            "FIFO acks with contiguous offsets after the primer (order preserved across two passes)"
        );
        let window_syncs = control.sync_count() - before;
        assert_eq!(
            window_syncs,
            1,
            "both passes' produces group-committed under ONE fsync, not {}",
            2 * batch
        );

        let _ = handle.shutdown();
        drop(handle);
        let _ = actor.join().unwrap();
    }

    #[test]
    fn interleaved_produce_and_non_produce_frames_reply_in_frame_order_under_the_nonblocking_release_1045(
    ) {
        // #1045 + #917: with the non-blocking ready-prefix release, the wire reply order under
        // INTERLEAVED produce and non-produce frames must STILL be exactly the frame order. A
        // non-produce frame block-drains the full parked prefix before its own reply (a pong must come
        // after every prior produce ack), and the ready-prefix releases produces FIFO — so the replies
        // are frame-order no matter which path released each produce.
        use crate::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};

        let engine = Engine::open(InMemoryFs::new(), ManualClock::new(), test_config()).unwrap();
        let (handle, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&handle, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        // Interleave PUB, PING, PUB, PING in ONE buffer / ONE pass. Ending on a non-produce frame keeps
        // the pass deterministic: each PING's block-drain flushes the preceding PUB's ack before its
        // Pong, so `out` carries the full sequence in exact frame order.
        let mut input = Vec::new();
        input.extend_from_slice(&pub_frame(b"x0"));
        input.extend_from_slice(&frame(FrameType::Ping, b""));
        input.extend_from_slice(&pub_frame(b"x1"));
        input.extend_from_slice(&frame(FrameType::Ping, b""));
        s.process(&handle, &input, &mut out).unwrap();
        // Any produce still parked at the final pass boundary would be flushed by the connection loop;
        // do it explicitly (a no-op here, since the trailing PING already block-drained the window).
        s.flush_all_parked_blocking(&handle, &mut out).unwrap();

        let frames = decode_all(&out);
        let kinds: Vec<FrameType> = frames.iter().map(|(t, _)| *t).collect();
        assert_eq!(
            kinds,
            vec![
                FrameType::PubAck,
                FrameType::Pong,
                FrameType::PubAck,
                FrameType::Pong
            ],
            "interleaved replies are in exact frame order (FIFO #917 across the non-blocking release)"
        );
        assert_eq!(decode_pub_ack(&frames[0].1).unwrap().offset, 0);
        assert_eq!(
            decode_pub_ack(&frames[2].1).unwrap().offset,
            1,
            "the second produce takes the next offset — FIFO, no reorder"
        );

        let _ = handle.shutdown();
        drop(handle);
        let _ = actor.join().unwrap();
    }

    // -- #775: server-side Level-0 (QoS-0) batch-path ordering + buffer-pool tests ------------------
    //
    // The #755 tests were client-side only; these guard the SERVER side of the Level-0 batch path: the
    // session's flush-ordering discipline (the batch reaches the actor before any Level-1 produce or
    // non-produce op, and the MAX_PARKED cap-flush splits in order) and the #775 batch-buffer pool's
    // clear-on-reuse. The three ordering tests use a recording `EngineAccess` double so the session's
    // exact flush SEQUENCE is observed directly; the pool test uses a real actor (the pool lives on the
    // real handle).

    /// One recorded flush-path event the session drove on the [`L0OrderRecorder`] (#775), in call order.
    #[derive(Debug, PartialEq, Eq)]
    enum L0FlushEvent {
        /// A `produce_no_reply_batch` (a Level-0 batch flush), carrying the batched appends' payloads in
        /// order — so a test can assert both the split boundaries and the in-order, no-drop contents.
        Batch(Vec<Vec<u8>>),
        /// A `produce_submit` (an at-least-once produce), carrying its payload.
        Submit(Vec<u8>),
    }

    /// A recording [`EngineAccess`] double (#775) that captures the SEQUENCE of produce operations the
    /// session drives — every Level-0 `produce_no_reply_batch` and every at-least-once `produce_submit`,
    /// in call order — so a test can assert the session's flush-before-produce / flush-before-dispatch
    /// ordering and the `MAX_PARKED_PRODUCES` cap-flush split DIRECTLY, with no actor or fsync. It uses
    /// the DEFAULT (unpooled) `take_l0_buf`, so it exercises the session's flush logic independently of
    /// the buffer pool (which the real-actor pool test covers separately). `produce_submit` hands back a
    /// `Ready` outcome at the next monotonically-assigned offset, so a batched L0 run advances the offset
    /// the same as the actor would and a trailing L1 observes the offset AFTER every batched L0.
    struct L0OrderRecorder {
        events: std::cell::RefCell<Vec<L0FlushEvent>>,
        next_offset: std::cell::Cell<u64>,
    }

    impl L0OrderRecorder {
        fn new() -> Self {
            Self {
                events: std::cell::RefCell::new(Vec::new()),
                next_offset: std::cell::Cell::new(0),
            }
        }

        fn events(&self) -> Vec<L0FlushEvent> {
            self.events.borrow_mut().drain(..).collect()
        }
    }

    impl EngineAccess<InMemoryFs, ManualClock> for L0OrderRecorder {
        fn produce(&self, _append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
            // Never reached: `handle_pub` routes an at-least-once produce through `produce_submit` and a
            // Level-0 produce through `produce_no_reply_batch`.
            Ok(ProduceOutcome::Appended(Offset::new(0)))
        }
        fn produce_submit(&self, append: OwnedAppend) -> Result<ProduceSubmission, ActorGone> {
            self.events
                .borrow_mut()
                .push(L0FlushEvent::Submit(append.payload.to_vec()));
            let offset = self.next_offset.get();
            self.next_offset.set(offset + 1);
            Ok(ProduceSubmission::Ready(ProduceOutcome::Appended(
                Offset::new(offset),
            )))
        }
        fn produce_no_reply_batch(&self, appends: Vec<OwnedAppend>) -> Result<(), ActorGone> {
            // Record the batch as ONE event (do NOT fall through to the default's per-append fan-out):
            // this IS the coalesced Level-0 batch the session handed over.
            self.events.borrow_mut().push(L0FlushEvent::Batch(
                appends.iter().map(|a| a.payload.to_vec()).collect(),
            ));
            self.next_offset
                .set(self.next_offset.get() + appends.len() as u64);
            Ok(())
        }
        fn with<R, J>(&self, _job: J) -> Result<R, ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            // Unreached by the ordering tests (they use PING as the non-produce frame, which never
            // touches the engine); a call here would be a test-scenario bug, so fail loudly.
            Err(ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
    }

    #[test]
    fn a_level0_batch_flushes_before_a_level1_produce_in_the_same_pass_775() {
        // FLUSH-ORDERING (the `flush_level0`-before-`produce_submit` seam, session.rs handle_pub): a
        // Level-0 batch accumulated BEFORE an at-least-once produce in the SAME pass must reach the actor
        // FIRST, so the single total order holds (the earlier-decoded L0s are appended before the L1).
        // Observed directly: the recorder saw the whole L0 batch, THEN the L1 submit, and the L1 took the
        // offset AFTER every batched L0.
        let engine = L0OrderRecorder::new();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&engine, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        let mut input = Vec::new();
        input.extend_from_slice(&l0_pub_frame(b"a0"));
        input.extend_from_slice(&l0_pub_frame(b"a1"));
        input.extend_from_slice(&l0_pub_frame(b"a2"));
        input.extend_from_slice(&pub_frame(b"z")); // the at-least-once produce
        s.process(&engine, &input, &mut out).unwrap();
        s.flush_all_parked_blocking(&engine, &mut out).unwrap();

        assert_eq!(
            engine.events(),
            vec![
                L0FlushEvent::Batch(vec![b"a0".to_vec(), b"a1".to_vec(), b"a2".to_vec()]),
                L0FlushEvent::Submit(b"z".to_vec()),
            ],
            "the L0 batch is flushed to the actor BEFORE the L1 is submitted (single total order)"
        );
        // The L1's PubAck carries the offset AFTER the three batched L0s (offsets 0,1,2 → L1 = 3).
        let acks = decode_all(&out);
        assert_eq!(acks.len(), 1, "exactly the L1 acks (the L0s are no-ack)");
        assert_eq!(acks[0].0, FrameType::PubAck);
        assert_eq!(
            decode_pub_ack(&acks[0].1).unwrap().offset,
            3,
            "the L1 lands AFTER every batched L0"
        );
    }

    #[test]
    fn a_level0_batch_over_the_max_parked_cap_splits_into_in_order_batches_775() {
        // THE `MAX_PARKED_PRODUCES` CAP-FLUSH (session.rs, the `level0_pending.len() >= cap` flush): more
        // than one cap's worth of Level-0 produces in ONE pass cannot accumulate unbounded — the session
        // flushes at the cap and starts a fresh batch. Proven: the run splits into a first batch at
        // EXACTLY the cap and the remainder at end-of-pass, with the payloads still 0..N IN ORDER across
        // the split (no reorder, no drop).
        let engine = L0OrderRecorder::new();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&engine, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        let total = MAX_PARKED_PRODUCES + 5;
        let mut input = Vec::new();
        for i in 0..total {
            let tag = u32::try_from(i).expect("index fits in u32");
            input.extend_from_slice(&l0_pub_frame(&tag.to_le_bytes()));
        }
        s.process(&engine, &input, &mut out).unwrap();

        let events = engine.events();
        assert_eq!(
            events.len(),
            2,
            "the pass split into two in-order batches at the MAX_PARKED cap"
        );
        let (b0, b1) = match (&events[0], &events[1]) {
            (L0FlushEvent::Batch(b0), L0FlushEvent::Batch(b1)) => (b0, b1),
            other => panic!("expected two Batch events, got {other:?}"),
        };
        assert_eq!(
            b0.len(),
            MAX_PARKED_PRODUCES,
            "the first batch flushed at exactly the cap"
        );
        assert_eq!(b1.len(), 5, "the remainder flushed at end-of-pass");
        let seen: Vec<u32> = b0
            .iter()
            .chain(b1.iter())
            .map(|p| u32::from_le_bytes(p.as_slice().try_into().unwrap()))
            .collect();
        let expected: Vec<u32> = (0..u32::try_from(total).expect("total fits in u32")).collect();
        assert_eq!(
            seen, expected,
            "concatenated the two batches are the appends 0..N IN ORDER — no reorder, none dropped"
        );
    }

    #[test]
    fn a_non_produce_frame_flushes_the_level0_batch_before_it_dispatches_775() {
        // FLUSH-BEFORE-DISPATCH (session.rs, the `flush_level0` before `drain_parked` + `dispatch` for a
        // non-produce frame): a Level-0 batch accumulated BEFORE a non-produce frame (ack/flow/sub/ping)
        // must reach the actor FIRST, so the actor observes the earlier L0s before the non-produce op
        // (single total order). Proven with a PING mid-pass: the batch splits at the PING — the earlier
        // L0s flush as one batch BEFORE the dispatch, the trailing L0 flushes at end-of-pass. A missing
        // flush-before-dispatch would coalesce all three into ONE end-of-pass batch.
        let engine = L0OrderRecorder::new();
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&engine, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        let mut input = Vec::new();
        input.extend_from_slice(&l0_pub_frame(b"a0"));
        input.extend_from_slice(&l0_pub_frame(b"a1"));
        input.extend_from_slice(&frame(FrameType::Ping, b"")); // the non-produce frame
        input.extend_from_slice(&l0_pub_frame(b"a2"));
        s.process(&engine, &input, &mut out).unwrap();

        assert_eq!(
            engine.events(),
            vec![
                L0FlushEvent::Batch(vec![b"a0".to_vec(), b"a1".to_vec()]),
                L0FlushEvent::Batch(vec![b"a2".to_vec()]),
            ],
            "the pending L0 batch flushes BEFORE the non-produce frame dispatches (split at the PING)"
        );
        // The PING dispatched (its Pong is the only wire reply) — between the two batch flushes.
        let frames = decode_all(&out);
        assert_eq!(
            frames.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
            vec![FrameType::Pong],
            "the non-produce frame ran after the earlier L0s were flushed"
        );
    }

    #[test]
    fn the_level0_batch_buffer_is_cleared_before_reuse_across_flush_passes_775() {
        // THE #775 BATCH-BUFFER POOL's clear-on-reuse, over a REAL actor (the pool lives on the real
        // handle). Several flush passes, each a batch of Level-0 PUBs with pass-distinct payloads. A
        // `with` job between passes BARRIERS the actor: because it drains commands FIFO, by the time
        // `with` returns the actor has appended the pass's batch AND returned the drained buffer (cleared)
        // to the connection's pool — so the NEXT pass's `flush_level0` DETERMINISTICALLY reuses that
        // recycled buffer. If a reused buffer were NOT cleared, the next batch would replay the prior
        // pass's appends and the durable head would jump by more than that pass's count. Asserting
        // head == cumulative count after every pass proves the clear-on-reuse (no stale appends leak).
        use crate::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};

        let engine = Engine::open(InMemoryFs::new(), ManualClock::new(), test_config()).unwrap();
        let (handle, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&handle, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        let pass_sizes = [3usize, 2, 4, 1];
        let mut cumulative = 0u64;
        for (p, &k) in pass_sizes.iter().enumerate() {
            let mut input = Vec::new();
            for i in 0..k {
                input.extend_from_slice(&l0_pub_frame(format!("p{p}-{i}").as_bytes()));
            }
            s.process(&handle, &input, &mut out).unwrap();
            cumulative += k as u64;
            // Barrier + observe: the `with` job runs AFTER the pass's batch command (FIFO), so the
            // actor has appended the batch and returned the drained buffer to the pool before it runs.
            // `append_head` is the visible appended head (a no-ack L0 is not fsync'd, so read the
            // appended head, not the durable one). Exactly `cumulative` records were appended — a
            // recycled-but-uncleared buffer would have replayed a prior pass's appends and bumped the
            // head past `cumulative`.
            let head = handle.with(|e| e.append_head().get()).unwrap();
            assert_eq!(
                head, cumulative,
                "after pass {p} exactly {cumulative} records were appended — a reused batch buffer never \
                 replays a prior pass's appends (clear-on-reuse)"
            );
        }

        let _ = handle.shutdown();
        drop(handle);
        let _ = actor.join().unwrap();
    }

    /// A test [`EngineAccess`] that hands out PRE-BUILT pending produce submissions (#1045), so a test
    /// can control DETERMINISTICALLY when each parked produce's outcome becomes ready — exercising the
    /// persistent parked-window ring and its `MAX_PARKED_PRODUCES` cap without a real actor or fsync.
    /// `produce_submit` pops the next queued submission; the test drives readiness by sending on the
    /// matching [`std::sync::mpsc::SyncSender`] returned by [`ProduceSubmission::pending_for_test`].
    struct ScriptedSubmitEngine {
        submissions: std::cell::RefCell<VecDeque<ProduceSubmission>>,
    }

    impl ScriptedSubmitEngine {
        /// Builds `n` pending submissions, returning the engine and the per-submission senders (index-
        /// aligned): sending `ProduceOutcome::Appended(Offset::new(i))` on `senders[i]` makes the i-th
        /// produce observe as ready with offset `i`, so the released acks are FIFO-checkable.
        fn new(n: usize) -> (Self, Vec<std::sync::mpsc::SyncSender<ProduceOutcome>>) {
            let mut submissions = VecDeque::with_capacity(n);
            let mut senders = Vec::with_capacity(n);
            for _ in 0..n {
                let (submission, tx) = ProduceSubmission::pending_for_test();
                submissions.push_back(submission);
                senders.push(tx);
            }
            (
                Self {
                    submissions: std::cell::RefCell::new(submissions),
                },
                senders,
            )
        }
    }

    impl EngineAccess<InMemoryFs, ManualClock> for ScriptedSubmitEngine {
        fn produce(&self, _append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
            // Never reached: `handle_pub` routes an at-least-once produce through `produce_submit`.
            Ok(ProduceOutcome::Appended(Offset::new(0)))
        }
        fn produce_submit(&self, _append: OwnedAppend) -> Result<ProduceSubmission, ActorGone> {
            Ok(self
                .submissions
                .borrow_mut()
                .pop_front()
                .expect("scripted submission underflow"))
        }
        fn with<R, J>(&self, _job: J) -> Result<R, ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, ManualClock>) -> R + Send + 'static,
        {
            Err(ActorGone)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            0
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            (64, 0)
        }
    }

    #[test]
    fn the_persistent_parked_window_is_bounded_by_the_max_parked_cap_1045() {
        // #1045: the pipelined window is PERSISTENT (survives across passes) and BOUNDED at
        // `MAX_PARKED_PRODUCES` entries even when acks lag arrivals. First prove persistence + unbounded-
        // free accumulation up to just under the cap with NO outcomes released (deterministic, no
        // threads); then release every outcome from a background thread and drive the window PAST the
        // cap, so `enforce_parked_cap` (release-ready-prefix, then block-drain the front until under the
        // cap) keeps memory bounded while every ack is still delivered exactly once in FIFO order.
        let n = MAX_PARKED_PRODUCES + 4;
        let (engine, senders) = ScriptedSubmitEngine::new(n);
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&engine, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();

        // PASS 1 then PASS 2, one PUB each, no outcomes released: the window PERSISTS across passes.
        s.process(&engine, &pub_frame(b"p"), &mut out).unwrap();
        assert_eq!(s.parked_len(), 1, "pass 1's produce persists");
        s.process(&engine, &pub_frame(b"p"), &mut out).unwrap();
        assert_eq!(
            s.parked_len(),
            2,
            "pass 2's produce is ADDED to the persisted window (it survived the pass boundary)"
        );

        // PASS 3: fill to exactly MAX_PARKED_PRODUCES - 1, still no outcomes: accumulates the backlog up
        // to just under the cap WITHOUT blocking (the pass never block-awaits an un-fsync'd produce).
        let mut fill = Vec::new();
        for _ in 0..(MAX_PARKED_PRODUCES - 1 - 2) {
            fill.extend_from_slice(&pub_frame(b"p"));
        }
        s.process(&engine, &fill, &mut out).unwrap();
        assert_eq!(
            s.parked_len(),
            MAX_PARKED_PRODUCES - 1,
            "the persistent window holds the whole un-acked backlog, just under the cap"
        );
        assert!(
            out.is_empty(),
            "nothing acked yet — no outcome has been released"
        );

        // Release every outcome from a background thread (in submission order), so the cap's front
        // block-drain never wedges. Then feed the remaining PUBs so the window CROSSES the cap: the pass
        // hits `enforce_parked_cap`, which keeps `parked` bounded at MAX_PARKED_PRODUCES.
        let sender_thread = std::thread::spawn(move || {
            for (i, tx) in senders.into_iter().enumerate() {
                let _ = tx.send(ProduceOutcome::Appended(Offset::new(i as u64)));
            }
        });
        let mut rest = Vec::new();
        for _ in 0..(n - (MAX_PARKED_PRODUCES - 1)) {
            rest.extend_from_slice(&pub_frame(b"p"));
        }
        s.process(&engine, &rest, &mut out).unwrap();
        // Flush any straggler the pass could not yet release (an outcome the background thread had not
        // sent when the pass ended); block-awaits it, so the window ends empty.
        s.flush_all_parked_blocking(&engine, &mut out).unwrap();
        sender_thread.join().unwrap();
        assert_eq!(
            s.parked_len(),
            0,
            "the whole window drained after the cap crossing"
        );

        // Every one of the N produces acked EXACTLY ONCE, in FIFO offset order 0..N — no loss, no
        // reorder, across the cap-enforcing block drains.
        let offsets: Vec<u64> = decode_all(&out)
            .iter()
            .map(|(t, body)| {
                assert_eq!(*t, FrameType::PubAck);
                decode_pub_ack(body).unwrap().offset
            })
            .collect();
        assert_eq!(
            offsets,
            (0..n as u64).collect::<Vec<_>>(),
            "N FIFO PubAcks — the cap bounded the window without dropping or reordering an ack"
        );
    }

    // --- Ack-level server accept-path (#495) ------------------------------------------------------

    /// Builds a PUB body with an EXPLICIT raw flags byte, so a test can set the ack-level field
    /// (#494/#495) that the safe `encode_pub` does not emit (it derives only the dedup + faf bits).
    /// Hand-rolls the historical PUB layout: `flags(u8) + timestamp_ms(u64 LE) + key(u16len) +
    /// headers(u16len) + payload`, with no dedup block (so the layout is byte-for-byte a default
    /// publish, only the `flags` byte carries the level bits).
    fn pub_body_with_flags(flags: u8, payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.push(flags);
        body.extend_from_slice(&0u64.to_le_bytes()); // timestamp_ms
        body.extend_from_slice(&0u16.to_le_bytes()); // key len 0
        body.extend_from_slice(&0u16.to_le_bytes()); // headers len 0
        body.extend_from_slice(payload);
        body
    }

    /// Connects a session over a `DirectEngine` and returns the (session, engine, out) tuple ready for
    /// a PUB, so the ack-level routing tests share the handshake boilerplate.
    fn connected_direct() -> (Session, DirectEngine<InMemoryFs, ManualClock>, Vec<u8>) {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        (s, e, out)
    }

    #[test]
    fn level1_is_unchanged_acks_after_the_fsync_with_the_record_durable() {
        // LEVEL 1 (#495) is TODAY's behavior EXACTLY: a default publish (no faf bit, no level bit)
        // decodes as Level 1 and is answered by a `PubAck` carrying the assigned offset, AFTER the
        // covering group-commit fsync made the record durable (I2). This is the byte-identical path.
        let (mut s, e, mut out) = connected_direct();
        s.process(
            &e,
            &frame(FrameType::Pub, &pub_body_with_flags(0, b"l1")),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::PubAck, "Level 1 acks with a PubAck");
        assert_eq!(body, 0u64.to_le_bytes(), "the PubAck carries offset 0");
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the L1 record is durable before the ack (I2)"
        );
    }

    #[test]
    fn level0_via_the_fire_and_forget_bit_gets_no_frame_and_appends() {
        // LEVEL 0 (#495) via the CANONICAL fire-and-forget encoding (an old faf publish IS a Level-0
        // publish): NO PubAck (no frame at all), and the record is still appended durably (the no-reply
        // path appends on the single-writer storage, it just never acks).
        let (mut s, e, mut out) = connected_direct();
        let body = pub_body_with_flags(PUB_FLAG_FIRE_AND_FORGET, b"l0-faf");
        s.process(&e, &frame(FrameType::Pub, &body), &mut out)
            .unwrap();
        assert!(
            out.is_empty(),
            "a Level-0 (faf) publish gets NO frame: {out:?}"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the L0 record is appended durably even though it is never acked"
        );
    }

    #[test]
    fn level0_via_the_level_bit_gets_no_frame_and_appends() {
        // LEVEL 0 (#495) via the LEVEL-BIT encoding (raw ack-level value 1, distinct from the faf bit):
        // it must behave IDENTICALLY to the faf encoding — no frame, record appended. This proves the
        // server derives Level-0-ness from `pub_ack_level` (which folds both encodings), not just the
        // faf bit, so a level-bit Level-0 client is the generalized fire-and-forget path.
        let (mut s, e, mut out) = connected_direct();
        // Raw level value 1 in the ack-level field (the level-bit Level-0 alias), faf bit CLEAR.
        let flags = 1u8 << PUB_FLAG_ACK_LEVEL_SHIFT;
        assert_eq!(
            flags & PUB_FLAG_FIRE_AND_FORGET,
            0,
            "this encoding does NOT set the faf bit"
        );
        let body = pub_body_with_flags(flags, b"l0-levelbit");
        s.process(&e, &frame(FrameType::Pub, &body), &mut out)
            .unwrap();
        assert!(
            out.is_empty(),
            "a Level-0 (level-bit) publish gets NO frame, exactly like the faf encoding: {out:?}"
        );
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the level-bit L0 record is appended durably even though it is never acked"
        );
    }

    /// A tenant's messages are in a stream of its own, and only those of the default stream are confirmed by a consumer.
    /// So the broker says no, instead of letting the producer wait. A producer without a tenant is not concerned.
    #[test]
    fn a_tenant_hears_that_no_consumer_confirms_its_messages() {
        let auth = mt_auth(&[(b"acme-token", &[Scope::Publish], "acme")], &[]);
        let e = DirectEngine::new(engine());
        let mut s = mt_session(&e, &auth, 1, b"acme-token", false);
        for (level, expected) in [(2, FrameType::Err), (1, FrameType::PubAck)] {
            let flags = level << PUB_FLAG_ACK_LEVEL_SHIFT;
            let publish = frame(FrameType::Pub, &pub_body_with_flags(flags, b"message"));
            let mut out = Vec::new();
            s.process(&e, &publish, &mut out).unwrap();
            assert_eq!(one_response(&out).0, expected, "{level}");
            let stored = u64::from(expected == FrameType::PubAck);
            assert_eq!(e.engine_mut().stream_head("acme").get(), stored, "{level}");
        }
    }

    #[test]
    fn level2_gets_the_same_ack_as_level1() {
        // The confirmation by a consumer comes later, in a frame of its own (#497).
        let (mut s, e, mut out) = connected_direct();
        // Raw level value 2 in the ack-level field (the Level-2 encoding).
        let flags = 2u8 << PUB_FLAG_ACK_LEVEL_SHIFT;
        let body = pub_body_with_flags(flags, b"l2");
        s.process(&e, &frame(FrameType::Pub, &body), &mut out)
            .unwrap();
        let (ty, ack_body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::PubAck,
            "a Level-2 publish is acked when its message is durable"
        );
        assert_eq!(ack_body, 0u64.to_le_bytes(), "the PubAck carries offset 0");
        assert_eq!(
            e.engine_mut().flushed_offset().get(),
            1,
            "the message is durable before the ack (I2)"
        );
    }

    // -----------------------------------------------------------------------
    // #489 batch-pull FETCH: the amortized twin of the per-record Flow path.
    // -----------------------------------------------------------------------

    /// Builds a Fetch request frame body from its fields (the wire a client's `fetch_batch` sends).
    fn fetch_frame(max_records: u32, max_bytes: u64, expires_ms: u64, no_wait: bool) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_fetch(
            &ironbus_proto::message::FetchBody {
                max_records,
                max_bytes,
                expires_ms,
                no_wait,
            },
            &mut body,
        );
        frame(FrameType::Fetch, &body)
    }

    #[test]
    fn batch_fetch_delivers_the_same_records_and_leases_as_n_per_record_polls() {
        // THE core #489 contract: a single batch fetch delivers EXACTLY the records (offsets AND lease
        // generations) that N successive per-record Flow(1) polls would, leasing each one the same way.
        // Two identical engines, two fresh sessions: one drained by a batch fetch, the other by N
        // per-record polls. The delivered (offset, generation) sequences must be byte-for-byte equal.
        const N: u8 = 6;

        // The batch path.
        let e_batch = DirectEngine::new(engine());
        for i in 0..N {
            produce(&e_batch, &[i; 8]);
        }
        let mut s_batch = connected_session(&e_batch);
        let mut out_batch = Vec::new();
        s_batch
            .process(
                &e_batch,
                &fetch_frame(u32::from(N), 0, 0, false),
                &mut out_batch,
            )
            .unwrap();
        let batch_tokens = delivered_tokens(&out_batch);

        // The per-record path: N successive Flow(1) calls on an identical fresh engine/session.
        let e_poll = DirectEngine::new(engine());
        for i in 0..N {
            produce(&e_poll, &[i; 8]);
        }
        let mut s_poll = connected_session(&e_poll);
        let mut poll_tokens = Vec::new();
        for _ in 0..N {
            let mut out = Vec::new();
            s_poll
                .process(
                    &e_poll,
                    &frame(FrameType::Flow, &1u32.to_le_bytes()),
                    &mut out,
                )
                .unwrap();
            poll_tokens.extend(delivered_tokens(&out));
        }

        assert_eq!(
            batch_tokens, poll_tokens,
            "the batch fetch delivers the same (offset, generation) sequence as N per-record polls"
        );
        assert_eq!(
            batch_tokens.len(),
            usize::from(N),
            "all {N} records delivered"
        );
        // The batch terminates with exactly one FlowEnd whose count equals the deliveries (same wire
        // terminator as the Flow path).
        let frames = decode_all(&out_batch);
        let flow_ends: Vec<_> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::FlowEnd)
            .collect();
        assert_eq!(flow_ends.len(), 1, "exactly one FlowEnd terminator");
        assert_eq!(
            u32::from_le_bytes(flow_ends[0].1.as_slice().try_into().unwrap()),
            u32::from(N),
            "the FlowEnd count equals the delivered records"
        );
    }

    #[test]
    fn batch_fetch_preserves_at_least_once_an_unacked_batch_redelivers() {
        // At-least-once: a fetched-but-unacked record stays leased and REDELIVERS after the lease
        // expires, exactly as a per-record poll does. The batch is an amortization, not a fire-and-forget.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        produce(&e, b"x");
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 0, false), &mut out)
            .unwrap();
        let first = delivered_tokens(&out);
        assert_eq!(first.len(), 1, "the one record is delivered");
        assert_eq!(
            e.engine_mut().committed_offset().get(),
            0,
            "an unacked fetched record does NOT advance the committed cursor"
        );

        // Expire the lease (visibility + hard cap are tiny in engine_with), then re-fetch: the unacked
        // record redelivers (at-least-once), with a FRESH lease generation.
        clock.advance_monotonic_nanos(10_000);
        let mut out2 = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 0, false), &mut out2)
            .unwrap();
        let redelivered = delivered_tokens(&out2);
        assert_eq!(redelivered.len(), 1, "the unacked record redelivers");
        assert_eq!(redelivered[0].0, first[0].0, "same offset redelivers");
    }

    #[test]
    fn batch_fetch_acking_a_delivered_record_commits_it_like_a_poll() {
        // A record delivered by a batch fetch is leased identically: acking it (with the lease
        // generation the fetch carried) commits it, proving the lease the batch hands out is the SAME
        // fencing lease the per-record poll hands out.
        let e = DirectEngine::new(engine());
        produce(&e, b"a");
        produce(&e, b"b");
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 0, false), &mut out)
            .unwrap();
        let tokens = delivered_tokens(&out);
        assert_eq!(tokens.len(), 2);
        // Ack the first delivered record with the generation the FETCH carried.
        let ack = AckBody {
            offset: tokens[0].0,
            generation: tokens[0].1,
            op: AckOp::Ack,
            delay_ms: 0,
        };
        let mut body = Vec::new();
        encode_ack(&ack, &mut body);
        out.clear();
        s.process(&e, &frame(FrameType::Ack, &body), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out),
            (FrameType::AckStatus, vec![1]),
            "the fetch-leased record commits on ack"
        );
        assert_eq!(e.engine_mut().committed_offset().get(), 1);
    }

    #[test]
    fn batch_fetch_max_records_bounds_the_batch() {
        // max_records caps the batch below what is available: 10 records present, max_records = 3.
        let e = DirectEngine::new(engine());
        for i in 0..10u8 {
            produce(&e, &[i; 4]);
        }
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(3, 0, 0, false), &mut out)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out).len(),
            3,
            "max_records bounds the batch to 3 of the 10 available"
        );
    }

    #[test]
    fn batch_fetch_max_bytes_bounds_the_batch_with_a_floor_of_one() {
        // max_bytes caps the batch with EXACTLY the per-record byte-budget semantics (#275): the check
        // is BEFORE each poll, so the in-flight total may overshoot the cap by at most one record (the
        // standard credit semantics the per-record Flow path also uses). Each record's lease size is
        // key+headers+payload (here just the 4-byte payload). With max_bytes = 4, after the first record
        // in-flight bytes reach 4 (>= the cap), so the batch stops at exactly 1.
        let e = DirectEngine::new(engine());
        for i in 0..5u8 {
            produce(&e, &[i; 4]);
        }
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(10, 4, 0, false), &mut out)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out).len(),
            1,
            "max_bytes (with the floor-of-one and the at-most-one overshoot) bounds the batch to one record"
        );

        // A single record larger than the whole budget is STILL delivered (the floor-of-one prevents a
        // wedge), exactly the per-consumer byte-budget floor.
        let e2 = DirectEngine::new(engine());
        produce(&e2, &[0xff; 64]);
        let mut s2 = connected_session(&e2);
        let mut out2 = Vec::new();
        s2.process(&e2, &fetch_frame(10, 8, 0, false), &mut out2)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out2).len(),
            1,
            "the floor-of-one delivers a single over-budget record"
        );
    }

    #[test]
    fn batch_fetch_no_wait_returns_immediately_with_whatever_is_ready() {
        // no_wait returns what is ready right now (a single drain pass): with 2 records available and a
        // generous max_records, all ready records come back, and an empty queue returns an empty batch
        // (just the FlowEnd terminator) without waiting.
        let e = DirectEngine::new(engine());
        produce(&e, b"a");
        produce(&e, b"b");
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 1_000, true), &mut out)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out).len(),
            2,
            "no_wait returns the 2 ready records immediately"
        );

        // A second no_wait fetch on the now-empty (all leased) queue returns nothing but the terminator.
        let mut out2 = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 1_000, true), &mut out2)
            .unwrap();
        let frames = decode_all(&out2);
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::Deliver),
            "no_wait on a drained queue delivers nothing: {frames:?}"
        );
        assert_eq!(
            frames.last().map(|(ty, _)| *ty),
            Some(FrameType::FlowEnd),
            "no_wait still terminates with FlowEnd"
        );
    }

    #[test]
    fn batch_fetch_expires_bounds_work_not_which_records_are_delivered() {
        // The `expires` deadline bounds the WORK a drain may do, never WHICH records a ready queue yields:
        // the engine poll is non-blocking, so no record arrives mid-call to be missed, and under the
        // deterministic ManualClock the clock does not tick mid-call, so a generous deadline delivers the
        // whole ready batch. (This is the property #489 relies on for the same-records-as-poll argument:
        // the deadline is a work cap, not a selection filter.)
        let e = DirectEngine::new(engine());
        for i in 0..4u8 {
            produce(&e, &[i; 4]);
        }
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 60_000, false), &mut out)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out).len(),
            4,
            "a generous deadline does not cut a ready batch short"
        );
    }

    #[test]
    fn batch_fetch_respects_the_per_consumer_credit_ceiling() {
        // The negotiated per-consumer credit ceiling binds the batch even past max_records: an undersized
        // ceiling caps the batch, and held (unacked) leases reduce the remaining credit, so a batch never
        // over-delivers past the ceiling (the same guard the per-record Flow path enforces).
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        for i in 0..20u8 {
            produce(&e, &[i; 4]);
        }
        // Connect requesting a small credit of 3 (the negotiation clamps to min(request, cap)).
        let mut s = Session::new();
        let mut out = Vec::new();
        let mut connect_body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: Some(3),
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: false,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut connect_body,
        );
        s.process(&e, &frame(FrameType::Connect, &connect_body), &mut out)
            .unwrap();
        out.clear();
        // A generous max_records still cannot exceed the negotiated ceiling of 3.
        s.process(&e, &fetch_frame(100, 0, 0, false), &mut out)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out).len(),
            3,
            "the per-consumer credit ceiling of 3 bounds the batch, not max_records=100"
        );
        // Those 3 are held unacked, so remaining credit is 0: a second fetch (before any ack/expiry)
        // delivers nothing, proving the ceiling is enforced across the in-flight set, never over-delivered.
        out.clear();
        s.process(&e, &fetch_frame(100, 0, 0, false), &mut out)
            .unwrap();
        assert_eq!(
            delivered_tokens(&out).len(),
            0,
            "a saturated consumer (3/3 held) gets an empty batch"
        );
    }

    #[test]
    fn batch_fetch_rejects_a_malformed_body_without_dropping_the_connection() {
        // A malformed Fetch body is a typed Err reply, never a panic, and the session stays open.
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let mut out = Vec::new();
        // A 1-byte body with a bogus version cannot decode.
        s.process(&e, &frame(FrameType::Fetch, &[9u8]), &mut out)
            .expect("the session stays open after a malformed fetch");
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    #[test]
    fn batch_fetch_before_connect_is_rejected() {
        // A Fetch before Connect is rejected (the same guard as Flow), and the session stays open.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &fetch_frame(10, 0, 0, false), &mut out)
            .expect("the session stays open");
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    // -------- Level-2 produce-confirm (#497) --------

    /// Produces ONE message at the given ack level through `s` and returns the `PubAck` offset (`None`
    /// for a non-acking level). The ack-level field is stamped into the PUB flags exactly as the wire
    /// carries it, so the server routes it by `pub_ack_level`.
    fn pub_at_level<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
        level: AckLevel,
        payload: &[u8],
    ) -> Option<u64> {
        let flags = match level {
            AckLevel::NoAck => PUB_FLAG_FIRE_AND_FORGET,
            AckLevel::ServerAck => 0,
            AckLevel::ServerAndClientAck => 2 << PUB_FLAG_ACK_LEVEL_SHIFT,
        };
        let mut body = Vec::new();
        encode_pub(
            &PubBody {
                flags,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload,
            },
            &mut body,
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Pub, &body), &mut out)
            .unwrap();
        decode_all(&out)
            .into_iter()
            .find(|(ty, _)| *ty == FrameType::PubAck)
            .map(|(_, b)| decode_pub_ack(&b).unwrap().offset)
    }

    /// Drives one producer pass on `s` (a Ping) and returns every `ProduceConfirm` (offset, status)
    /// flushed onto the wire for that connection.
    fn drain_confirms<C: Clock + Clone + 'static>(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, C>,
    ) -> Vec<(u64, u8)> {
        let mut out = Vec::new();
        s.process(e, &frame(FrameType::Ping, b""), &mut out)
            .unwrap();
        decode_all(&out)
            .into_iter()
            .filter(|(ty, _)| *ty == FrameType::ProduceConfirm)
            .map(|(_, b)| {
                let c = ironbus_proto::message::decode_produce_confirm(&b)
                    .expect("9-byte confirm body");
                (c.offset, c.status)
            })
            .collect()
    }

    #[test]
    fn an_l2_produce_is_confirmed_when_a_consumer_acks_it() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        // Producer and consumer are two sessions over the same engine (distinct member ids).
        let mut producer = Session::with_member_id(MemberId::new(1));
        let mut consumer = Session::with_member_id(MemberId::new(2));
        let mut out = Vec::new();
        producer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        consumer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();

        // L2 produce: the durability PubAck returns the offset.
        let offset = pub_at_level(&mut producer, &e, AckLevel::ServerAndClientAck, b"l2").unwrap();
        // No confirm yet (no consumer has acked).
        assert!(drain_confirms(&mut producer, &e).is_empty());

        // The consumer flows and acks the record in the DESIGNATED (default) group.
        out.clear();
        consumer
            .process(&e, &frame(FrameType::Flow, &4u32.to_le_bytes()), &mut out)
            .unwrap();
        let toks = delivered_tokens(&out);
        let (off, generation) = *toks.iter().find(|(o, _)| *o == offset).expect("delivered");
        assert_eq!(
            ack_reply(&mut consumer, &e, AckOp::Ack, off, generation),
            vec![1]
        );

        // The producer's next pass carries the CONSUMED ProduceConfirm for the offset.
        let confirms = drain_confirms(&mut producer, &e);
        assert_eq!(
            confirms,
            vec![(offset, produce_confirm_status::CONSUMED)],
            "the L2 confirm fires on the consumer ack"
        );
        // Drained: a second pass yields nothing.
        assert!(drain_confirms(&mut producer, &e).is_empty());
    }

    /// A broker that leads the default partition of a cluster (#719): a real engine behind a gate that the
    /// test moves.
    struct GatedEngine {
        engine: DirectEngine<InMemoryFs, Arc<ManualClock>>,
        /// Enough replicas have every message before this offset.
        committed: std::cell::Cell<u64>,
        /// What `committed` becomes when the session waits for the replicas.
        committed_after_a_wait: std::cell::Cell<u64>,
        /// The reply that the gate withholds, and its offset.
        withheld: std::cell::RefCell<Option<(u64, Vec<u8>)>>,
        /// The longest wait that the session has asked for.
        longest_wait: std::cell::Cell<Duration>,
    }

    impl GatedEngine {
        fn new() -> GatedEngine {
            let clock = Arc::new(ManualClock::new());
            GatedEngine {
                engine: DirectEngine::new(engine_with(clock, 5)),
                committed: std::cell::Cell::new(0),
                committed_after_a_wait: std::cell::Cell::new(0),
                withheld: std::cell::RefCell::new(None),
                longest_wait: std::cell::Cell::new(Duration::ZERO),
            }
        }

        fn withheld_offset(&self) -> Option<u64> {
            self.withheld.borrow().as_ref().map(|(offset, _)| *offset)
        }
    }

    impl EngineAccess<InMemoryFs, Arc<ManualClock>> for GatedEngine {
        fn produce(&self, append: OwnedAppend) -> Result<ProduceOutcome, ActorGone> {
            self.engine.produce(append)
        }
        fn with<R, J>(&self, job: J) -> Result<R, ActorGone>
        where
            R: Send + 'static,
            J: FnOnce(&mut Engine<InMemoryFs, Arc<ManualClock>>) -> R + Send + 'static,
        {
            self.engine.with(job)
        }
        fn now_monotonic_nanos(&self) -> u64 {
            self.engine.now_monotonic_nanos()
        }
        fn consumer_credit_caps(&self) -> (u32, u64) {
            self.engine.consumer_credit_caps()
        }
        fn has_client_ack_gate(&self) -> bool {
            true
        }
        fn client_ack_disposition(
            &self,
            _member: MemberId,
            offset: u64,
            reply_bytes: Vec<u8>,
        ) -> Option<crate::cluster::dataplane::AckDisposition> {
            use crate::cluster::dataplane::AckDisposition;
            if offset < self.committed.get() {
                return Some(AckDisposition::WriteNow(reply_bytes));
            }
            let before = self.withheld.replace(Some((offset, reply_bytes)));
            assert_eq!(before, None, "one produce at a time");
            Some(AckDisposition::Parked)
        }
        fn next_client_ack(&self, _member: MemberId, patience: Duration) -> Option<Vec<u8>> {
            self.longest_wait.set(self.longest_wait.get().max(patience));
            if !patience.is_zero() {
                let reported = self.committed_after_a_wait.get();
                self.committed.set(self.committed.get().max(reported));
            }
            if self.withheld_offset()? >= self.committed.get() {
                return None;
            }
            self.withheld.take().map(|(_, reply)| reply)
        }
        fn drop_client_acks(&self, _member: MemberId) {
            self.withheld.take();
        }
    }

    /// What a pass writes, in short.
    fn replies(out: &[u8]) -> Vec<String> {
        let short = |(ty, body): (FrameType, Vec<u8>)| match ty {
            FrameType::PubAck => format!("ack {}", decode_pub_ack(&body).unwrap().offset),
            FrameType::Err => match ironbus_proto::err::decode_err_body(&body).code {
                Some(code) => format!("{code:?}"),
                None => "error".to_string(),
            },
            FrameType::ProduceConfirm => "confirm".to_string(),
            other => format!("{other:?}"),
        };
        decode_all(out).into_iter().map(short).collect()
    }

    /// A connected producer on a broker whose replicas have not reported anything.
    fn gated_producer() -> (Session, GatedEngine) {
        let engine = GatedEngine::new();
        let mut producer = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        producer
            .process(&engine, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        (producer, engine)
    }

    fn pass(s: &mut Session, engine: &GatedEngine, frames: &[Vec<u8>]) -> Vec<String> {
        let mut out = Vec::new();
        s.process(engine, &frames.concat(), &mut out).unwrap();
        replies(&out)
    }

    #[test]
    fn replies_keep_the_order_of_the_requests_while_an_ack_is_withheld() {
        let (mut producer, engine) = gated_producer();
        let nothing: [&str; 0] = [];
        // A pass with nothing but produces never waits. The gate only gets the first one.
        let sent = [pub_frame(b"a"), pub_frame(b"b")];
        assert_eq!(pass(&mut producer, &engine, &sent), nothing);
        assert_eq!(
            (producer.parked_len(), engine.withheld_offset()),
            (2, Some(0))
        );
        assert_eq!(engine.longest_wait.get(), Duration::ZERO);

        // Neither the error for a refused produce nor the answer to a ping may overtake their acks.
        engine.committed_after_a_wait.set(3);
        let refused = frame(FrameType::Pub, b"");
        let sent = [refused, pub_frame(b"c"), frame(FrameType::Ping, b"")];
        assert_eq!(
            pass(&mut producer, &engine, &sent),
            ["ack 0", "ack 1", "error", "ack 2", "Pong"]
        );
        assert!(engine.longest_wait.get() <= QUORUM_ACK_LIMIT);
    }

    #[test]
    fn a_withheld_ack_goes_out_without_another_request() {
        let (mut producer, engine) = gated_producer();
        pass(&mut producer, &engine, &[pub_frame(b"a"), pub_frame(b"b")]);

        // What the connection loop does while the client is silent. It must soon get back to its socket, and
        // the time limit does not start again.
        let submitted = producer.parked[0].submitted;
        assert!(submitted.is_some());
        let mut out = Vec::new();
        producer
            .drain_one_parked_blocking(&engine, &mut out)
            .unwrap();
        assert_eq!((out.len(), producer.parked_len()), (0, 2));
        assert_eq!(engine.longest_wait.get(), QUORUM_ACK_POLL);
        assert_eq!(producer.parked[0].submitted, submitted);

        engine.committed.set(2);
        producer
            .drain_one_parked_blocking(&engine, &mut out)
            .unwrap();
        assert_eq!(replies(&out), ["ack 0", "ack 1"]);
        assert!(!producer.has_parked());
    }

    #[test]
    fn a_produce_that_too_few_replicas_confirm_gets_an_error_in_time() {
        let (mut producer, engine) = gated_producer();
        pass(&mut producer, &engine, &[pub_frame(b"a"), pub_frame(b"b")]);
        let submitted = Instant::now().checked_sub(QUORUM_ACK_LIMIT).unwrap();
        producer.parked[0].submitted = Some(submitted);

        let nothing: [Vec<u8>; 0] = [];
        assert_eq!(pass(&mut producer, &engine, &nothing), ["NotEnoughIsr"]);
        // The gate forgets its reply, which would otherwise answer the next produce.
        assert_eq!(
            (producer.parked_len(), engine.withheld_offset()),
            (1, Some(1))
        );
        engine.committed.set(2);
        assert_eq!(pass(&mut producer, &engine, &nothing), ["ack 1"]);
    }

    #[test]
    fn a_client_that_stops_sending_still_gets_its_replies() {
        let (mut producer, engine) = gated_producer();
        pass(&mut producer, &engine, &[pub_frame(b"a"), pub_frame(b"b")]);
        // The second one is out of time already.
        let submitted = Instant::now().checked_sub(QUORUM_ACK_LIMIT_CLOSED);
        producer.parked[1].submitted = submitted;
        engine.committed_after_a_wait.set(1);

        let mut out = Vec::new();
        producer
            .flush_all_parked_blocking(&engine, &mut out)
            .unwrap();
        assert_eq!(replies(&out), ["ack 0", "NotEnoughIsr"]);
        assert!(engine.longest_wait.get() <= QUORUM_ACK_LIMIT_CLOSED);
        assert_eq!((producer.parked_len(), engine.withheld_offset()), (0, None));
    }

    #[test]
    fn a_confirm_does_not_come_before_the_ack_of_its_produce() {
        let (mut producer, engine) = gated_producer();
        let level_2 = pub_body_with_flags(2 << PUB_FLAG_ACK_LEVEL_SHIFT, b"a");
        pass(&mut producer, &engine, &[frame(FrameType::Pub, &level_2)]);

        // A consumer is faster than the replicas.
        let mut consumer = Session::with_member_id(MemberId::new(2));
        let mut out = Vec::new();
        for (ty, body) in [
            (FrameType::Connect, Vec::new()),
            (FrameType::Flow, 1u32.to_le_bytes().to_vec()),
        ] {
            consumer
                .process(&engine.engine, &frame(ty, &body), &mut out)
                .unwrap();
        }
        let (offset, generation) = delivered_tokens(&out)[0];
        ack_reply(
            &mut consumer,
            &engine.engine,
            AckOp::Ack,
            offset,
            generation,
        );

        let nothing: [&str; 0] = [];
        assert_eq!(pass(&mut producer, &engine, &[pub_frame(b"b")]), nothing);
        assert_eq!(pass(&mut producer, &engine, &[pub_frame(b"c")]), nothing);
        // It does not wait for the acks of later produces, or a busy producer would never get it.
        engine.committed.set(1);
        assert_eq!(
            pass(&mut producer, &engine, &[pub_frame(b"d")]),
            ["ack 0", "confirm"]
        );
        assert_eq!(
            (producer.parked_len(), engine.withheld_offset()),
            (3, Some(1))
        );
    }

    #[test]
    fn an_l1_produce_registers_no_confirm() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut producer = Session::with_member_id(MemberId::new(1));
        let mut consumer = Session::with_member_id(MemberId::new(2));
        let mut out = Vec::new();
        producer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        consumer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // A Level-1 produce: the unchanged at-least-once PubAck path, NO confirm registered.
        let offset = pub_at_level(&mut producer, &e, AckLevel::ServerAck, b"l1").unwrap();
        out.clear();
        consumer
            .process(&e, &frame(FrameType::Flow, &4u32.to_le_bytes()), &mut out)
            .unwrap();
        let (off, generation) = *delivered_tokens(&out)
            .iter()
            .find(|(o, _)| *o == offset)
            .expect("delivered");
        ack_reply(&mut consumer, &e, AckOp::Ack, off, generation);
        // No ProduceConfirm is ever produced for an L1 publish (L0/L1 byte-for-byte unchanged).
        assert!(
            drain_confirms(&mut producer, &e).is_empty(),
            "L1 never registers an L2 confirm"
        );
        assert_eq!(
            e.engine_mut().confirm_group(),
            "",
            "the designated confirm group defaults to the unnamed group"
        );
    }

    #[test]
    fn an_unacked_l2_produce_times_out() {
        let clock = Arc::new(ManualClock::new());
        // The default confirm TTL is large; drive a short one directly on the registry semantics by
        // advancing the clock past the configured TTL. The registry uses DEFAULT_CONFIRM_TTL_NANOS.
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut producer = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        producer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let offset = pub_at_level(&mut producer, &e, AckLevel::ServerAndClientAck, b"l2").unwrap();
        // Advance well past the default TTL, then drive the produce/commit tick (a fresh L1 produce
        // by another path) so the timeout sweep runs.
        clock.advance_monotonic_nanos(ironbus_core::confirm::DEFAULT_CONFIRM_TTL_NANOS + 1);
        produce(&e, b"tick"); // a commit_batch runs the L2 timeout sweep
        let confirms = drain_confirms(&mut producer, &e);
        assert_eq!(
            confirms,
            vec![(offset, produce_confirm_status::TIMED_OUT)],
            "an L2 confirm no consumer acks within the TTL times out"
        );
    }

    #[test]
    fn an_l2_produce_dead_lettered_before_any_ack_is_terminated() {
        let clock = Arc::new(ManualClock::new());
        // max_deliver = 1: the first redelivery dead-letters the poison record.
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 1));
        let mut producer = Session::with_member_id(MemberId::new(1));
        let mut consumer = Session::with_member_id(MemberId::new(2));
        let mut out = Vec::new();
        producer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        consumer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let offset =
            pub_at_level(&mut producer, &e, AckLevel::ServerAndClientAck, b"poison").unwrap();

        // Deliver once (attempt 1), let the lease expire, then re-poll: attempt 2 > max_deliver(1)
        // dead-letters it WITHOUT any ack.
        out.clear();
        consumer
            .process(&e, &frame(FrameType::Flow, &4u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(delivered_tokens(&out).iter().any(|(o, _)| *o == offset));
        clock.advance_monotonic_nanos(1_000); // past the visibility window + hard cap
        out.clear();
        consumer
            .process(&e, &frame(FrameType::Flow, &4u32.to_le_bytes()), &mut out)
            .unwrap();
        // The dead-letter terminal fires a DEAD_LETTERED confirm to the producer.
        let confirms = drain_confirms(&mut producer, &e);
        assert_eq!(
            confirms,
            vec![(offset, produce_confirm_status::DEAD_LETTERED)],
            "a dead-letter before any ack terminates the L2 confirm"
        );
    }

    #[test]
    fn a_producer_disconnect_drops_its_pending_l2_confirms() {
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        let mut producer = Session::with_member_id(MemberId::new(7));
        let mut out = Vec::new();
        producer
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let offset = pub_at_level(&mut producer, &e, AckLevel::ServerAndClientAck, b"l2").unwrap();
        assert_eq!(
            e.engine_mut().drain_l2_confirms(MemberId::new(7)).len(),
            0,
            "nothing ready yet (no consumer acked)"
        );
        // The producer disconnects: the connection cleanup drops its registry entries.
        e.engine_mut().drop_l2_confirms(MemberId::new(7));
        // Even committing past the offset now fires nothing for the gone producer.
        produce(&e, b"x");
        e.engine_mut().ack_in(
            "",
            &ironbus_core::lease::LeaseToken {
                offset: Offset::new(offset),
                generation: 0,
            },
        );
        assert!(
            e.engine_mut()
                .drain_l2_confirms(MemberId::new(7))
                .is_empty(),
            "a disconnected producer's confirms are dropped, never delivered"
        );
    }

    // =================================================================================
    // #585 (V2-M2-I9): subject->stream binding + subject-addressed pub/sub OVER THE WIRE.
    // A streams-capable client BindSubjects a pattern, then publishes/subscribes BY SUBJECT
    // and the broker resolves single-home (fail-closed) through the connection's resolve cache.
    // The explicit-stream-id (#588) and default verbs are unchanged.
    // =================================================================================

    /// A Connect body that advertises the streams capability (#588/#585): required to use the
    /// subject-addressed verbs (they are gated on the negotiated `understands_streams`).
    fn streams_connect_body() -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: true,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
            },
            &mut body,
        );
        body
    }

    /// A level-1 (server-ack) `PubBody` carrying `payload`, the body shared by Pub/PubTo/PubSubject.
    fn pub_body(payload: &[u8]) -> Vec<u8> {
        let mut b = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                payload,
                dedup: None,
                fire_and_forget: false,
            },
            &mut b,
        )
        .unwrap();
        b
    }

    /// Connects a streams-capable session against a fresh direct engine.
    fn connect_streams() -> (DirectEngine<InMemoryFs, ManualClock>, Session, Vec<u8>) {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &streams_connect_body()),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
        out.clear();
        (e, s, out)
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn partition_wire_declare_produce_and_addressed_consume_end_to_end() {
        // #693 THE wire end-to-end: a `StreamDeclare` carrying the additive `partition_count = 2` backs
        // "orders" with a `PartitionedStream`; keyed produce routes each key to `xxh3_64(key) % 2`; a
        // `SubTo` carrying the additive partition selector `Some(1)` binds partition 1, and a `Flow`
        // delivers ONLY partition-1 records (never partition 0's), which ack to partition 1's own cursor.
        let (e, mut s, mut out) = connect_streams();
        let pc = ironbus_core::partition::PartitionCount::new(2).unwrap();

        // Declare P=2 over the wire.
        let mut declare = Vec::new();
        ironbus_proto::message::encode_stream_declare(
            &ironbus_proto::message::StreamDeclareBody {
                stream_id: b"orders",
                partition_count: 2,
                priority: false,
            },
            &mut declare,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::StreamDeclare, &declare), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "partitioned declare is acked"
        );
        out.clear();
        assert_eq!(e.engine_mut().partition_count_of("orders"), Some(pc));

        // Two records keyed to partition 1, plus one keyed to partition 0 (to prove isolation).
        let key1 = (0..10_000u32)
            .map(|n| format!("k{n}").into_bytes())
            .find(|k| ironbus_core::partition::partition_for_key(k, pc).get() == 1)
            .expect("a key routing to partition 1");
        let key0 = (0..10_000u32)
            .map(|n| format!("z{n}").into_bytes())
            .find(|k| ironbus_core::partition::partition_for_key(k, pc).get() == 0)
            .expect("a key routing to partition 0");
        for p in [&b"first"[..], b"second"] {
            e.engine_mut()
                .produce_in_stream(
                    "orders",
                    &Append {
                        timestamp_ms: 0,
                        flags: RecordFlags::EMPTY,
                        key: &key1,
                        headers: b"",
                        payload: p,
                    },
                )
                .unwrap();
        }
        e.engine_mut()
            .produce_in_stream(
                "orders",
                &Append {
                    timestamp_ms: 0,
                    flags: RecordFlags::EMPTY,
                    key: &key0,
                    headers: b"",
                    payload: b"other",
                },
            )
            .unwrap();

        // SubTo partition 1 over the wire (additive selector).
        let mut sub = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                ephemeral: false,
                stream_id: b"orders",
                group: b"w",
                partition: Some(1),
            },
            &mut sub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubTo, &sub), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "partition-addressed SubTo is acked"
        );
        out.clear();

        // Flow: partition 1 delivers ONLY its own two records, never partition 0's "other".
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"first".to_vec(), b"second".to_vec()],
            "the partition-1 consumer sees only partition-1 records over the wire"
        );

        // Ack every delivered record; each routes to partition 1's OWN durable cursor (status 1).
        for (ty, body) in decode_all(&out) {
            if ty != FrameType::Deliver {
                continue;
            }
            let d = decode_deliver(&body).unwrap();
            let mut ack = Vec::new();
            encode_ack(
                &AckBody {
                    offset: d.offset,
                    generation: d.generation,
                    op: AckOp::Ack,
                    delay_ms: 0,
                },
                &mut ack,
            );
            let mut aout = Vec::new();
            s.process(&e, &frame(FrameType::Ack, &ack), &mut aout)
                .unwrap();
            let (aty, abody) = one_response(&aout);
            assert_eq!(aty, FrameType::AckStatus);
            assert_eq!(abody, vec![1u8], "the partition ack committed");
        }
        out.clear();

        // Nothing more to deliver on partition 1 (all acked); its cursor advanced independently.
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "no more partition-1 records after ack"
        );
        assert_eq!(
            e.engine_mut()
                .committed_offset_in_partition("orders", 1, "w")
                .get(),
            2,
            "partition 1's cursor committed both its records"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn priority_wire_declare_produce_and_consume_high_first_end_to_end() {
        // #553 THE wire end-to-end: a `StreamDeclare` carrying `priority = true`, `partition_count = 3`
        // backs "jobs" with a PRIORITY-mode stream; `PubTo`s carrying the additive priority byte route
        // to their lane; a WHOLE-stream `SubTo` binds the priority consume path, and a `Flow` delivers
        // HIGHEST-PRIORITY FIRST over the wire; each ack routes back to the right lane (status 1).
        let (e, mut s, mut out) = connect_streams();

        // Declare priority mode with 3 levels over the wire.
        let mut declare = Vec::new();
        ironbus_proto::message::encode_stream_declare(
            &ironbus_proto::message::StreamDeclareBody {
                stream_id: b"jobs",
                partition_count: 3,
                priority: true,
            },
            &mut declare,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::StreamDeclare, &declare), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "priority declare acked"
        );
        out.clear();
        assert!(e.engine_mut().is_priority_stream("jobs"));

        // A LANE-addressed SubTo on a priority stream is REJECTED (consume it as a whole).
        let mut lane_sub = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                ephemeral: false,
                stream_id: b"jobs",
                group: b"w",
                partition: Some(0),
            },
            &mut lane_sub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubTo, &lane_sub), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a lane-addressed subscribe on a priority stream is rejected"
        );
        out.clear();

        // Publish at interleaved priorities over the wire (0 = lowest, 2 = highest).
        let pubto = |priority: u8, payload: &[u8]| -> Vec<u8> {
            let mut p = Vec::new();
            ironbus_proto::message::encode_pub_to(
                &ironbus_proto::message::PubToBody {
                    stream_id: b"jobs",
                    priority,
                    pub_body: &pub_body(payload),
                },
                &mut p,
            )
            .unwrap();
            frame(FrameType::PubTo, &p)
        };
        for f in [
            pubto(0, b"lo"),
            pubto(2, b"hi-a"),
            pubto(1, b"mid"),
            pubto(2, b"hi-b"),
        ] {
            s.process(&e, &f, &mut out).unwrap();
            assert_eq!(
                one_response(&out).0,
                FrameType::PubAck,
                "priority publish acked"
            );
            out.clear();
        }

        // WHOLE-stream SubTo (no partition selector) binds the priority consume path.
        let mut sub = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                ephemeral: false,
                stream_id: b"jobs",
                group: b"w",
                partition: None,
            },
            &mut sub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubTo, &sub), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "whole-stream SubTo acked"
        );
        out.clear();

        // Flow: the two highest-priority records first (in produce order), then mid, then lo.
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![
                b"hi-a".to_vec(),
                b"hi-b".to_vec(),
                b"mid".to_vec(),
                b"lo".to_vec(),
            ],
            "the priority consumer sees highest-priority records first over the wire"
        );

        // Ack every delivered record; each composite offset routes back to its own lane (status 1).
        for (ty, body) in decode_all(&out) {
            if ty != FrameType::Deliver {
                continue;
            }
            let d = decode_deliver(&body).unwrap();
            let mut ack = Vec::new();
            encode_ack(
                &AckBody {
                    offset: d.offset,
                    generation: d.generation,
                    op: AckOp::Ack,
                    delay_ms: 0,
                },
                &mut ack,
            );
            let mut aout = Vec::new();
            s.process(&e, &frame(FrameType::Ack, &ack), &mut aout)
                .unwrap();
            let (aty, abody) = one_response(&aout);
            assert_eq!(aty, FrameType::AckStatus);
            assert_eq!(abody, vec![1u8], "the priority ack committed to its lane");
        }
        out.clear();

        // Nothing more to deliver (all lanes drained + acked).
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "no more records after every lane is acked"
        );
    }

    #[test]
    fn bind_publish_and_subscribe_by_subject_end_to_end_over_the_wire() {
        // THE wire end-to-end: BindSubject "order.>" -> "orders"; PubSubject "order.us.created"
        // resolves single-home and lands in "orders" (a PubAck comes back); then a SubSubject on a
        // literal subject covered by the binding resolves to "orders" and a Flow delivers the record.
        let (e, mut s, mut out) = connect_streams();

        // BIND "order.>" to "orders".
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"orders",
                pattern: b"order.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "bind acknowledged");
        out.clear();

        // PUBLISH BY SUBJECT -> PubAck at offset 0 in "orders".
        let mut pubsub = Vec::new();
        ironbus_proto::message::encode_pub_subject(
            &ironbus_proto::message::PubSubjectBody {
                subject: b"order.us.created",
                pub_body: &pub_body(b"hello"),
            },
            &mut pubsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::PubSubject, &pubsub), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::PubAck, "publish-by-subject is acked");
        assert_eq!(decode_pub_ack(&body).unwrap().offset, 0);
        out.clear();
        // The record landed in "orders" (the bound stream), NOT the default stream.
        assert_eq!(e.engine_mut().stream_head("orders").get(), 1);
        assert_eq!(e.engine_mut().stream_head("").get(), 0);

        // SUBSCRIBE BY SUBJECT (a literal the binding covers) -> Ok, then a Flow delivers the record.
        let mut subsub = Vec::new();
        ironbus_proto::message::encode_sub_subject(
            &ironbus_proto::message::SubSubjectBody {
                subject: b"order.us.created",
                group: b"workers",
                filter_mode: 0,
            },
            &mut subsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubSubject, &subsub), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "subscribe-by-subject resolved"
        );
        out.clear();
        // A Flow on the subject-bound subscription delivers the record off "orders".
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        let delivers: Vec<_> = frames
            .iter()
            .filter(|(t, _)| *t == FrameType::Deliver)
            .collect();
        assert_eq!(
            delivers.len(),
            1,
            "the subject-resolved consumer got the record: {frames:?}"
        );
        assert_eq!(decode_deliver(&delivers[0].1).unwrap().payload, b"hello");
    }

    #[test]
    fn publish_to_an_unbound_subject_is_a_typed_err_over_the_wire_not_a_silent_drop() {
        // THE beat over NATS, on the wire: a PubSubject to a subject with NO binding gets a typed Err
        // (fail-closed), NOT a PubAck-and-silent-discard. Nothing is written.
        let (e, mut s, mut out) = connect_streams();
        let mut pubsub = Vec::new();
        ironbus_proto::message::encode_pub_subject(
            &ironbus_proto::message::PubSubjectBody {
                subject: b"telemetry.cpu",
                pub_body: &pub_body(b"x"),
            },
            &mut pubsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::PubSubject, &pubsub), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "an unbound subject is a typed Err, never a silent drop"
        );
        assert!(
            String::from_utf8_lossy(&body).contains("no stream is bound"),
            "the reject names the cause: {}",
            String::from_utf8_lossy(&body)
        );
        // No silent drop: the default stream got nothing.
        assert_eq!(e.engine_mut().stream_head("").get(), 0);
    }

    #[test]
    fn publish_to_an_ambiguous_subject_is_a_typed_err_over_the_wire() {
        // A subject bound to TWO streams is AmbiguousSubject (single-home) on the wire.
        let (e, mut s, mut out) = connect_streams();
        for (stream, pattern) in [
            (&b"orders"[..], &b"order.>"[..]),
            (&b"audit"[..], &b"order.us.*"[..]),
        ] {
            let mut bind = Vec::new();
            ironbus_proto::message::encode_bind_subject(
                &ironbus_proto::message::BindSubjectBody {
                    stream_id: stream,
                    pattern,
                },
                &mut bind,
            )
            .unwrap();
            s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
                .unwrap();
            assert_eq!(one_response(&out).0, FrameType::Ok);
            out.clear();
        }
        let mut pubsub = Vec::new();
        ironbus_proto::message::encode_pub_subject(
            &ironbus_proto::message::PubSubjectBody {
                subject: b"order.us.created",
                pub_body: &pub_body(b"x"),
            },
            &mut pubsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::PubSubject, &pubsub), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        assert!(
            String::from_utf8_lossy(&body).contains("resolves to 2 bound streams"),
            "the ambiguous reject names the count: {}",
            String::from_utf8_lossy(&body)
        );
    }

    #[test]
    fn a_bind_change_invalidates_the_connection_resolve_cache_no_stale_routing() {
        // A connection publishes by subject (caching the route), then a SECOND bind makes the subject
        // ambiguous. The connection's NEXT publish must see the change (a typed AmbiguousSubject Err),
        // proving the per-connection resolve cache was invalidated by the bind's generation bump — no
        // stale single-route. (This is the wire-level proof of the cache-invalidation property.)
        let (e, mut s, mut out) = connect_streams();
        let bind = |stream: &[u8], pattern: &[u8]| {
            let mut b = Vec::new();
            ironbus_proto::message::encode_bind_subject(
                &ironbus_proto::message::BindSubjectBody {
                    stream_id: stream,
                    pattern,
                },
                &mut b,
            )
            .unwrap();
            b
        };
        let pub_subject = || {
            let mut p = Vec::new();
            ironbus_proto::message::encode_pub_subject(
                &ironbus_proto::message::PubSubjectBody {
                    subject: b"order.us.created",
                    pub_body: &pub_body(b"x"),
                },
                &mut p,
            )
            .unwrap();
            p
        };

        // Bind "order.>" -> "orders", publish (caches the single-home route to "orders").
        s.process(
            &e,
            &frame(FrameType::BindSubject, &bind(b"orders", b"order.>")),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::PubSubject, &pub_subject()), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAck,
            "first publish routed"
        );
        out.clear();

        // SECOND bind: "audit" also binds a pattern covering the subject -> now ambiguous.
        s.process(
            &e,
            &frame(FrameType::BindSubject, &bind(b"audit", b"order.us.*")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        out.clear();

        // The SAME connection's next publish of the SAME subject now sees the AMBIGUITY (cache dropped
        // its stale single-route via the generation guard) — a typed Err, not a stale PubAck.
        s.process(&e, &frame(FrameType::PubSubject, &pub_subject()), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "the bind change invalidated the cached route"
        );
        assert!(String::from_utf8_lossy(&body).contains("resolves to 2 bound streams"));
    }

    #[test]
    fn the_subject_verbs_are_refused_without_the_streams_capability() {
        // An old client (no understands_streams) is REFUSED the subject verbs with a typed Err, never
        // the new behavior — so it can only use the default-stream verbs, byte-for-byte unchanged.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        // Connect WITHOUT the streams capability.
        s.process(
            &e,
            &frame(FrameType::Connect, &gap_marker_connect_body()),
            &mut out,
        )
        .unwrap();
        out.clear();
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"orders",
                pattern: b"order.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        assert!(String::from_utf8_lossy(&body).contains("not negotiated"));
    }

    // =================================================================================
    // #594 (V2-M2): per-subject FILTERED consumer on the DEFAULT stream over the wire.
    // A client advertises the filter + gap-marker capabilities, binds a broad pattern to the
    // default stream, publishes an interleaved multi-subject stream, then a filtered SubSubject
    // delivers ONLY matching records with ONE coalesced GapMarker(reason=FILTERED) per skipped run.
    // =================================================================================

    /// A Connect body advertising the streams, gap-marker, AND subject-filter capabilities (#594):
    /// required to use a filtered `SubSubject` and to observe the `GapMarker(reason=FILTERED)` frames.
    fn filtered_connect_body() -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: true,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: true,
                understands_compressed_delivery: false,
                wants_subject_filter: true,
            },
            &mut body,
        );
        body
    }

    /// Connects a filter-capable session against a fresh direct engine (#594).
    fn connect_filtered() -> (DirectEngine<InMemoryFs, ManualClock>, Session, Vec<u8>) {
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &filtered_connect_body()),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
        out.clear();
        (e, s, out)
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn subject_filtered_consumer_delivers_only_matches_with_coalesced_gap_markers_over_the_wire() {
        let (e, mut s, mut out) = connect_filtered();
        // Bind a broad pattern to the DEFAULT stream ("") so several subjects can be published there.
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"",
                pattern: b"msg.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "bind to default stream"
        );
        out.clear();

        // Build a PubSubject frame for a subject+payload (pure, no borrows).
        let ps = |subject: &[u8], payload: &[u8]| -> Vec<u8> {
            let mut p = Vec::new();
            ironbus_proto::message::encode_pub_subject(
                &ironbus_proto::message::PubSubjectBody {
                    subject,
                    pub_body: &pub_body(payload),
                },
                &mut p,
            )
            .unwrap();
            frame(FrameType::PubSubject, &p)
        };
        // Publish an INTERLEAVED multi-subject stream on the default stream (offsets 0..6):
        // MATCH, non, plain (no subject -> non-matching by D2), MATCH, non, MATCH.
        for f in [
            ps(b"msg.orders.a", b"A"), // 0 MATCH
            ps(b"msg.audit.x", b"X"),  // 1 non-match
        ] {
            s.process(&e, &f, &mut out).unwrap();
            assert_eq!(one_response(&out).0, FrameType::PubAck);
            out.clear();
        }
        // A plain Pub (NO subject) lands in the default stream and is non-matching by D2.
        s.process(&e, &frame(FrameType::Pub, &pub_body(b"P")), &mut out)
            .unwrap(); // 2 plain
        out.clear();
        for f in [
            ps(b"msg.orders.b", b"B"), // 3 MATCH
            ps(b"msg.audit.y", b"Y"),  // 4 non-match
            ps(b"msg.orders.c", b"C"), // 5 MATCH
        ] {
            s.process(&e, &f, &mut out).unwrap();
            assert_eq!(one_response(&out).0, FrameType::PubAck);
            out.clear();
        }
        assert_eq!(
            e.engine_mut().committed_offset_in("").get(),
            0,
            "the default group has not consumed yet"
        );

        // FILTERED subscribe: bind the pattern `msg.orders.*` as the group filter (filter_mode = 1).
        let mut subsub = Vec::new();
        ironbus_proto::message::encode_sub_subject(
            &ironbus_proto::message::SubSubjectBody {
                subject: b"msg.orders.*",
                group: b"w",
                filter_mode: 1,
            },
            &mut subsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubSubject, &subsub), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "filtered subscribe accepted"
        );
        out.clear();
        assert_eq!(
            e.engine_mut().subject_filter_in_stream("", "w"),
            Some("msg.orders.*"),
            "the pattern became the group filter"
        );

        // A Flow drains the filtered subscription: only the matching subjects are delivered, with ONE
        // coalesced GapMarker(reason=FILTERED) per run of skipped offsets.
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        let payloads: Vec<Vec<u8>> = frames
            .iter()
            .filter(|(t, _)| *t == FrameType::Deliver)
            .map(|(_, b)| decode_deliver(b).unwrap().payload.to_vec())
            .collect();
        assert_eq!(
            payloads,
            vec![b"A".to_vec(), b"B".to_vec(), b"C".to_vec()],
            "only records whose subject matched were delivered: {frames:?}"
        );
        let markers: Vec<_> = frames
            .iter()
            .filter(|(t, _)| *t == FrameType::GapMarker)
            .map(|(_, b)| ironbus_proto::message::decode_gap_marker(b).unwrap())
            .collect();
        assert_eq!(
            markers.len(),
            2,
            "ONE coalesced gap marker per skipped run: {frames:?}"
        );
        assert!(
            markers
                .iter()
                .all(|m| m.reason == ironbus_proto::message::gap_reason::FILTERED),
            "each skip marker carries reason FILTERED"
        );
        assert_eq!((markers[0].from, markers[0].to), (1, 3), "first run [1,3)");
        assert_eq!((markers[1].from, markers[1].to), (4, 5), "second run [4,5)");
        // The delivered matches (0, 3, 5) are in-flight (leased, awaiting the consumer's ack, the push
        // path); the SKIPPED offsets (1, 2, 4) were committed-past by the filter, so the counter
        // accounts exactly the three skips. (The durable cursor advance + restart survival is proven
        // end-to-end in the engine-level `a_subject_filtered_group_..._survives_restart` test.)
        assert_eq!(
            e.engine_mut().counters().filtered,
            3,
            "three offsets filtered"
        );
    }

    #[test]
    fn a_filtered_sub_subject_without_the_capability_is_fail_closed_rejected_over_the_wire() {
        // A streams-capable client that did NOT advertise wants_subject_filter is REFUSED a filtered
        // SubSubject with a typed Err — an old client can never be silently placed in filtered mode.
        let (e, mut s, mut out) = connect_streams(); // streams but NOT subject-filter
        let mut subsub = Vec::new();
        ironbus_proto::message::encode_sub_subject(
            &ironbus_proto::message::SubSubjectBody {
                subject: b"msg.orders.*",
                group: b"w",
                filter_mode: 1,
            },
            &mut subsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubSubject, &subsub), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "a filtered subscribe without the capability is rejected"
        );
        assert!(String::from_utf8_lossy(&body).contains("not negotiated"));
        assert_eq!(
            e.engine_mut().subject_filter_in_stream("", "w"),
            None,
            "no filter was bound on the rejected subscribe"
        );
    }

    #[test]
    fn a_wildcard_in_a_published_subject_is_rejected_over_the_wire() {
        // The publish side is LITERAL-only: a wildcard in a PUBLISHED subject is rejected by
        // `Subject::parse_literal` (fail-closed), never stored, even for a filter-capable client.
        let (e, mut s, mut out) = connect_filtered();
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"",
                pattern: b"msg.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        out.clear();
        let mut p = Vec::new();
        ironbus_proto::message::encode_pub_subject(
            &ironbus_proto::message::PubSubjectBody {
                subject: b"msg.*", // a WILDCARD on the publish side
                pub_body: &pub_body(b"x"),
            },
            &mut p,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::PubSubject, &p), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a wildcard in a published subject is rejected"
        );
        assert_eq!(
            e.engine_mut().stream_head("").get(),
            0,
            "nothing was published"
        );
    }

    // =================================================================================
    // #594-B (V2-M2): per-subject FILTERED consumer on a NAMED stream over the wire. A client binds a
    // wildcard subtree to a NAMED stream, publishes an interleaved multi-subject stream there, then a
    // filtered SubSubject (`orders.*`) single-home-resolves the covering NAMED stream and delivers ONLY
    // matching records with ONE coalesced GapMarker(reason=FILTERED) per skipped run — the named-stream
    // twin of the #594-A default-stream wire test.
    // =================================================================================

    #[test]
    #[allow(clippy::too_many_lines)]
    fn a_named_stream_filtered_consumer_delivers_only_matches_with_coalesced_gap_markers_over_the_wire(
    ) {
        let (e, mut s, mut out) = connect_filtered();
        // Bind the subtree `orders.>` to the NAMED stream "orders" (this also DECLARES it). Every
        // `orders.*`/`orders.*.*` publish now single-homes to "orders".
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"orders",
                pattern: b"orders.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "bind to named stream");
        out.clear();

        // A PubSubject frame builder (subject-addressed -> resolves to "orders" via the binding).
        let ps = |subject: &[u8], payload: &[u8]| -> Vec<u8> {
            let mut p = Vec::new();
            ironbus_proto::message::encode_pub_subject(
                &ironbus_proto::message::PubSubjectBody {
                    subject,
                    pub_body: &pub_body(payload),
                },
                &mut p,
            )
            .unwrap();
            frame(FrameType::PubSubject, &p)
        };
        // Publish an INTERLEAVED multi-subject stream on the NAMED stream (offsets 0..6 on "orders"):
        // MATCH, non (3-token), plain PubTo (no subject -> non-matching by D2), MATCH, non, MATCH.
        for f in [
            ps(b"orders.a", b"A"),       // 0 MATCH
            ps(b"orders.audit.x", b"X"), // 1 non-match (3 tokens)
        ] {
            s.process(&e, &f, &mut out).unwrap();
            assert_eq!(one_response(&out).0, FrameType::PubAck);
            out.clear();
        }
        // An explicit-id PubTo to "orders" lands there with NO subject -> non-matching by D2.
        let mut pubto = Vec::new();
        ironbus_proto::message::encode_pub_to(
            &ironbus_proto::message::PubToBody {
                stream_id: b"orders",
                priority: 0,
                pub_body: &pub_body(b"P"),
            },
            &mut pubto,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::PubTo, &pubto), &mut out)
            .unwrap(); // 2 subject-less
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        for f in [
            ps(b"orders.b", b"B"),       // 3 MATCH
            ps(b"orders.audit.y", b"Y"), // 4 non-match
            ps(b"orders.c", b"C"),       // 5 MATCH
        ] {
            s.process(&e, &f, &mut out).unwrap();
            assert_eq!(one_response(&out).0, FrameType::PubAck);
            out.clear();
        }
        assert_eq!(
            e.engine_mut().stream_head("orders").get(),
            6,
            "all six landed on the named stream"
        );
        assert_eq!(
            e.engine_mut().stream_head("").get(),
            0,
            "the default stream is untouched"
        );

        // FILTERED subscribe: pattern `orders.*`, filter_mode = 1. It single-home-resolves the covering
        // NAMED stream ("orders") and binds the filter on THAT stream's group.
        let mut subsub = Vec::new();
        ironbus_proto::message::encode_sub_subject(
            &ironbus_proto::message::SubSubjectBody {
                subject: b"orders.*",
                group: b"w",
                filter_mode: 1,
            },
            &mut subsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubSubject, &subsub), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "filtered named subscribe accepted"
        );
        out.clear();
        assert_eq!(
            e.engine_mut().subject_filter_in_stream("orders", "w"),
            Some("orders.*"),
            "the pattern became the NAMED stream group's filter"
        );
        assert_eq!(
            e.engine_mut().subject_filter_in_stream("", "w"),
            None,
            "the DEFAULT stream group was NOT bound a filter (the divert went to the named stream)"
        );

        // A Flow drains the filtered NAMED subscription: only the matching subjects are delivered, with
        // ONE coalesced GapMarker(reason=FILTERED) per run of skipped offsets.
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        let frames = decode_all(&out);
        let payloads: Vec<Vec<u8>> = frames
            .iter()
            .filter(|(t, _)| *t == FrameType::Deliver)
            .map(|(_, b)| decode_deliver(b).unwrap().payload.to_vec())
            .collect();
        assert_eq!(
            payloads,
            vec![b"A".to_vec(), b"B".to_vec(), b"C".to_vec()],
            "only records whose subject matched were delivered off the named stream: {frames:?}"
        );
        let markers: Vec<_> = frames
            .iter()
            .filter(|(t, _)| *t == FrameType::GapMarker)
            .map(|(_, b)| ironbus_proto::message::decode_gap_marker(b).unwrap())
            .collect();
        assert_eq!(
            markers.len(),
            2,
            "ONE coalesced gap marker per skipped run: {frames:?}"
        );
        assert!(
            markers
                .iter()
                .all(|m| m.reason == ironbus_proto::message::gap_reason::FILTERED),
            "each skip marker carries reason FILTERED"
        );
        assert_eq!((markers[0].from, markers[0].to), (1, 3), "first run [1,3)");
        assert_eq!((markers[1].from, markers[1].to), (4, 5), "second run [4,5)");
        // The three skipped offsets (1, 2, 4) were committed-past by the filter on the NAMED stream.
        assert_eq!(
            e.engine_mut().counters().filtered,
            3,
            "three offsets filtered on the named stream"
        );
    }

    #[test]
    fn a_filtered_named_sub_subject_without_the_capability_is_fail_closed_rejected_over_the_wire() {
        // A streams-capable client that did NOT advertise wants_subject_filter is REFUSED a filtered
        // SubSubject EVEN WHEN a covering NAMED binding exists — the capability gate precedes the
        // covering-stream resolution, so resolution can never bypass fail-closed.
        let (e, mut s, mut out) = connect_streams(); // streams but NOT subject-filter
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"orders",
                pattern: b"orders.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        out.clear();
        let mut subsub = Vec::new();
        ironbus_proto::message::encode_sub_subject(
            &ironbus_proto::message::SubSubjectBody {
                subject: b"orders.*",
                group: b"w",
                filter_mode: 1,
            },
            &mut subsub,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::SubSubject, &subsub), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "a filtered subscribe without the capability is rejected on the named path too"
        );
        assert!(String::from_utf8_lossy(&body).contains("not negotiated"));
        assert_eq!(
            e.engine_mut().subject_filter_in_stream("orders", "w"),
            None,
            "no filter was bound on the named stream by the rejected subscribe"
        );
    }

    #[test]
    fn the_explicit_stream_id_and_default_publish_paths_are_unchanged_with_subject_routing_present()
    {
        // PRESERVE: a plain default-stream Pub and an explicit-id PubTo still work exactly as before even
        // with subject bindings present — subject routing is an additive parallel path, never a re-route.
        let (e, mut s, mut out) = connect_streams();
        // A binding exists, but it must not affect the default/explicit paths.
        let mut bind = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: b"orders",
                pattern: b"order.>",
            },
            &mut bind,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::BindSubject, &bind), &mut out)
            .unwrap();
        out.clear();

        // A plain default-stream Pub still lands in the default stream and is acked.
        s.process(&e, &frame(FrameType::Pub, &pub_body(b"d0")), &mut out)
            .unwrap();
        let dframes = decode_all(&out);
        assert!(
            dframes.iter().any(|(t, _)| *t == FrameType::PubAck),
            "a plain Pub is still acked: {dframes:?}"
        );
        assert_eq!(
            e.engine_mut().stream_head("").get(),
            1,
            "the default Pub landed in the default stream"
        );
        out.clear();

        // An explicit-id PubTo to "shipments" still routes there (NOT via any subject binding).
        let mut pubto = Vec::new();
        ironbus_proto::message::encode_pub_to(
            &ironbus_proto::message::PubToBody {
                stream_id: b"shipments",
                priority: 0,
                pub_body: &pub_body(b"s0"),
            },
            &mut pubto,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::PubTo, &pubto), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        assert_eq!(e.engine_mut().stream_head("shipments").get(), 1);
    }

    // ---- Connection-scoped auth + three-scope authorization (#631, V2-M7) ----
    //
    // These exercise the load-bearing security properties: a connect must authenticate on an
    // auth-required broker, a verb is gated on the pinned scope set with NO implication, and a no-auth
    // (loopback-dev) broker is byte-for-byte unchanged.

    use crate::auth::{AuthConfig, CredentialSet, Identity, Scope, ScopeSet, Secret};
    use ironbus_proto::message::{
        append_connect_auth, encode_connect, pack_password_material, AuthCredential,
        AuthMechanism as WireMechanism, ConnectBody,
    };

    fn sha256_hex_token(token: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        use std::fmt::Write as _;
        let d = Sha256::digest(token);
        let mut s = String::with_capacity(64);
        for b in d {
            let _ = write!(s, "{b:02x}");
        }
        s
    }

    /// Builds an `Arc<AuthConfig>` with a single bearer identity holding exactly `scopes`.
    fn bearer_auth(token: &[u8], scopes: &[Scope]) -> Arc<AuthConfig> {
        let mut cfg = AuthConfig::new();
        cfg.add_identity(Identity {
            name: "id".to_string(),
            scopes: ScopeSet::from_scopes(scopes),
            credential: CredentialSet::Bearer {
                digests: vec![
                    crate::auth::parse_token_digest_hex(&sha256_hex_token(token)).unwrap(),
                ],
            },
            tenant: None,
        });
        Arc::new(cfg)
    }

    /// Encodes a `Connect` body carrying a bearer credential for `token`.
    fn connect_with_bearer(token: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        encode_connect(&ConnectBody::default(), &mut body);
        append_connect_auth(
            &mut body,
            &AuthCredential {
                mechanism: WireMechanism::Bearer,
                material: token.to_vec(),
            },
        )
        .unwrap();
        frame(FrameType::Connect, &body)
    }

    #[test]
    fn an_unauthenticated_connect_to_an_auth_required_broker_is_refused() {
        // An empty (no-credential) Connect on an auth-required broker is the uniform Authorization
        // Violation and the connection closes. There is no anonymous fallback.
        let e = DirectEngine::new(engine());
        let auth = bearer_auth(b"a-secret-token-of-32-bytes-len!!", &[Scope::Publish]);
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), auth, None);
        let mut out = Vec::new();
        let err = s
            .process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap_err();
        assert!(matches!(err, SessionError::AuthViolation));
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        assert_eq!(body, crate::auth::AuthError::MESSAGE.as_bytes());
    }

    #[test]
    fn a_valid_bearer_credential_authenticates_and_pins_its_scopes() {
        let e = DirectEngine::new(engine());
        let token = b"a-secret-token-of-32-bytes-len!!";
        let auth = bearer_auth(token, &[Scope::Publish]);
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), auth, None);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        // The handshake replies Info (success), and a subsequent Pub (publish scope) is allowed.
        assert_eq!(one_response(&out).0, FrameType::Info);
        assert!(s.authenticated);
        assert!(s.scopes.has(Scope::Publish));

        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"hi",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
    }

    #[test]
    fn a_produce_without_the_publish_scope_is_refused() {
        // The identity holds ONLY subscribe; a Pub is the uniform violation and closes.
        let e = DirectEngine::new(engine());
        let token = b"sub-only-token-padding-32bytes!!";
        let auth = bearer_auth(token, &[Scope::Subscribe]);
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), auth, None);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);

        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"nope",
            },
            &mut pub_body,
        )
        .unwrap();
        let err = s
            .process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap_err();
        assert!(matches!(err, SessionError::AuthViolation));
        assert_eq!(one_response(&out).0, FrameType::Err);
        assert_eq!(
            one_response(&out).1,
            crate::auth::AuthError::MESSAGE.as_bytes()
        );
    }

    #[test]
    fn a_subscribe_without_the_subscribe_scope_is_refused() {
        let e = DirectEngine::new(engine());
        let token = b"pub-only-token-padding-32bytes!!";
        let auth = bearer_auth(token, &[Scope::Publish]);
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), auth, None);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);

        out.clear();
        // A Flow (consume) requires subscribe; a publish-only identity is refused.
        let err = s
            .process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap_err();
        assert!(matches!(err, SessionError::AuthViolation));
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    #[test]
    fn admin_does_not_imply_publish_or_subscribe() {
        // The headline no-implication property: an admin-only identity is refused BOTH a Pub and a
        // Flow. admin grants neither.
        let e = DirectEngine::new(engine());
        let token = b"admin-only-token-pad-32-bytes!!!";
        let auth = bearer_auth(token, &[Scope::Admin]);
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), auth, None);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
        assert!(s.scopes.has(Scope::Admin));

        // Pub is refused (admin does NOT grant publish).
        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"x",
            },
            &mut pub_body,
        )
        .unwrap();
        assert!(matches!(
            s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
                .unwrap_err(),
            SessionError::AuthViolation
        ));

        // A fresh connection (the old one is closed) is refused a Flow too (admin does NOT grant
        // subscribe).
        let mut s2 = Session::with_member_id_and_auth(
            MemberId::new(1),
            bearer_auth(token, &[Scope::Admin]),
            None,
        );
        let mut out2 = Vec::new();
        s2.process(&e, &connect_with_bearer(token), &mut out2)
            .unwrap();
        out2.clear();
        assert!(matches!(
            s2.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out2)
                .unwrap_err(),
            SessionError::AuthViolation
        ));
    }

    #[test]
    fn a_password_credential_authenticates_with_argon2() {
        use argon2::password_hash::{PasswordHasher, SaltString};
        use argon2::Argon2;
        let salt = SaltString::encode_b64(b"a-fixed-test-salt-bytes").unwrap();
        let phc = Argon2::default()
            .hash_password(b"hunter2", &salt)
            .unwrap()
            .to_string();
        let mut cfg = AuthConfig::new();
        cfg.add_identity(Identity {
            name: "alice".to_string(),
            scopes: ScopeSet::from_scopes(&[Scope::Publish, Scope::Subscribe]),
            credential: CredentialSet::Password {
                username: "alice".to_string(),
                phc_hashes: vec![Secret::new(phc.into_bytes())],
            },
            tenant: None,
        });
        let e = DirectEngine::new(engine());
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), Arc::new(cfg), None);
        let mut body = Vec::new();
        encode_connect(&ConnectBody::default(), &mut body);
        append_connect_auth(
            &mut body,
            &AuthCredential {
                mechanism: WireMechanism::Password,
                material: pack_password_material(b"alice", b"hunter2").unwrap(),
            },
        )
        .unwrap();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, &body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
        assert!(s.authenticated && s.scopes.has(Scope::Publish) && s.scopes.has(Scope::Subscribe));
    }

    #[test]
    fn a_no_auth_broker_is_byte_for_byte_unchanged_zero_config_dev() {
        // The loopback-dev path: a session built WITHOUT an auth config requires no credential and
        // gates no verb. An empty Connect succeeds and a Pub + Flow round-trips, exactly as before.
        let e = DirectEngine::new(engine());
        let mut s = Session::new(); // no auth_config
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
        assert!(
            !s.authenticated,
            "no auth was required, so authenticated stays false"
        );

        out.clear();
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"dev",
            },
            &mut pub_body,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);

        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        // The Flow returns the delivered record then a FlowEnd terminator — no auth gate in the way.
        assert_eq!(decode_all(&out)[0].0, FrameType::Deliver);
    }

    // --- The security AUDIT-EVENT stream (#635, V2-M7) wired through the session. ---

    /// A `Write` over a shared `Vec<u8>` for the audit-capture helper. At module scope (not inside
    /// `capturing_audit`) so it does not trip the items-after-statements lint.
    struct AuditCaptureBuf(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for AuditCaptureBuf {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A capturing audit emitter over a shared `Vec<u8>` so a test reads back exactly what was emitted,
    /// plus a `ManualClock` so the wall-clock stamp is deterministic.
    fn capturing_audit() -> (crate::audit::AuditEmitter, Arc<std::sync::Mutex<Vec<u8>>>) {
        use ironbus_core::clock::ManualClock;
        let buf = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let buf_clone = Arc::clone(&buf);
        let clock = Arc::new(ManualClock::at_unix_millis(1_700_000_000_123))
            as Arc<dyn ironbus_core::clock::Clock>;
        let emitter = crate::audit::AuditEmitter::new(
            crate::audit::AuditSink::writer(Box::new(AuditCaptureBuf(buf_clone))),
            clock,
        );
        (emitter, buf)
    }

    fn audit_text(buf: &Arc<std::sync::Mutex<Vec<u8>>>) -> String {
        String::from_utf8(buf.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn a_successful_connect_emits_an_authn_success_event_with_the_name_not_the_credential() {
        let e = DirectEngine::new(engine());
        let token = b"audit-success-token-32-bytes!!!!";
        let auth = bearer_auth(token, &[Scope::Publish]);
        let (audit, buf) = capturing_audit();
        let mut s =
            Session::with_member_id_and_auth(MemberId::new(0), auth, None).with_audit(audit);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);

        let text = audit_text(&buf);
        assert!(text.contains("event=authn_outcome"), "{text}");
        assert!(
            text.contains("identity=\"id\""),
            "the resolved name: {text}"
        );
        assert!(text.contains("mechanism=bearer"), "{text}");
        assert!(text.contains("outcome=success"), "{text}");
        // The load-bearing no-leak property: the presented token never appears in the audit stream.
        assert!(
            !text.contains("audit-success-token"),
            "the credential must never reach the audit stream: {text}"
        );
    }

    #[test]
    fn a_failed_connect_emits_an_authn_failure_event_with_unknown_and_no_credential() {
        let e = DirectEngine::new(engine());
        let auth = bearer_auth(b"the-right-token-padding-32bytes!", &[Scope::Publish]);
        let (audit, buf) = capturing_audit();
        let mut s =
            Session::with_member_id_and_auth(MemberId::new(0), auth, None).with_audit(audit);
        let mut out = Vec::new();
        // Present the WRONG token: the connect fails (uniform violation) and closes.
        let wrong = b"a-totally-wrong-token-32-bytes!!";
        let err = s
            .process(&e, &connect_with_bearer(wrong), &mut out)
            .unwrap_err();
        assert!(matches!(err, SessionError::AuthViolation));

        let text = audit_text(&buf);
        assert!(text.contains("event=authn_outcome"), "{text}");
        assert!(text.contains("outcome=failure"), "{text}");
        assert!(text.contains("mechanism=bearer"), "{text}");
        // A failed lookup records `<unknown>`, never the attacker-supplied or stored credential.
        assert!(text.contains("identity=\"<unknown>\""), "{text}");
        assert!(
            !text.contains("wrong-token") && !text.contains("the-right-token"),
            "no credential (presented or stored) in the audit stream: {text}"
        );
    }

    #[test]
    fn a_scope_denial_emits_an_authz_denial_event_with_the_scope_and_verb() {
        let e = DirectEngine::new(engine());
        // A subscribe-only identity attempts a Pub (publish scope): denied + audited.
        let token = b"sub-only-audit-token-32-bytes!!!";
        let auth = bearer_auth(token, &[Scope::Subscribe]);
        let (audit, buf) = capturing_audit();
        let mut s =
            Session::with_member_id_and_auth(MemberId::new(0), auth, None).with_audit(audit);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        out.clear();
        // Clear the buffer's success event so the assertion targets the denial only.
        buf.lock().unwrap().clear();

        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: b"x",
            },
            &mut pub_body,
        )
        .unwrap();
        let err = s
            .process(&e, &frame(FrameType::Pub, &pub_body), &mut out)
            .unwrap_err();
        assert!(matches!(err, SessionError::AuthViolation));

        let text = audit_text(&buf);
        assert!(text.contains("event=authz_denial"), "{text}");
        assert!(text.contains("identity=\"id\""), "the pinned name: {text}");
        assert!(text.contains("scope=publish"), "{text}");
        assert!(text.contains("verb=Pub"), "{text}");
    }

    #[test]
    fn a_consume_scope_denial_via_dispatch_is_audited_with_the_verb_name() {
        let e = DirectEngine::new(engine());
        // A publish-only identity attempts a Flow (subscribe scope), denied through `require_scope`.
        let token = b"pub-only-audit-token-32-bytes!!!";
        let auth = bearer_auth(token, &[Scope::Publish]);
        let (audit, buf) = capturing_audit();
        let mut s =
            Session::with_member_id_and_auth(MemberId::new(0), auth, None).with_audit(audit);
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        buf.lock().unwrap().clear();

        let _ = s
            .process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap_err();
        let text = audit_text(&buf);
        assert!(text.contains("event=authz_denial"), "{text}");
        assert!(text.contains("scope=subscribe"), "{text}");
        assert!(text.contains("verb=Flow"), "{text}");
    }

    #[test]
    fn no_audit_emitter_is_byte_for_byte_the_historical_path() {
        // A session built WITHOUT `.with_audit(..)` runs the exact historical auth path: a valid
        // connect still succeeds, a denial still closes, and nothing is emitted (there is no sink).
        let e = DirectEngine::new(engine());
        let token = b"no-audit-emitter-token-32bytes!!";
        let auth = bearer_auth(token, &[Scope::Publish]);
        let mut s = Session::with_member_id_and_auth(MemberId::new(0), auth, None); // no .with_audit
        let mut out = Vec::new();
        s.process(&e, &connect_with_bearer(token), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Info);
        assert!(s.authenticated && s.audit.is_none());
    }

    // ---- transactional half-message 2PC over the wire (#640, V2-M8) ----

    /// Builds a `TxnPrepare` frame for `txn_id` targeting the default stream with `payload`.
    fn txn_prepare_frame(txn_id: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload,
            },
            &mut pub_body,
        )
        .unwrap();
        let mut body = Vec::new();
        encode_txn_prepare(
            &TxnPrepareBody {
                txn_id,
                stream_id: b"",
                pub_body: &pub_body,
            },
            &mut body,
        )
        .unwrap();
        frame(FrameType::TxnPrepare, &body)
    }

    fn txn_resolve_frame(ty: FrameType, txn_id: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        encode_txn_resolve(&TxnResolveBody { txn_id }, &mut body).unwrap();
        frame(ty, &body)
    }

    #[test]
    fn txn_prepare_is_invisible_then_commit_delivers_over_the_wire() {
        // The end-to-end INVISIBILITY invariant over the real consume path: a prepared half message is
        // NEVER delivered by Flow/Deliver; it appears ONLY after commit.
        let e = DirectEngine::new(engine());
        // Producer connection prepares + commits.
        let mut prod = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        prod.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        prod.process(&e, &txn_prepare_frame(b"tx1", b"half"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "prepare is acked Ok");

        // A consumer Flow sees NOTHING (the half message is invisible).
        let mut cons = connect_and_sub(&e, MemberId::new(2), b"");
        out.clear();
        cons.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "a prepared-but-uncommitted half message is never delivered"
        );

        // Commit: the producer gets a PubAck with the committed offset.
        out.clear();
        prod.process(
            &e,
            &txn_resolve_frame(FrameType::TxnCommit, b"tx1"),
            &mut out,
        )
        .unwrap();
        let (ty, ack) = one_response(&out);
        assert_eq!(ty, FrameType::PubAck, "commit replies a PubAck");
        assert_eq!(decode_pub_ack(&ack).unwrap().offset, 0);

        // Now the consumer Flow delivers the committed record exactly once.
        out.clear();
        cons.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"half".to_vec()],
            "the committed half message becomes visible exactly once"
        );
    }

    #[test]
    fn txn_rollback_over_the_wire_never_delivers() {
        let e = DirectEngine::new(engine());
        let mut prod = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        prod.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        prod.process(&e, &txn_prepare_frame(b"tx1", b"secret"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        out.clear();
        prod.process(
            &e,
            &txn_resolve_frame(FrameType::TxnRollback, b"tx1"),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "rollback is acked Ok");

        // A consumer never sees the rolled-back payload.
        let mut cons = connect_and_sub(&e, MemberId::new(2), b"");
        out.clear();
        cons.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "a rolled-back half message is never delivered"
        );
    }

    #[test]
    fn txn_commit_after_rollback_over_the_wire_is_an_error() {
        let e = DirectEngine::new(engine());
        let mut prod = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        prod.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        prod.process(&e, &txn_prepare_frame(b"tx1", b"v"), &mut out)
            .unwrap();
        out.clear();
        prod.process(
            &e,
            &txn_resolve_frame(FrameType::TxnRollback, b"tx1"),
            &mut out,
        )
        .unwrap();
        out.clear();
        // commit-after-rollback is refused, never flipped: an Err frame, never a PubAck.
        prod.process(
            &e,
            &txn_resolve_frame(FrameType::TxnCommit, b"tx1"),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "commit-after-rollback is an Err, never a PubAck"
        );
    }

    #[test]
    fn a_compressed_poison_record_is_rejected_at_txn_prepare_not_staged_or_committed() {
        // #877: `TxnPrepare` is the FOURTH produce verb and previously SKIPPED the #438 compressed-
        // descriptor shape gate the other three apply. A Publish-scoped producer could therefore stage
        // and `TxnCommit` a poison compressed record - here an over-cap descriptor claiming
        // uncompressed_len = u32::MAX - that every consumer group would then burn max-deliver
        // visibility-timeout cycles on before dead-lettering, and that survives restart. The gate must
        // reject it AT PREPARE, before any half message is staged, so the commit finds no txn and no
        // consumer ever sees an undecodable record.
        let e = DirectEngine::new(engine());
        let mut prod = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        prod.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();

        // A COMPRESSED PubBody whose 9-byte descriptor claims u32::MAX decompressed bytes (over the
        // DEFAULT_MAX_DECOMPRESSED_BYTES cap): codec_id = zstd (a registered codec, so it clears the
        // codec check and reaches the cap check), dict_id = 0, uncompressed_len = u32::MAX.
        let mut poison = vec![ironbus_core::compress::CODEC_ID_ZSTD];
        poison.extend_from_slice(&0u32.to_le_bytes()); // dict_id
        poison.extend_from_slice(&u32::MAX.to_le_bytes()); // uncompressed_len, over the cap
        let mut pub_body = Vec::new();
        encode_pub(
            &PubBody {
                flags: RecordFlags::COMPRESSED.bits(),
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                dedup: None,
                fire_and_forget: false,
                payload: &poison,
            },
            &mut pub_body,
        )
        .unwrap();
        let mut body = Vec::new();
        encode_txn_prepare(
            &TxnPrepareBody {
                txn_id: b"tx1",
                stream_id: b"",
                pub_body: &pub_body,
            },
            &mut body,
        )
        .unwrap();

        // Prepare is REJECTED with the shared descriptor reason, never acked Ok.
        out.clear();
        prod.process(&e, &frame(FrameType::TxnPrepare, &body), &mut out)
            .unwrap();
        let (ty, msg) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "a poison compressed prepare is rejected, never acked Ok"
        );
        assert!(
            String::from_utf8_lossy(&msg).contains("malformed compressed descriptor"),
            "the rejection names the malformed descriptor, got: {:?}",
            String::from_utf8_lossy(&msg)
        );

        // No half message was staged: committing the same txn id finds nothing and is an Err, never a
        // fabricated PubAck for a record that was never appended.
        out.clear();
        prod.process(
            &e,
            &txn_resolve_frame(FrameType::TxnCommit, b"tx1"),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "the rejected prepare staged no half message, so commit finds no txn"
        );

        // And no consumer ever sees an undecodable record.
        let mut cons = connect_and_sub(&e, MemberId::new(2), b"");
        out.clear();
        cons.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        assert!(
            delivered_payloads(&out).is_empty(),
            "no poison record was committed, so nothing is delivered"
        );
    }

    #[test]
    fn txn_malformed_and_empty_id_are_rejected_over_the_wire() {
        let e = DirectEngine::new(engine());
        let mut prod = Session::with_member_id(MemberId::new(1));
        let mut out = Vec::new();
        prod.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        // A malformed (empty) prepare body is an Err, not a panic.
        out.clear();
        prod.process(&e, &frame(FrameType::TxnPrepare, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
        // An empty txn id is refused.
        out.clear();
        prod.process(&e, &txn_resolve_frame(FrameType::TxnCommit, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Err);
    }

    // ---- Long polling (`waiting.rs` has more) --------------------------------------------------
    // The engine has a thread of its own here, so that something can happen while a consumer waits.

    /// A spawned-actor engine whose config carries `consume_longpoll_ms`, returning the handle + the
    /// actor's join handle. Reuses `test_config()` via struct-update for the one new field.
    fn longpoll_rig(
        consume_longpoll_ms: u64,
    ) -> (
        crate::actor::EngineHandle<InMemoryFs, ManualClock>,
        std::thread::JoinHandle<Engine<InMemoryFs, ManualClock>>,
    ) {
        longpoll_rig_on(InMemoryFs::new(), consume_longpoll_ms)
    }

    fn longpoll_rig_on(
        disk: InMemoryFs,
        consume_longpoll_ms: u64,
    ) -> (
        crate::actor::EngineHandle<InMemoryFs, ManualClock>,
        std::thread::JoinHandle<Engine<InMemoryFs, ManualClock>>,
    ) {
        let engine = Engine::open(
            disk,
            ManualClock::new(),
            EngineConfig {
                consume_longpoll_ms,
                ..test_config()
            },
        )
        .unwrap();
        crate::actor::spawn_actor(engine, crate::actor::DEFAULT_CHANNEL_BOUND)
    }

    /// A Level-1 owned produce for the long-poll tests (mirrors the actor harness `append`).
    fn longpoll_append(payload: &[u8]) -> crate::actor::OwnedAppend {
        crate::actor::OwnedAppend {
            timestamp_ms: 0,
            flags: 0,
            key: bytes::Bytes::new(),
            headers: bytes::Bytes::new(),
            payload: bytes::Bytes::copy_from_slice(payload),
            body_checksums: Some(ironbus_core::codec::BodyChecksums::compute(
                b"", b"", payload,
            )),
            dedup: None,
            enqueue_monotonic_nanos: 0,
            fire_and_forget: false,
            ack_level: ironbus_proto::message::AckLevel::ServerAck,
        }
    }

    /// The `delivered` count carried by the terminating `FlowEnd` frame in `out`.
    fn flow_end_count(out: &[u8]) -> u32 {
        let frames = decode_all(out);
        let (ty, body) = frames.last().expect("at least a FlowEnd frame");
        assert_eq!(*ty, FrameType::FlowEnd, "the batch terminates with FlowEnd");
        u32::from_le_bytes(body.as_slice().try_into().expect("FlowEnd body is a u32"))
    }

    /// Connects a fresh consumer session over the handle, its long-poll budget seeded from the
    /// engine-config snapshot exactly as the live serve path does.
    fn longpoll_consumer(handle: &crate::actor::EngineHandle<InMemoryFs, ManualClock>) -> Session {
        let mut s = Session::new().with_consume_longpoll_ms(handle.consume_longpoll_ms());
        let mut out = Vec::new();
        s.process(handle, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        s
    }

    #[test]
    fn longpoll_off_returns_empty_flow_immediately() {
        // Budget 0 (the default): an empty group returns FlowEnd(0) at once, byte-for-byte today.
        let (handle, actor) = longpoll_rig(0);
        let mut s = longpoll_consumer(&handle);
        let mut out = Vec::new();
        let start = std::time::Instant::now();
        s.process(
            &handle,
            &frame(FrameType::Flow, &10u32.to_le_bytes()),
            &mut out,
        )
        .unwrap();
        let elapsed = start.elapsed();
        assert_eq!(flow_end_count(&out), 0, "empty group yields FlowEnd(0)");
        // OFF engages NO wait, so this returns after only the poll round-trips. A generous ceiling keeps
        // the assertion robust on a loaded/coarse-timer CI runner (Windows) while still catching a hang.
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "long-poll OFF must return promptly (no wait), took {elapsed:?}"
        );
        drop(s);
        drop(handle);
        actor.join().unwrap();
    }

    #[test]
    fn longpoll_does_not_hold_back_the_notice_about_a_lost_message() {
        use ironbus_storage::io::RandomAccessFile;
        for request in [
            frame(FrameType::Flow, &10u32.to_le_bytes()),
            fetch_frame(10, 0, 0, false),
        ] {
            let disk = InMemoryFs::new();
            let (handle, actor) = longpoll_rig_on(disk.clone(), 5_000);
            handle.produce(longpoll_append(b"to be lost")).unwrap();
            let file = disk.open("seg-0000000000000000.log").unwrap();
            let mut content = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
            file.read_exact_at(&mut content, 0).unwrap();
            let at = content.windows(10).position(|part| part == b"to be lost");
            file.write_all_at(b"X", at.unwrap() as u64).unwrap();

            let mut s = longpoll_consumer(&handle);
            let mut out = Vec::new();
            let start = std::time::Instant::now();
            s.process(&handle, &request, &mut out).unwrap();
            let elapsed = start.elapsed();
            let frames: Vec<_> = decode_all(&out).into_iter().map(|(ty, _)| ty).collect();
            assert_eq!(frames, [FrameType::Truncated, FrameType::FlowEnd]);
            assert!(elapsed < std::time::Duration::from_secs(4), "{elapsed:?}");
            drop(s);
            drop(handle);
            actor.join().unwrap();
        }
    }

    #[test]
    fn longpoll_is_bounded_by_the_time_limit_of_a_fetch() {
        // Whichever of the two is shorter.
        for (budget_ms, limit_ms) in [(5_000, 100), (100, 5_000)] {
            let (handle, actor) = longpoll_rig(budget_ms);
            let mut s = longpoll_consumer(&handle);
            let mut out = Vec::new();
            let start = std::time::Instant::now();
            let request = fetch_frame(10, 0, limit_ms, false);
            s.process(&handle, &request, &mut out).unwrap();
            let elapsed = start.elapsed();
            assert_eq!(flow_end_count(&out), 0);
            let expected = std::time::Duration::from_millis(100);
            assert!(elapsed >= expected, "{budget_ms} {limit_ms}: {elapsed:?}");
            assert!(
                elapsed < 40 * expected,
                "{budget_ms} {limit_ms}: {elapsed:?}"
            );
            drop(s);
            drop(handle);
            actor.join().unwrap();
        }
    }

    /// A `SubTo(stream, group)` wire frame.
    fn sub_to_frame(stream: &[u8], group: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                ephemeral: false,
                stream_id: stream,
                group,
                partition: None,
            },
            &mut body,
        )
        .unwrap();
        frame(FrameType::SubTo, &body)
    }

    // ===================== EPHEMERAL CONSUMER GROUPS (#771, V2-M1) OVER THE WIRE ==============

    /// A `Connect` body advertising the streams capability (#588) plus, optionally, the
    /// ephemeral-groups capability (#771): the pair an ephemeral named-stream consumer sends.
    fn ephemeral_connect_body(wants_ephemeral: bool) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_connect(
            &ironbus_proto::message::ConnectBody {
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: true,
                understands_compressed_delivery: false,
                wants_subject_filter: false,
                wants_ephemeral_groups: wants_ephemeral,
            },
            &mut body,
        );
        body
    }

    /// A `SubTo` frame body with the ephemeral subscribe flag (#771).
    fn ephemeral_sub_to(stream: &str, group: &str) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                stream_id: stream.as_bytes(),
                group: group.as_bytes(),
                partition: None,
                ephemeral: true,
            },
            &mut body,
        )
        .unwrap();
        body
    }

    fn produce_named<C: Clock + Clone>(
        e: &DirectEngine<InMemoryFs, C>,
        stream: &str,
        payload: &[u8],
    ) {
        e.engine_mut()
            .produce_in_stream(
                stream,
                &Append {
                    timestamp_ms: 0,
                    flags: RecordFlags::EMPTY,
                    key: b"",
                    headers: b"",
                    payload,
                },
            )
            .unwrap();
    }

    #[test]
    fn connect_confirms_the_ephemeral_groups_capability_only_when_advertised() {
        let e = DirectEngine::new(engine());
        // Advertised: the Info flags2 echo confirms it (AND-negotiation, server side always Ok).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &ephemeral_connect_body(true)),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info);
        let info = ironbus_proto::message::decode_info(&body).unwrap();
        assert!(info.ephemeral_groups, "the server confirms the capability");
        // Not advertised (the empty historical Connect): the echo stays clear, so a new client
        // against this reply refuses to send an ephemeral SubTo.
        let mut old = Session::new();
        out.clear();
        old.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Info);
        assert!(
            !ironbus_proto::message::decode_info(&body)
                .unwrap()
                .ephemeral_groups
        );
    }

    #[test]
    fn an_ephemeral_sub_to_without_the_negotiated_capability_is_fail_closed_rejected() {
        let e = DirectEngine::new(engine());
        produce_named(&e, "orders", b"o1");
        // Streams-capable but NOT ephemeral-capable: the flag is refused, never silently honored
        // (and never silently downgraded to a durable subscribe).
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &ephemeral_connect_body(false)),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::SubTo, &ephemeral_sub_to("orders", "g")),
            &mut out,
        )
        .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        assert!(
            String::from_utf8_lossy(&body).contains("wants_ephemeral_groups"),
            "the reject names the missing capability"
        );
        assert!(
            !e.engine_mut().is_ephemeral_in_stream("orders", "g"),
            "nothing was bound"
        );
        // The DEFAULT-stream shape (SubTo with the empty stream id) is gated identically.
        out.clear();
        s.process(
            &e,
            &frame(FrameType::SubTo, &ephemeral_sub_to("", "g")),
            &mut out,
        )
        .unwrap();
        let (ty, _) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
    }

    #[test]
    fn an_ephemeral_partition_addressed_subscribe_is_a_typed_reject() {
        let e = DirectEngine::new(engine());
        produce_named(&e, "orders", b"o1");
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &ephemeral_connect_body(true)),
            &mut out,
        )
        .unwrap();
        let mut body = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                stream_id: b"orders",
                group: b"g",
                partition: Some(0),
                ephemeral: true,
            },
            &mut body,
        )
        .unwrap();
        out.clear();
        s.process(&e, &frame(FrameType::SubTo, &body), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        assert!(String::from_utf8_lossy(&body).contains("partition"));
    }

    #[test]
    fn the_full_ephemeral_lifecycle_over_the_wire_consumes_then_reaps_on_unsub() {
        let e = DirectEngine::new(engine());
        produce_named(&e, "orders", b"o1");
        produce_named(&e, "orders", b"o2");
        let mut s = Session::with_member_id(MemberId::new(41));
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &ephemeral_connect_body(true)),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::SubTo, &ephemeral_sub_to("orders", "g")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert!(e.engine_mut().is_ephemeral_in_stream("orders", "g"));
        // Consume both records through the ordinary Flow, ack over the wire.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &10u32.to_le_bytes()), &mut out)
            .unwrap();
        let tokens = delivered_tokens(&out);
        assert_eq!(
            tokens.iter().map(|(o, _)| *o).collect::<Vec<_>>(),
            vec![0, 1],
            "an ephemeral group consumes exactly like a durable one"
        );
        for (offset, generation) in tokens {
            let mut ack_body = Vec::new();
            encode_ack(
                &AckBody {
                    offset,
                    generation,
                    op: AckOp::Ack,
                    delay_ms: 0,
                },
                &mut ack_body,
            );
            out.clear();
            s.process(&e, &frame(FrameType::Ack, &ack_body), &mut out)
                .unwrap();
        }
        assert_eq!(
            e.engine_mut().committed_offset_in_stream("orders", "g"),
            Offset::new(2)
        );
        // Unsub: the last (only) member leaves, so the group reaps in full.
        out.clear();
        s.process(&e, &frame(FrameType::Unsub, b""), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert!(
            !e.engine_mut().is_ephemeral_in_stream("orders", "g"),
            "the group reaped on the last unsubscribe"
        );
        // The name starts over: a later durable consumer sees the whole stream again.
        let redelivered = e.engine_mut().poll_in_stream("orders", "g", 0).unwrap();
        assert!(
            matches!(&redelivered, Poll::Message(d) if d.offset.get() == 0),
            "a fresh group after the reap starts at the earliest retained offset"
        );
    }

    #[test]
    fn a_disconnect_reaps_the_ephemeral_group_via_the_connection_cleanup_pair() {
        let e = DirectEngine::new(engine());
        produce_named(&e, "orders", b"o1");
        let mut s = Session::with_member_id(MemberId::new(42));
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &ephemeral_connect_body(true)),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::SubTo, &ephemeral_sub_to("orders", "g")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        // Deliver one record and DO NOT ack it: the disconnect must still reap (at-least-once is
        // scoped to the subscription's lifetime).
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &1u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_tokens(&out).len(), 1);
        // The exact cleanup pair `handle_connection` runs on EVERY exit path.
        s.leave_group(&e).unwrap();
        assert!(
            !e.engine_mut().is_ephemeral_in_stream("orders", "g"),
            "the disconnect cleanup reaped the group, leases and all"
        );
    }

    #[test]
    fn a_default_stream_ephemeral_group_binds_via_the_empty_stream_id_and_reaps_on_unsub() {
        let e = DirectEngine::new(engine());
        produce(&e, b"a");
        let mut s = Session::with_member_id(MemberId::new(43));
        let mut out = Vec::new();
        s.process(
            &e,
            &frame(FrameType::Connect, &ephemeral_connect_body(true)),
            &mut out,
        )
        .unwrap();
        out.clear();
        s.process(
            &e,
            &frame(FrameType::SubTo, &ephemeral_sub_to("", "g")),
            &mut out,
        )
        .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert!(e.engine_mut().is_ephemeral_in_stream("", "g"));
        assert_eq!(e.engine_mut().subscriber_count_in_stream("", "g"), 1);
        // Drain + ack on the default stream.
        out.clear();
        s.process(&e, &frame(FrameType::Flow, &5u32.to_le_bytes()), &mut out)
            .unwrap();
        assert_eq!(delivered_tokens(&out).len(), 1);
        out.clear();
        s.process(&e, &frame(FrameType::Unsub, b""), &mut out)
            .unwrap();
        assert!(!e.engine_mut().is_ephemeral_in_stream("", "g"), "reaped");
        assert_eq!(e.engine_mut().subscriber_count_in_stream("", "g"), 0);
    }

    #[test]
    fn a_durable_sub_to_onto_a_live_ephemeral_group_is_a_coded_conflict() {
        let e = DirectEngine::new(engine());
        produce_named(&e, "orders", b"o1");
        let mut holder = Session::with_member_id(MemberId::new(44));
        let mut out = Vec::new();
        holder
            .process(
                &e,
                &frame(FrameType::Connect, &ephemeral_connect_body(true)),
                &mut out,
            )
            .unwrap();
        out.clear();
        holder
            .process(
                &e,
                &frame(FrameType::SubTo, &ephemeral_sub_to("orders", "g")),
                &mut out,
            )
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        // A second, DURABLE subscriber to the same (stream, group) is fail-closed refused with the
        // stable machine-readable code.
        let mut durable = Session::with_member_id(MemberId::new(45));
        out.clear();
        durable
            .process(
                &e,
                &frame(FrameType::Connect, &streams_connect_body()),
                &mut out,
            )
            .unwrap();
        let mut body = Vec::new();
        ironbus_proto::message::encode_sub_to(
            &ironbus_proto::message::SubToBody {
                stream_id: b"orders",
                group: b"g",
                partition: None,
                ephemeral: false,
            },
            &mut body,
        )
        .unwrap();
        out.clear();
        durable
            .process(&e, &frame(FrameType::SubTo, &body), &mut out)
            .unwrap();
        let (ty, err_body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        let decoded = ironbus_proto::err::decode_err_body(&err_body);
        assert_eq!(
            decoded.code,
            Some(ironbus_proto::err::ServerErrorCode::EphemeralGroupConflict)
        );
        // The holder's subscription is untouched by the rejected attempt.
        assert!(e.engine_mut().is_ephemeral_in_stream("orders", "g"));
    }

    // ================================================================================================
    // #765 MULTI-TENANT ACCOUNT ISOLATION + PER-TENANT QUOTAS — the isolation suite (a leak is a hard
    // failure). Every test drives real Sessions (tenant derived from the authenticated identity) over a
    // real Engine, so it exercises the actual server-applied prefixing at the session→engine boundary.
    // ================================================================================================

    // ---- #1170 (ITEM 4): the wire-ingress group-name guard ----

    #[test]
    fn a_client_group_name_with_a_slash_is_rejected_at_the_wire_ingress() {
        // #1170 (ITEM 4): the `/` group-namespace delimiter is forbidden in a CLIENT group name at
        // EVERY group ingress, so a client can never name a group that collides with a server-scoped
        // key (`<tenant>/…` back-check listener / `<importer>/…` cross-tenant cursor) — a typed
        // ERR_INVALID_GROUP_NAME, never a silent bind. Applies universally (single- or multi-tenant);
        // exercised here on a plain no-auth session (the guard runs before the tenant branch).
        use ironbus_proto::err::ServerErrorCode;
        let e = DirectEngine::new(engine());
        let mut s = connected_session(&e);
        let mut out = Vec::new();

        // A plain Sub (the default-stream group) carrying `/` is rejected.
        s.process(&e, &frame(FrameType::Sub, b"tenant/evil"), &mut out)
            .unwrap();
        assert_eq!(
            err_code(&out),
            Some(ServerErrorCode::InvalidGroupName),
            "a Sub group with '/' is rejected"
        );

        // The TxnListen listener group is guarded too (it is the one seam that is tenant-scoped).
        out.clear();
        let mut listen_body = Vec::new();
        ironbus_proto::message::encode_txn_listen(
            &ironbus_proto::message::TxnListenBody { group: b"a/b" },
            &mut listen_body,
        )
        .unwrap();
        s.process(&e, &frame(FrameType::TxnListen, &listen_body), &mut out)
            .unwrap();
        assert_eq!(
            err_code(&out),
            Some(ServerErrorCode::InvalidGroupName),
            "a TxnListen group with '/' is rejected"
        );

        // A clean group name (no '/') still binds — the guard rejects ONLY the delimiter.
        out.clear();
        s.process(&e, &frame(FrameType::Sub, b"good-group"), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "a delimiter-free group still binds"
        );
    }

    // ---- #1170 (ITEM 3): the multi-tenant txn back-check double-prefix fix ----

    #[test]
    #[allow(clippy::too_many_lines)]
    fn multi_tenant_txn_back_check_resolves_without_double_prefix_and_stays_isolated() {
        // #1170 (ITEM 3, a real BUG pre-existing from #1162): the back-check echo must present a
        // MULTI-TENANT producer its OWN client txn id, not the server-scoped `<tenant>/tx1`. Before
        // the fix, `write_txn_check` echoed the scoped id and `handle_txn_check_result` re-scoped it
        // to `<tenant>/<tenant>/tx1`, which matched no stored txn and never resolved — so after the
        // bounded attempt cap a live multi-tenant transaction was WRONGLY ROLLED BACK. ISOLATION is
        // preserved: a DIFFERENT tenant's answer scopes into ITS OWN namespace and can never resolve
        // this tenant's txn.
        //
        // Connects three tenant sessions (t1 producer, t1 consumer, t2 attacker).
        fn mk(
            e: &DirectEngine<InMemoryFs, Arc<ManualClock>>,
            auth: &Arc<AuthConfig>,
            member: u64,
            token: &[u8],
        ) -> Session {
            let mut s =
                Session::with_member_id_and_auth(MemberId::new(member), Arc::clone(auth), None);
            let mut o = Vec::new();
            s.process(e, &mt_connect(token, false), &mut o).unwrap();
            assert!(s.authenticated, "tenant handshake succeeds");
            s
        }
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        // Immediate back-check eligibility + a generous attempt cap so the test drives the resolve.
        e.engine_mut()
            .set_back_check_config(ironbus_core::txn::BackCheckConfig {
                timeout: 0,
                retry: 1,
                max_attempts: 1000,
                batch: 256,
            });
        let auth = mt_auth(
            &[
                (
                    b"tok-t1-000000000000000000000000000",
                    &[Scope::Publish, Scope::Subscribe],
                    "t1",
                ),
                (
                    b"tok-t2-000000000000000000000000000",
                    &[Scope::Publish, Scope::Subscribe],
                    "t2",
                ),
            ],
            &[],
        );
        let mut p1 = mk(&e, &auth, 1, b"tok-t1-000000000000000000000000000"); // producer (t1)
        let mut c1 = mk(&e, &auth, 2, b"tok-t1-000000000000000000000000000"); // consumer (t1)
        let mut p2 = mk(&e, &auth, 3, b"tok-t2-000000000000000000000000000"); // attacker (t2)

        let result_body = |txn_id: &[u8], decision: ironbus_proto::message::TxnCheckDecision| {
            let mut b = Vec::new();
            ironbus_proto::message::encode_txn_check_result(
                &ironbus_proto::message::TxnCheckResultBody { txn_id, decision },
                &mut b,
            )
            .unwrap();
            b
        };

        // p1 registers a listener group, then prepares an INVISIBLE half message named "tx1".
        let mut out = Vec::new();
        let mut listen_body = Vec::new();
        ironbus_proto::message::encode_txn_listen(
            &ironbus_proto::message::TxnListenBody { group: b"svc" },
            &mut listen_body,
        )
        .unwrap();
        p1.process(&e, &frame(FrameType::TxnListen, &listen_body), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "listener registered");
        out.clear();
        p1.process(&e, &txn_prepare_frame(b"tx1", b"half"), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "half prepared (invisible)"
        );

        // Make the half due, then drive p1's OWN pass (a Ping): the back-check scan routes a TxnCheck
        // to its listener, drained onto this pass. The echoed id must be the producer's OWN "tx1".
        clock.advance_monotonic_nanos(2);
        out.clear();
        p1.process(&e, &frame(FrameType::Ping, b""), &mut out)
            .unwrap();
        let check_id = decode_all(&out)
            .into_iter()
            .find(|(ty, _)| *ty == FrameType::TxnCheck)
            .map(|(_, body)| decode_txn_resolve(&body).unwrap().txn_id.to_vec())
            .expect("a TxnCheck was routed to the producer's listener");
        assert_eq!(
            check_id, b"tx1",
            "the outbound TxnCheck carries the producer's OWN (unscoped) txn id — not the scoped \
             b\"t1/tx1\" (mutation: dropping the strip makes this b\"t1/tx1\")"
        );

        // ISOLATION: attacker t2 echoes the SAME id back. Its inbound scoping sends it to t2/tx1, so
        // it CANNOT resolve t1's t1/tx1 — the txn stays PREPARED (invisible), unaffected. (No consume
        // is driven here: a prepared half is invisible by construction, so `txn_prepared_count == 1`
        // is the clean isolation proof; polling now would only advance c1 past the not-yet-visible
        // record.)
        out.clear();
        p2.process(
            &e,
            &frame(
                FrameType::TxnCheckResult,
                &result_body(&check_id, ironbus_proto::message::TxnCheckDecision::Commit),
            ),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            e.engine_mut().txn_prepared_count(),
            1,
            "a different tenant's answer cannot resolve this tenant's txn (isolation preserved)"
        );

        // LEGIT: p1 echoes the received (unscoped) id — it re-scopes to t1/tx1, resolves, and commits.
        out.clear();
        p1.process(
            &e,
            &frame(
                FrameType::TxnCheckResult,
                &result_body(&check_id, ironbus_proto::message::TxnCheckDecision::Commit),
            ),
            &mut out,
        )
        .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "the producer's own answer resolves its txn (no double-prefix)"
        );
        assert_eq!(
            e.engine_mut().txn_prepared_count(),
            0,
            "the half committed via the back-check — NOT left in doubt to be rolled back"
        );
        // t1's consumer subscribes to its tenant default stream + flows: it receives the committed
        // half (proving the txn COMMITTED, not spuriously rolled back by the double-prefix bug).
        out.clear();
        c1.process(&e, &frame(FrameType::Sub, b"g"), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&flow(&mut c1, &e, 8)),
            vec![b"half".to_vec()],
            "t1's committed half is delivered (the multi-tenant txn was not spuriously rolled back)"
        );
    }

    /// Builds an auth config whose identities each carry a tenant (`token`, `scopes`, `tenant`), plus an
    /// optional per-tenant quota table. The tenant is a property of the credential — the client never
    /// supplies it — so it is non-spoofable.
    pub(crate) fn mt_auth(
        specs: &[(&[u8], &[Scope], &str)],
        quotas: &[(&str, crate::tenant::TenantQuotas)],
    ) -> Arc<AuthConfig> {
        use crate::tenant::{TenantId, TenantRegistry};
        let mut cfg = AuthConfig::new();
        for (i, (token, scopes, tenant)) in specs.iter().enumerate() {
            cfg.add_identity(Identity {
                name: format!("id{i}"),
                scopes: ScopeSet::from_scopes(scopes),
                credential: CredentialSet::Bearer {
                    digests: vec![
                        crate::auth::parse_token_digest_hex(&sha256_hex_token(token)).unwrap(),
                    ],
                },
                tenant: Some(TenantId::parse(tenant).unwrap()),
            });
        }
        if !quotas.is_empty() {
            let mut q = std::collections::HashMap::new();
            for (name, quota) in quotas {
                q.insert(TenantId::parse(name).unwrap(), *quota);
            }
            cfg.set_tenants(std::sync::Arc::new(TenantRegistry::new(q)));
        }
        Arc::new(cfg)
    }

    /// An engine with the limits of the tenants in `auth`.
    fn mt_engine(auth: &AuthConfig) -> DirectEngine<InMemoryFs, ManualClock> {
        let mut engine = engine();
        engine.set_tenant_quotas(auth.tenants().unwrap().quotas());
        DirectEngine::new(engine)
    }

    /// A `Connect` frame carrying a bearer credential, optionally advertising the stream/subject
    /// capabilities (needed for the `SubTo`/`PubTo`/`BindSubject`/`SubSubject` verbs).
    pub(crate) fn mt_connect(token: &[u8], streams: bool) -> Vec<u8> {
        let mut body = Vec::new();
        encode_connect(
            &ConnectBody {
                wants_ephemeral_groups: false,
                requested_credit: None,
                requested_credit_bytes: None,
                wants_gap_marker: false,
                default_ack_level: None,
                understands_streaming: false,
                default_tier: None,
                understands_deliver_batch: false,
                understands_streams: streams,
                understands_compressed_delivery: false,
                wants_subject_filter: streams,
            },
            &mut body,
        );
        append_connect_auth(
            &mut body,
            &AuthCredential {
                mechanism: WireMechanism::Bearer,
                material: token.to_vec(),
            },
        )
        .unwrap();
        frame(FrameType::Connect, &body)
    }

    /// Authenticates a fresh tenant session and returns it (asserting the handshake succeeded).
    fn mt_session(
        e: &DirectEngine<InMemoryFs, ManualClock>,
        auth: &Arc<AuthConfig>,
        member: u64,
        token: &[u8],
        streams: bool,
    ) -> Session {
        let mut s = Session::with_member_id_and_auth(MemberId::new(member), Arc::clone(auth), None);
        let mut out = Vec::new();
        s.process(e, &mt_connect(token, streams), &mut out)
            .expect("tenant handshake succeeds");
        assert!(s.authenticated, "the credential authenticated");
        s
    }

    fn pubto_frame(stream: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut p = Vec::new();
        ironbus_proto::message::encode_pub_to(
            &ironbus_proto::message::PubToBody {
                stream_id: stream,
                priority: 0,
                pub_body: &pub_body(payload),
            },
            &mut p,
        )
        .unwrap();
        frame(FrameType::PubTo, &p)
    }

    fn flow(
        s: &mut Session,
        e: &DirectEngine<InMemoryFs, impl Clock + Clone + 'static>,
        credit: u32,
    ) -> Vec<u8> {
        answers(s, e, &frame(FrameType::Flow, &credit.to_le_bytes()))
    }

    #[test]
    fn tenant_default_stream_pub_and_sub_are_isolated() {
        // Two tenants both use the BARE default-stream verbs (plain Pub / plain Sub). Tenant a's record
        // must be invisible to tenant b, and each tenant consumes only its own — proving the
        // default-stream redirect isolates the (otherwise shared) root log.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[
                (
                    b"tok-a-000000000000000000000000000",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-000000000000000000000000000",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-000000000000000000000000000", false);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-000000000000000000000000000", false);

        // a plain-Pubs a secret; b plain-Pubs its own.
        let mut out = Vec::new();
        a.process(&e, &pub_frame(b"secret-A"), &mut out).unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck, "a's pub acked");
        out.clear();
        b.process(&e, &pub_frame(b"data-B"), &mut out).unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck, "b's pub acked");

        // b plain-Subs (a named work-group on its tenant default stream) + Flows: sees ONLY b's own
        // record, NEVER a's secret.
        let mut out = Vec::new();
        b.process(&e, &frame(FrameType::Sub, b"g"), &mut out)
            .unwrap();
        let got = delivered_payloads(&flow(&mut b, &e, 8));
        assert_eq!(
            got,
            vec![b"data-B".to_vec()],
            "b sees only its own default-stream record"
        );

        // a plain-Subs + Flows: sees ONLY a's own record.
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::Sub, b"g"), &mut out)
            .unwrap();
        let got = delivered_payloads(&flow(&mut a, &e, 8));
        assert_eq!(
            got,
            vec![b"secret-A".to_vec()],
            "a sees only its own default-stream record"
        );

        // Structurally: the two default streams are DISTINCT isolated logs, neither is the shared root.
        assert_eq!(e.engine_mut().stream_head("acme").get(), 1);
        assert_eq!(e.engine_mut().stream_head("globex").get(), 1);
        assert_eq!(
            e.engine_mut().stream_head("").get(),
            0,
            "the shared root log is untouched"
        );
    }

    #[test]
    fn two_tenants_with_the_same_named_stream_are_isolated() {
        // Both tenants declare/produce a stream with the SAME logical name "orders". A consumer sees
        // only its own tenant's records; the engine holds two distinct scoped logs.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[
                (
                    b"tok-a-111111111111111111111111111",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "acme",
                ),
                (
                    b"tok-b-111111111111111111111111111",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "globex",
                ),
            ],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-111111111111111111111111111", true);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-111111111111111111111111111", true);

        let mut out = Vec::new();
        a.process(&e, &pubto_frame(b"orders", b"A-order"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        b.process(&e, &pubto_frame(b"orders", b"B-order"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);

        // b SubTo("orders") binds b/orders and sees ONLY B-order.
        let mut out = Vec::new();
        b.process(&e, &sub_to_frame(b"orders", b"workers"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert_eq!(
            delivered_payloads(&flow(&mut b, &e, 8)),
            vec![b"B-order".to_vec()]
        );

        // Two distinct scoped logs exist; the unscoped "orders" name was never created.
        assert_eq!(e.engine_mut().stream_head("acme/orders").get(), 1);
        assert_eq!(e.engine_mut().stream_head("globex/orders").get(), 1);
        assert!(
            !e.engine_mut().stream_exists("orders"),
            "no unscoped 'orders' stream exists"
        );
    }

    #[test]
    fn a_tenant_cannot_reach_another_tenants_named_stream() {
        // Tenant a produces to "orders"; tenant b's SubTo("orders") resolves to b/orders (which does not
        // exist), so b is structurally told it does not exist — it can never bind a/orders.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[
                (
                    b"tok-a-222222222222222222222222222",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-222222222222222222222222222",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-222222222222222222222222222", true);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-222222222222222222222222222", true);
        let mut out = Vec::new();
        a.process(&e, &pubto_frame(b"orders", b"A-secret"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        b.process(&e, &sub_to_frame(b"orders", b"g"), &mut out)
            .unwrap();
        // b sees a's stream as non-existent (it is a/orders, not b/orders): a fail-closed Err reject.
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "a's stream is invisible to b"
        );
    }

    #[test]
    fn a_wildcard_subject_subscribe_never_crosses_tenants() {
        // Each tenant binds the SAME wildcard "events.>" and publishes "events.x". A filtered wildcard
        // consume (pattern ">") for tenant b yields ONLY b's record — a's subjects live under the token
        // `acme.` and can never match b's leading token `globex.`.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[
                (
                    b"tok-a-333333333333333333333333333",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "acme",
                ),
                (
                    b"tok-b-333333333333333333333333333",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "globex",
                ),
            ],
            &[],
        );
        let bind = |stream: &[u8], pattern: &[u8]| -> Vec<u8> {
            let mut b = Vec::new();
            ironbus_proto::message::encode_bind_subject(
                &ironbus_proto::message::BindSubjectBody {
                    stream_id: stream,
                    pattern,
                },
                &mut b,
            )
            .unwrap();
            frame(FrameType::BindSubject, &b)
        };
        let pubsub = |subject: &[u8], payload: &[u8]| -> Vec<u8> {
            let mut p = Vec::new();
            ironbus_proto::message::encode_pub_subject(
                &ironbus_proto::message::PubSubjectBody {
                    subject,
                    pub_body: &pub_body(payload),
                },
                &mut p,
            )
            .unwrap();
            frame(FrameType::PubSubject, &p)
        };
        let subsub = |subject: &[u8], group: &[u8], mode: u8| -> Vec<u8> {
            let mut s = Vec::new();
            ironbus_proto::message::encode_sub_subject(
                &ironbus_proto::message::SubSubjectBody {
                    subject,
                    group,
                    filter_mode: mode,
                },
                &mut s,
            )
            .unwrap();
            frame(FrameType::SubSubject, &s)
        };

        let mut a = mt_session(&e, &auth, 1, b"tok-a-333333333333333333333333333", true);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-333333333333333333333333333", true);
        let mut out = Vec::new();
        for f in [bind(b"ev", b"events.>"), pubsub(b"events.x", b"A-secret")] {
            a.process(&e, &f, &mut out).unwrap();
        }
        out.clear();
        for f in [bind(b"ev", b"events.>"), pubsub(b"events.x", b"B-data")] {
            b.process(&e, &f, &mut out).unwrap();
        }
        // b filtered-subscribes with the wildcard "events.>" (resolves to b's covering stream): the
        // scoped filter `globex.events.>` covers ONLY b's subjects.
        out.clear();
        b.process(&e, &subsub(b"events.>", b"w", 1), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "b's filtered wildcard subscribe resolved"
        );
        let got = delivered_payloads(&flow(&mut b, &e, 8));
        assert_eq!(
            got,
            vec![b"B-data".to_vec()],
            "the wildcard never matched a's subjects"
        );
        // a's record is under the scoped subject subtree, in a's own stream.
        assert_eq!(e.engine_mut().stream_head("acme/ev").get(), 1);
        assert_eq!(e.engine_mut().stream_head("globex/ev").get(), 1);
    }

    #[test]
    fn an_injected_delimiter_cannot_escape_the_tenant() {
        // Tenant "a" tries to address stream id "globex/orders" (an injected delimiter aiming at tenant
        // globex). The server prefix still dominates: it lands at "acme/globex/orders", NEVER at
        // "globex/orders". Tenant globex's own "orders" is a different, empty stream.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[
                (
                    b"tok-a-444444444444444444444444444",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "acme",
                ),
                (
                    b"tok-b-444444444444444444444444444",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "globex",
                ),
            ],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-444444444444444444444444444", true);
        let mut out = Vec::new();
        a.process(&e, &pubto_frame(b"globex/orders", b"A-injected"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        // The record landed strictly under acme's prefix; globex's namespace is untouched.
        assert_eq!(e.engine_mut().stream_head("acme/globex/orders").get(), 1);
        assert!(
            !e.engine_mut().stream_exists("globex/orders"),
            "the injected name never reached globex"
        );
        // And globex, subscribing to its own "orders", sees nothing of a's injected record.
        let mut b = mt_session(&e, &auth, 2, b"tok-b-444444444444444444444444444", true);
        b.process(&e, &pubto_frame(b"orders", b"B-real"), &mut Vec::new())
            .unwrap();
        let mut out = Vec::new();
        b.process(&e, &sub_to_frame(b"orders", b"g"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert_eq!(
            delivered_payloads(&flow(&mut b, &e, 8)),
            vec![b"B-real".to_vec()]
        );
    }

    #[test]
    fn per_tenant_connection_quota_counts_across_connections() {
        // A tenant capped at 2 concurrent connections: the third is refused fail-closed with the typed
        // code, and a slot freed by a closed connection is reusable — counted across the fleet, not
        // per-connection.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[(
                b"tok-c-555555555555555555555555555",
                &[Scope::Publish],
                "acme",
            )],
            &[(
                "acme",
                crate::tenant::TenantQuotas {
                    max_connections: Some(2),
                    ..Default::default()
                },
            )],
        );
        let c1 = mt_session(&e, &auth, 1, b"tok-c-555555555555555555555555555", false);
        let _c2 = mt_session(&e, &auth, 2, b"tok-c-555555555555555555555555555", false);
        // The third connection's Connect is refused and closes.
        let mut c3 = Session::with_member_id_and_auth(MemberId::new(3), Arc::clone(&auth), None);
        let mut out = Vec::new();
        let err = c3
            .process(
                &e,
                &mt_connect(b"tok-c-555555555555555555555555555", false),
                &mut out,
            )
            .unwrap_err();
        assert!(matches!(err, SessionError::AuthViolation));
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err);
        assert!(
            String::from_utf8_lossy(&body).contains("connection quota"),
            "typed tenant-connection rejection: {:?}",
            String::from_utf8_lossy(&body)
        );
        // Free a slot; a new connection now succeeds.
        assert!(c1.is_place_needed());
        assert!(!c1.is_place_needed());
        drop(c1);
        let _c4 = mt_session(&e, &auth, 4, b"tok-c-555555555555555555555555555", false);
    }

    #[test]
    fn per_tenant_stream_quota_is_enforced_at_declare() {
        // A tenant capped at 2 streams: its default stream (auto-created at Connect) is the first, one
        // declared named stream is the second, and a third declare is refused fail-closed.
        let auth = mt_auth(
            &[(
                b"tok-s-666666666666666666666666666",
                &[Scope::Admin],
                "acme",
            )],
            &[(
                "acme",
                crate::tenant::TenantQuotas {
                    max_streams: Some(2),
                    ..Default::default()
                },
            )],
        );
        let e = mt_engine(&auth);
        let mut a = mt_session(&e, &auth, 1, b"tok-s-666666666666666666666666666", true);
        let declare = |name: &[u8]| -> Vec<u8> {
            let mut d = Vec::new();
            ironbus_proto::message::encode_stream_declare(
                &ironbus_proto::message::StreamDeclareBody {
                    stream_id: name,
                    partition_count: 0,
                    priority: false,
                },
                &mut d,
            )
            .unwrap();
            frame(FrameType::StreamDeclare, &d)
        };
        let mut out = Vec::new();
        a.process(&e, &declare(b"orders"), &mut out).unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "second stream (after the default) is allowed"
        );
        out.clear();
        a.process(&e, &declare(b"invoices"), &mut out).unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "third stream is refused at the tenant ceiling"
        );
        assert!(String::from_utf8_lossy(&body).contains("ERR_TENANT_MAX_STREAMS"));
        // A re-declare of an already-owned stream is idempotent (does not re-charge).
        out.clear();
        a.process(&e, &declare(b"orders"), &mut out).unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "re-declare is idempotent"
        );
    }

    /// A stream counts as often as it has partitions, but only if it could be created.
    #[test]
    fn a_tenant_pays_for_each_partition_that_exists() {
        const TOKEN: &[u8] = b"tok-s-666666666666666666666666666";
        let quotas = crate::tenant::TenantQuotas {
            max_streams: Some(8),
            ..Default::default()
        };
        let auth = mt_auth(&[(TOKEN, &[Scope::Admin], "acme")], &[("acme", quotas)]);
        let e = mt_engine(&auth);
        let mut session = mt_session(&e, &auth, 1, TOKEN, true);
        let over_quota = "ERR_TENANT_MAX_STREAMS";
        // The default stream of the tenant is the first one.
        for (stream_id, partition_count, priority, error) in [
            (&b"orders"[..], 8, false, over_quota),
            (b"orders", 4, false, ""),
            (b"orders", 4, false, ""),
            (b"orders", 1, false, ""),
            (b"orders", 6, false, "exists already, with 4 partitions"),
            (b"not valid", 3, false, "invalid stream name"),
            (b"jobs", 4, true, over_quota),
            (b"jobs", 3, true, ""),
            (b"more", 1, false, over_quota),
        ] {
            let declare = ironbus_proto::message::StreamDeclareBody {
                stream_id,
                partition_count,
                priority,
            };
            let mut body = Vec::new();
            ironbus_proto::message::encode_stream_declare(&declare, &mut body).unwrap();
            let mut out = Vec::new();
            let request = frame(FrameType::StreamDeclare, &body);
            session.process(&e, &request, &mut out).unwrap();
            let (reply, body) = one_response(&out);
            let body = String::from_utf8_lossy(&body);
            assert_eq!(
                reply == FrameType::Ok,
                error.is_empty(),
                "{declare:?}: {body}"
            );
            assert!(body.contains(error), "{declare:?}: {body}");
        }
    }

    #[test]
    fn per_tenant_byte_quota_is_enforced_at_produce() {
        // A tenant capped at a small byte ceiling: a produce within budget is acked; one that would
        // cross the ceiling is refused fail-closed BEFORE it reaches the log.
        let auth = mt_auth(
            &[(
                b"tok-y-777777777777777777777777777",
                &[Scope::Publish],
                "acme",
            )],
            &[(
                "acme",
                crate::tenant::TenantQuotas {
                    max_storage_bytes: Some(98),
                    ..Default::default()
                },
            )],
        );
        let e = mt_engine(&auth);
        let mut a = mt_session(&e, &auth, 1, b"tok-y-777777777777777777777777777", false);
        let mut out = Vec::new();
        // Each message has 44 bytes more in the log than its payload.
        a.process(&e, &pub_frame(b"12345"), &mut out).unwrap(); // 49 bytes, ok
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        out.clear();
        a.process(&e, &pub_frame(b"123456"), &mut out).unwrap(); // 49 + 50 = 99 > 98, refused
        let (ty, body) = one_response(&out);
        assert_eq!(ty, FrameType::Err, "the over-ceiling produce is refused");
        assert!(String::from_utf8_lossy(&body).contains("ERR_TENANT_MAX_STORAGE_BYTES"));
        // The refused record never reached the log (still just the one accepted record).
        assert_eq!(e.engine_mut().stream_head("acme").get(), 1);
    }

    #[test]
    fn a_single_tenant_connection_is_byte_identical_on_the_default_path() {
        // With NO tenant (a no-auth loopback session), a plain Pub takes the historical root path: a
        // PubAck at offset 0, the record in the ROOT log "", and NO tenant-scoped stream is minted.
        let e = DirectEngine::new(engine());
        let mut s = Session::new();
        let mut out = Vec::new();
        s.process(&e, &frame(FrameType::Connect, b""), &mut out)
            .unwrap();
        out.clear();
        s.process(&e, &pub_frame(b"plain"), &mut out).unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck);
        assert_eq!(
            e.engine_mut().stream_head("").get(),
            1,
            "the record is in the shared root log"
        );
        assert_eq!(
            e.engine_mut().named_stream_count(),
            0,
            "no tenant stream is minted"
        );
    }

    #[test]
    fn a_multi_tenant_fetch_reads_only_the_tenants_stream_not_root() {
        // Cross-tenant leak regression (review BLOCKING #1): the batch FETCH used to drain the ROOT
        // default stream regardless of the consumer's bound (tenant) stream. A tenant's Sub+Fetch must
        // return ONLY its own records — never a root/no-tenant principal's — nor lease them away from a
        // root consumer.
        let e = DirectEngine::new(engine());
        // A no-tenant principal's record already sits in the shared ROOT default log.
        produce(&e, b"root-secret");
        let auth = mt_auth(
            &[(
                b"tok-f-888888888888888888888888888",
                &[Scope::Publish, Scope::Subscribe],
                "acme",
            )],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-f-888888888888888888888888888", false);
        a.process(&e, &pub_frame(b"A-data"), &mut Vec::new())
            .unwrap();
        // Bind a work-group on the tenant default stream, then FETCH.
        a.process(&e, &frame(FrameType::Sub, b"g"), &mut Vec::new())
            .unwrap();
        let mut out = Vec::new();
        a.process(&e, &fetch_frame(8, 0, 0, true), &mut out)
            .unwrap();
        assert_eq!(
            delivered_payloads(&out),
            vec![b"A-data".to_vec()],
            "the tenant's Fetch reads ONLY its own stream, never the root log"
        );
        // The root record was neither delivered to the tenant nor leased away from a root consumer: a
        // fresh competing poll on the ROOT group still finds it available.
        let root_poll = e
            .engine_mut()
            .poll_now_in_member("g", MemberId::new(99))
            .unwrap();
        match root_poll {
            Poll::Message(d) => assert_eq!(d.record.payload.as_ref(), b"root-secret"),
            _ => panic!("the root record must remain available (not leased by the tenant's Fetch)"),
        }
    }

    #[test]
    fn a_multi_tenant_cumulative_ack_cannot_touch_the_root_broadcast_namespace() {
        // Cross-tenant leak regression (review BLOCKING #2): a root broadcast group holds a durable
        // cursor. A tenant consumer's CumulativeAck (naming that group) must be REJECTED before it
        // reaches the engine — never reading root's durable_head via the out-of-range error, never
        // advancing the root broadcast cursor.
        let e = DirectEngine::new(engine());
        e.engine_mut().set_broadcast_in("bcast", true).unwrap();
        produce(&e, b"m0");
        produce(&e, b"m1");
        let auth = mt_auth(
            &[(
                b"tok-k-999999999999999999999999999",
                &[Scope::Publish, Scope::Subscribe],
                "acme",
            )],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-k-999999999999999999999999999", false);
        // Bind a group on the tenant stream (self.stream = "acme", non-empty), then try a broadcast
        // cumulative-ack naming the ROOT broadcast group with a large up_to.
        a.process(&e, &frame(FrameType::Sub, b"g"), &mut Vec::new())
            .unwrap();
        let mut ca = Vec::new();
        ironbus_proto::message::encode_cumulative_ack(
            &ironbus_proto::message::CumulativeAckBody {
                up_to: 999,
                group: b"bcast",
            },
            &mut ca,
        );
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::CumulativeAck, &ca), &mut out)
            .unwrap();
        let (ty, body) = one_response(&out);
        assert_eq!(
            ty,
            FrameType::Err,
            "a tenant consumer's cumulative-ack is refused"
        );
        assert!(
            String::from_utf8_lossy(&body)
                .contains(crate::codes::ErrorCode::ERR_CUMULATIVE_ACK_NOT_ALLOWED.as_str()),
            "typed refusal (no root durable_head leaked via an out-of-range error): {:?}",
            String::from_utf8_lossy(&body)
        );
        // The root broadcast cursor was NOT advanced — no cross-namespace write.
        assert_eq!(
            e.engine_mut().committed_offset_in("bcast").get(),
            0,
            "the root broadcast cursor is untouched by the tenant"
        );
    }

    #[test]
    fn a_tenant_cannot_commit_or_rollback_another_tenants_txn() {
        // The transaction keyspace is scoped per tenant (review upgrade of non-blocking #1): tenant b
        // cannot commit/rollback tenant a's prepared txn even with the identical opaque txn_id.
        let e = DirectEngine::new(engine());
        let auth = mt_auth(
            &[
                (
                    b"tok-t-a01010101010101010101010101",
                    &[Scope::Publish],
                    "acme",
                ),
                (
                    b"tok-t-b01010101010101010101010101",
                    &[Scope::Publish],
                    "globex",
                ),
            ],
            &[],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-t-a01010101010101010101010101", false);
        let mut b = mt_session(&e, &auth, 2, b"tok-t-b01010101010101010101010101", false);
        let mut prep = Vec::new();
        ironbus_proto::message::encode_txn_prepare(
            &ironbus_proto::message::TxnPrepareBody {
                txn_id: b"tx1",
                stream_id: b"",
                pub_body: &pub_body(b"A-txn"),
            },
            &mut prep,
        )
        .unwrap();
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::TxnPrepare, &prep), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "a's prepare acked");
        let mut resolve = Vec::new();
        ironbus_proto::message::encode_txn_resolve(
            &ironbus_proto::message::TxnResolveBody { txn_id: b"tx1" },
            &mut resolve,
        )
        .unwrap();
        // b tries to commit the SAME opaque id: unknown in b's scoped keyspace -> Err.
        let mut out = Vec::new();
        b.process(&e, &frame(FrameType::TxnCommit, &resolve), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Err,
            "b cannot commit a's txn (scoped keyspace)"
        );
        // a commits its OWN txn successfully.
        let mut out = Vec::new();
        a.process(&e, &frame(FrameType::TxnCommit, &resolve), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAck,
            "a commits its own txn"
        );
    }

    // ===== Batched + zero-copy Tier-W work-queue delivery (#546, M1-I8) ===========================
    //
    // A `DeliverBatch`-capable ROOT Tier-W consumer receives a contiguous run of LEASED records as ONE
    // zero-copy `DeliverBatch` (its sealed prefix spliced verbatim via `read_range_raw`) instead of N
    // per-record `Deliver` frames — while EVERY per-message semantic is preserved because the batch
    // drains through the SAME per-record `poll_now_in_member` the unbatched path uses and only defers the
    // WIRE framing. The crux is the SHARED lease generation: the reused batch frame carries one
    // `generation`, so the run's leases are resealed to ONE generation, which is sound because fencing is
    // per-OFFSET (see `LeaseTable::reseal_from_to`), and the reseal is GATED on the run's staged
    // generations (#1168) so it can never clobber a competitor's mid-drain reclaim. These tests pin: the
    // batched wire shape, the staged-generation reseal gate, per-record ack
    // (by offset) with generation fencing, per-record nack redelivery, visibility-timeout redelivery of
    // the un-acked, per-record MaxDeliver -> DLQ, key_shared per-key routing, the encrypted / active-tail
    // per-record fallback (never zero-copy ciphertext), the credit bound, order, and single-record parity.

    /// Connects a `DeliverBatch`-capable ROOT Tier-W consumer (competing by default; NOT marked
    /// streaming, so `Flow`/poll LEASES each record) with member id `member`, subscribed to `group`.
    fn tierw_batch_session<C: Clock + Clone + 'static>(
        e: &DirectEngine<InMemoryFs, C>,
        member: MemberId,
        group: &[u8],
    ) -> Session {
        let mut s = Session::with_member_id(member);
        let mut out = Vec::new();
        s.process(
            e,
            &frame(FrameType::Connect, &batch_connect_body(true, true)),
            &mut out,
        )
        .unwrap();
        let info = ironbus_proto::message::decode_info(&one_response(&out).1).unwrap();
        assert!(info.deliver_batch, "the server confirms DeliverBatch");
        out.clear();
        s.process(e, &frame(FrameType::Sub, group), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "SUB acked");
        s
    }

    /// Every delivered record in a (possibly mixed `DeliverBatch` + per-record `Deliver`) Tier-W
    /// response, as `(offset, generation, payload)` in wire order — decoded EXACTLY the way a batch-capable
    /// client reconstructs them (a batch expands POSITIONALLY, each frame CRC-verified). Advisories
    /// (`DeadLetter` / `GapMarker` / `FlowEnd`) are ignored.
    fn tierw_deliveries(out: &[u8]) -> Vec<(u64, u64, Vec<u8>)> {
        let mut v = Vec::new();
        for (ty, body) in decode_all(out) {
            match ty {
                FrameType::DeliverBatch => {
                    for r in decode_batch_records(&body) {
                        v.push((r.0, r.1, r.6));
                    }
                }
                FrameType::Deliver => {
                    let d = decode_deliver(&body).unwrap();
                    v.push((d.offset, d.generation, d.payload.to_vec()));
                }
                _ => {}
            }
        }
        v
    }

    #[test]
    fn tierw_batch_delivers_a_contiguous_run_as_one_zero_copy_deliverbatch() {
        // HEADLINE: a batch-capable Tier-W consumer gets a contiguous leased run as ONE `DeliverBatch`
        // (zero-copy `read_range_raw`), not N `Deliver` frames — records in offset order, ONE shared
        // generation, each record leased. A per-record (batch-INCAPABLE) consumer over the SAME log gets
        // byte-for-byte the same records as N `Deliver`s, proving the batch is purely a delivery encoding.
        let e = DirectEngine::new(engine());
        for i in 0..8u8 {
            produce_kh(&e, &[i], &[i, 1], &[i; 5]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let out = flow(&mut s, &e, 64);
        let frames = decode_all(&out);
        // Zero-copy: at least one `DeliverBatch` (the sealed contiguous run) — never a per-record run.
        let batch = frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::DeliverBatch)
            .expect("the contiguous sealed run ships as a DeliverBatch (raw_byte_range zero-copy)");
        let (header, _) = ironbus_proto::message::decode_deliver_batch(&batch.1).unwrap();
        assert!(
            header.record_count >= 2,
            "a real (>=2 record) batch, not a degenerate one"
        );
        // Order preserved and every record present, in offset order.
        let got = tierw_deliveries(&out);
        assert_eq!(
            got.iter().map(|r| r.0).collect::<Vec<_>>(),
            (0..8).collect::<Vec<u64>>(),
            "offsets 0..8 in order"
        );
        for (i, r) in got.iter().enumerate() {
            assert_eq!(
                r.2,
                vec![u8::try_from(i).unwrap(); 5],
                "payload of offset {i}"
            );
        }
        // ONE shared generation across the whole batch (what the reused frame carries).
        let g = got[0].1;
        assert!(
            got.iter().all(|r| r.1 == g),
            "one shared generation across the batch"
        );
        // Every record is leased (in-flight): the FlowEnd count is 8 and a re-Flow (nothing expired)
        // draws nothing new.
        let flowend = frames
            .iter()
            .find(|(ty, _)| *ty == FrameType::FlowEnd)
            .unwrap();
        assert_eq!(u32::from_le_bytes(flowend.1[..4].try_into().unwrap()), 8);
        let again = tierw_deliveries(&flow(&mut s, &e, 64));
        assert!(
            again.is_empty(),
            "all 8 are leased in-flight; a re-Flow draws nothing"
        );
    }

    #[test]
    fn tierw_batch_per_record_ack_commits_only_that_record_and_fences_a_stale_generation() {
        // Per-record ack IN a batch: acking one offset commits ONLY that record (the others stay leased),
        // and an ack under the WRONG generation is fenced — exactly the per-record contract, over a batch.
        let e = DirectEngine::new(engine());
        for i in 0..5u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let got = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(got.len(), 5);
        let g = got[0].1; // the shared batch generation
        assert_eq!(e.engine_mut().committed_offset_in("g").get(), 0);
        // Ack offset 2 OUT OF ORDER: Acked, but the cursor does NOT advance (0,1 still un-acked ahead).
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, 2, g),
            vec![1u8],
            "offset 2 acked"
        );
        assert_eq!(
            e.engine_mut().committed_offset_in("g").get(),
            0,
            "an out-of-order ack of one batched record does not advance the cursor"
        );
        // A stale-generation ack of offset 3 is FENCED (status 0) — the shared generation still fences
        // per offset, so a wrong token can never commit a batched record.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, 3, g.wrapping_add(1)),
            vec![0u8],
            "a wrong-generation ack of a batched record is fenced"
        );
        // Ack 0 and 1 (correct generation): now 0,1,2 are contiguously committed -> cursor 3. Offset 3
        // was fenced above, so it is NOT committed (the cursor stops at 3, not 4).
        assert_eq!(ack_reply(&mut s, &e, AckOp::Ack, 0, g), vec![1u8]);
        assert_eq!(ack_reply(&mut s, &e, AckOp::Ack, 1, g), vec![1u8]);
        assert_eq!(
            e.engine_mut().committed_offset_in("g").get(),
            3,
            "0,1,2 committed contiguously; the fenced offset 3 is NOT committed"
        );
    }

    #[test]
    fn tierw_batch_reseal_skips_an_offset_a_competitor_reclaimed_mid_drain() {
        // THE #1168 RACE: under a pathological near-zero visibility window, a COMPETING consumer can
        // reclaim a staged offset between the staging drain and the flush's reseal, drawing a
        // strictly-greater generation. The gated reseal must SKIP that offset — the competitor's
        // generation survives, so ITS ack is NOT fenced — while the rest of the run reseals to the
        // shared generation exactly as before. The skipped offset is still delivered in place under the
        // (stale) shared generation (positional batch frame), and THIS session's ack of it is the one
        // the engine fences: the correct at-least-once outcome. An UNGATED reseal inverts this — it
        // clobbers the competitor's generation, this session's stale ack lands, and the competitor's
        // legitimate ack is fenced into a spurious extra redelivery.
        //
        // The interleave cannot occur inside one synchronous `process` call, so the test drives the
        // REAL machinery at its seams: it stages the run exactly as the drain arm does (per-record
        // `poll_now_in_member` claims), interposes the competitor's reclaim, then calls the REAL
        // `flush_run`.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        for i in 0..3u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        // STAGE offsets 0..3 exactly as the batched drain arm does: claim each through the ordinary
        // per-record poll, and stage record + claim generation in the run.
        let mut run = StagedRun::new();
        for _ in 0..3 {
            let d = match e
                .engine_mut()
                .poll_now_in_member("g", MemberId::new(1))
                .unwrap()
            {
                Poll::Message(d) => d,
                other => panic!("expected a message to stage, got {other:?}"),
            };
            if run.is_empty() {
                run.begin(d.offset.get(), d.token.generation);
            }
            run.push(d.record, d.token.generation);
        }
        let shared = run.shared_generation;
        // MID-DRAIN RECLAIM (the pathological near-zero visibility window): every staged lease expires
        // and a competitor reclaims offset 0, drawing a generation strictly above every staged one.
        clock.advance_monotonic_nanos(31);
        let competitor = match e
            .engine_mut()
            .poll_now_in_member("g", MemberId::new(2))
            .unwrap()
        {
            Poll::Message(d) => d,
            other => panic!("expected the competitor to reclaim a message, got {other:?}"),
        };
        assert_eq!(
            competitor.offset.get(),
            0,
            "the competitor reclaimed the staged offset 0"
        );
        assert!(
            competitor.token.generation > shared,
            "the reclaim generation sits strictly above the staged shared generation"
        );
        // FLUSH the staged run through the real reseal path.
        let mut out = Vec::new();
        let delivered = s.flush_run(&e, &mut run, &mut out).unwrap();
        // The skipped offset is still DELIVERED in place under the (stale) shared generation: the batch
        // frame is positional, and the stale token is harmless (its ack fences below).
        assert_eq!(delivered, 3, "the whole run is delivered, skip included");
        let got = tierw_deliveries(&out);
        assert_eq!(
            got.iter().map(|r| r.0).collect::<Vec<_>>(),
            vec![0, 1, 2],
            "offsets 0..3 delivered in order"
        );
        assert!(
            got.iter().all(|r| r.1 == shared),
            "the wire carries the shared generation for every record, the skipped one included"
        );
        // THIS session's ack of the reclaimed offset is the one FENCED.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Ack, 0, shared),
            vec![0u8],
            "the staging session's stale ack of the reclaimed offset is fenced"
        );
        // THE HEADLINE: the competitor's generation survived the flush, so its ack is NOT fenced.
        assert_eq!(
            e.engine_mut().ack_in("g", &competitor.token),
            crate::engine::AckResult::Acked,
            "the competitor's legitimate ack lands — its reclaim was not clobbered"
        );
        // The rest of the run resealed exactly as before: offsets 1 and 2 ack under the shared
        // generation.
        assert_eq!(ack_reply(&mut s, &e, AckOp::Ack, 1, shared), vec![1u8]);
        assert_eq!(ack_reply(&mut s, &e, AckOp::Ack, 2, shared), vec![1u8]);
        assert_eq!(
            e.engine_mut().committed_offset_in("g").get(),
            3,
            "every record committed exactly once: 0 by the competitor, 1 and 2 by this session"
        );
    }

    #[test]
    fn tierw_batch_staged_generations_track_each_run_exactly_across_a_multi_run_pass() {
        // #1168: ONE drain pass that flushes MULTIPLE runs must gate each run's reseal on THAT run's
        // OWN staged generations — the staged set has to clear and re-fill in lockstep from run to run.
        // Setup: a per-record peer leases offsets 0,1,2, then requeues 0 and 1 (keeping 2 in-flight),
        // so the batch consumer's single Flow drains the redelivered [0,1], skips the in-flight 2, and
        // drains [3,4,5]: two multi-record flush_run calls in one pass. If the first run's staged set
        // leaked into (or misaligned) the second run's gate, the second reseal would be skipped and its
        // shared-generation acks would fence.
        let e = DirectEngine::new(engine());
        for i in 0..6u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        // The batch-INCAPABLE per-record peer: lease 0,1,2, requeue 0 and 1 immediately (delay 0).
        let mut peer = Session::with_member_id(MemberId::new(9));
        let mut pout = Vec::new();
        peer.process(
            &e,
            &frame(FrameType::Connect, &batch_connect_body(true, false)),
            &mut pout,
        )
        .unwrap();
        pout.clear();
        peer.process(&e, &frame(FrameType::Sub, b"g"), &mut pout)
            .unwrap();
        assert_eq!(one_response(&pout).0, FrameType::Ok, "peer SUB acked");
        let held = tierw_deliveries(&flow(&mut peer, &e, 3));
        assert_eq!(
            held.iter().map(|r| r.0).collect::<Vec<_>>(),
            vec![0, 1, 2],
            "the peer leased 0,1,2 per-record"
        );
        assert_eq!(ack_reply(&mut peer, &e, AckOp::Nack, 0, held[0].1), vec![1]);
        assert_eq!(ack_reply(&mut peer, &e, AckOp::Nack, 1, held[1].1), vec![1]);
        // The batch consumer's ONE Flow: redelivered [0,1] + fresh [3,4,5], with 2 held by the peer.
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let got = tierw_deliveries(&flow(&mut s, &e, 64));
        let mut offsets = got.iter().map(|r| r.0).collect::<Vec<_>>();
        offsets.sort_unstable();
        assert_eq!(
            offsets,
            vec![0, 1, 3, 4, 5],
            "the pass delivered the two non-contiguous runs and skipped the peer-held 2"
        );
        let gen_of = |o: u64| got.iter().find(|r| r.0 == o).unwrap().1;
        // Two runs, each under its OWN shared generation (two separate reseals in one pass).
        assert_eq!(gen_of(0), gen_of(1), "run [0,1] shares one generation");
        assert_eq!(gen_of(3), gen_of(4), "run [3,4,5] shares one generation");
        assert_eq!(gen_of(4), gen_of(5), "run [3,4,5] shares one generation");
        assert_ne!(
            gen_of(0),
            gen_of(3),
            "the two runs resealed independently, each to its own shared generation"
        );
        // THE EXACTNESS PIN: every record acks cleanly under its run's wire generation. Each run's
        // engine reseal must therefore have run with THAT run's exact staged set — a leaked or
        // misaligned set would have skipped a reseal and fenced these acks.
        for (offset, generation, _) in &got {
            assert_eq!(
                ack_reply(&mut s, &e, AckOp::Ack, *offset, *generation),
                vec![1u8],
                "offset {offset} acks under its run's shared generation"
            );
        }
        // The peer settles its held record; the whole log commits.
        assert_eq!(ack_reply(&mut peer, &e, AckOp::Ack, 2, held[2].1), vec![1]);
        assert_eq!(
            e.engine_mut().committed_offset_in("g").get(),
            6,
            "all six records committed exactly once"
        );
    }

    #[test]
    fn tierw_batch_per_record_nack_redelivers_only_that_record() {
        // Per-record nack IN a batch: nacking one offset requeues ONLY it; the next Flow redelivers just
        // that record (the others stay leased). Proves a batch is N independent leases, not one.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
        for i in 0..5u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let got = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(got.len(), 5);
        let g = got[0].1;
        // Nack offset 2 with the shared generation, immediate (delay 0): it becomes claimable at once.
        assert_eq!(
            ack_reply(&mut s, &e, AckOp::Nack, 2, g),
            vec![1u8],
            "nack accepted"
        );
        // The re-Flow redelivers ONLY offset 2 (0,1,3,4 are still leased in-flight, not expired).
        let redelivered = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(
            redelivered.iter().map(|r| r.0).collect::<Vec<_>>(),
            vec![2u64],
            "only the nacked record redelivers"
        );
        assert_eq!(redelivered[0].2, vec![2u8], "the nacked record's payload");
    }

    #[test]
    fn tierw_batch_visibility_timeout_redelivers_the_unacked_records() {
        // Visibility timeout over a batch: ack ONE record, let the lease window elapse, and only the
        // UN-acked batched records redeliver — the acked one never does.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5)); // visibility 30ns
        for i in 0..3u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let got = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(got.iter().map(|r| r.0).collect::<Vec<_>>(), vec![0, 1, 2]);
        let g = got[0].1;
        // Ack offset 0; advance PAST the visibility window so 1 and 2 expire.
        assert_eq!(ack_reply(&mut s, &e, AckOp::Ack, 0, g), vec![1u8]);
        clock.advance_monotonic_nanos(50);
        let redelivered = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(
            redelivered.iter().map(|r| r.0).collect::<Vec<_>>(),
            vec![1u64, 2u64],
            "only the un-acked batched records redeliver after the visibility timeout"
        );
    }

    #[test]
    fn tierw_batch_maxdeliver_dead_letters_each_record_individually() {
        // MaxDeliver -> DLQ per record IN a batch: with max_deliver=1, the batch delivers once, and after
        // the visibility timeout EACH batched offset that exceeds its cap is dead-lettered individually
        // (one DeadLetter advisory per record), never redelivered.
        let clock = Arc::new(ManualClock::new());
        let e = DirectEngine::new(engine_with(Arc::clone(&clock), 1)); // max_deliver = 1
        for i in 0..3u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let got = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(got.len(), 3, "the batch delivers all three once");
        // Expire the leases; the next poll of each finds attempt 2 > max_deliver 1 -> dead-letter.
        clock.advance_monotonic_nanos(50);
        let out = flow(&mut s, &e, 64);
        let frames = decode_all(&out);
        let dead: Vec<u64> = frames
            .iter()
            .filter(|(ty, _)| *ty == FrameType::DeadLetter)
            .map(|(_, b)| {
                ironbus_proto::message::decode_dead_letter(b)
                    .unwrap()
                    .offset
            })
            .collect();
        assert_eq!(
            dead,
            vec![0, 1, 2],
            "each batched record is dead-lettered individually, in order"
        );
        assert!(
            tierw_deliveries(&out).is_empty(),
            "a dead-lettered record is never redelivered"
        );
    }

    #[test]
    fn tierw_batch_preserves_key_shared_per_key_routing() {
        // key_shared routing IN the batch path: a key's records go ONLY to its owning member, in order —
        // batching (which stages non-contiguous key_shared runs as length-1 per-record frames) does not
        // reroute a single record. The non-owner never sees the key.
        let e = DirectEngine::new(engine());
        e.engine_mut()
            .set_configured_key_shared_groups(["shared".to_string()]);
        let m1 = MemberId::new(101);
        let m2 = MemberId::new(202);
        let mut s1 = tierw_batch_session(&e, m1, b"shared");
        let mut s2 = tierw_batch_session(&e, m2, b"shared");
        assert_eq!(
            e.engine_mut().key_ordering_in_stream("", "shared"),
            KeyOrdering::KeyShared
        );
        let key = (0..2000u32)
            .map(|n| format!("k{n}").into_bytes())
            .find(|k| {
                matches!(
                    e.engine_mut()
                        .route_decision_in_stream("", "shared", m1, k, Offset::ZERO),
                    Some(ironbus_core::keyshared::RouteDecision::Deliver)
                )
            })
            .expect("a key owned by m1");
        produce_keyed(&e, &key, b"first");
        produce_keyed(&e, &key, b"second");
        // The non-owner sees nothing for this key.
        assert!(
            tierw_deliveries(&flow(&mut s2, &e, 64)).is_empty(),
            "the non-owner never receives the key's records"
        );
        // The owner gets the first (the key is then busy until acked).
        let got = tierw_deliveries(&flow(&mut s1, &e, 64));
        assert_eq!(
            got.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
            vec![b"first".to_vec()]
        );
        let (off, gen) = (got[0].0, got[0].1);
        assert_eq!(ack_reply(&mut s1, &e, AckOp::Ack, off, gen), vec![1u8]);
        // Then the second delivers to the same owner, in per-key order.
        let got2 = tierw_deliveries(&flow(&mut s1, &e, 64));
        assert_eq!(
            got2.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
            vec![b"second".to_vec()]
        );
    }

    #[test]
    fn tierw_batch_falls_back_to_per_record_for_the_unsealed_remainder() {
        // The RAW + PER-RECORD-TAIL split, which is ALSO the encrypted-log fallback path. `read_range_raw`
        // serves at most ONE sealed segment, so a run that spans several small segments ships as a
        // `DeliverBatch` (the sealed prefix, zero-copy) PLUS per-record `Deliver`s for the remainder —
        // exercising the `for i in sealed..count` per-record tail loop in `flush_run`. That per-record tail
        // is EXACTLY the whole-batch path an at-rest-encrypted log takes: `Log::read_range_raw` fail-closes
        // an encrypted range to an EMPTY raw run (`sealed == 0`, never ciphertext; the storage-layer test
        // pins that), so the entire batch flushes through this same per-record loop, decrypted-on-read.
        // Whatever the split, EVERY record is delivered exactly once, in offset order, with its payload.
        let e = DirectEngine::new(small_segment_engine()); // 160-byte segments, max_in_flight 10
        for i in 0..10u8 {
            produce_kh(&e, &[i], b"hh", &[i; 8]);
        }
        assert!(
            e.engine_mut().segment_count() >= 2,
            "the small cap rolled the run across several sealed segments"
        );
        // The engine's own raw read for the whole run is bounded to ONE segment, so the remainder must
        // ship per-record (the same shape an encrypted `read_range_raw` — which returns 0 — forces).
        let raw = e
            .with(|eng| eng.work_batch_raw_in(Offset::new(0), 10))
            .unwrap()
            .unwrap();
        assert!(
            usize::try_from(raw.record_count).unwrap() < 10,
            "a multi-segment run is not fully covered by one zero-copy segment read"
        );
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let out = flow(&mut s, &e, 64);
        let frames = decode_all(&out);
        assert!(
            frames.iter().any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "the sealed prefix ships zero-copy as a DeliverBatch"
        );
        assert!(
            frames.iter().any(|(ty, _)| *ty == FrameType::Deliver),
            "the unsealed remainder ships as per-record Deliver (the encrypted whole-batch path)"
        );
        let got = tierw_deliveries(&out);
        assert_eq!(
            got.iter().map(|r| r.0).collect::<Vec<_>>(),
            (0..10).collect::<Vec<u64>>(),
            "every record delivered once, in order, across the split (max_in_flight 10)"
        );
        for (i, r) in got.iter().enumerate() {
            assert_eq!(
                r.2,
                vec![u8::try_from(i).unwrap(); 8],
                "payload of offset {i} (plaintext, not ciphertext)"
            );
        }
        // ONE shared generation spans the batch AND the per-record tail (same run, one fence).
        let g = got[0].1;
        assert!(
            got.iter().all(|r| r.1 == g),
            "one shared generation across batch + tail"
        );
    }

    #[test]
    fn tierw_single_record_run_ships_as_a_plain_deliver_not_a_batch() {
        // Single-record parity: a length-1 run ships as ONE per-record `Deliver` (byte-for-byte the
        // unbatched path), never a degenerate 1-record `DeliverBatch`.
        let e = DirectEngine::new(engine());
        produce_kh(&e, b"k", b"h", b"solo");
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        let out = flow(&mut s, &e, 64);
        let frames = decode_all(&out);
        assert!(
            !frames.iter().any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "a single record is a plain Deliver, not a batch"
        );
        let got = tierw_deliveries(&out);
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].0, got[0].2.clone()), (0u64, b"solo".to_vec()));
    }

    #[test]
    fn tierw_non_batch_consumer_is_byte_for_byte_per_record() {
        // BACK-COMPAT: a consumer that did NOT negotiate DeliverBatch still gets per-record `Deliver`
        // frames over the SAME log — the batched path is strictly opt-in.
        let e = DirectEngine::new(engine());
        for i in 0..4u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = connect_and_sub(&e, MemberId::new(1), b"g");
        let out = flow(&mut s, &e, 64);
        assert!(
            !decode_all(&out)
                .iter()
                .any(|(ty, _)| *ty == FrameType::DeliverBatch),
            "a non-batch consumer never receives a DeliverBatch"
        );
        assert_eq!(delivered_offsets(&out), vec![0, 1, 2, 3]);
    }

    #[test]
    fn tierw_batch_respects_the_credit_and_in_flight_bounds() {
        // BOUND: the batch never delivers more than the min of the requested credit and the group's
        // max_in_flight window (10 here) — the batch is a bounded encoding of the SAME bounded drain.
        let e = DirectEngine::new(engine()); // max_in_flight = 10
        for i in 0..30u8 {
            produce_kh(&e, &[i], b"", &[i]);
        }
        let mut s = tierw_batch_session(&e, MemberId::new(1), b"g");
        // Ask for far more than the window; the drain is capped at max_in_flight = 10.
        let got = tierw_deliveries(&flow(&mut s, &e, 64));
        assert_eq!(
            got.iter().map(|r| r.0).collect::<Vec<_>>(),
            (0..10).collect::<Vec<u64>>(),
            "the batched run is bounded by max_in_flight (10), in order"
        );
    }

    // ================================================================================================
    // #1163 — CONTROLLED cross-tenant IMPORT / EXPORT (multi-tenant phase-2). The AUTHZ suite driven
    // through REAL sessions over a REAL engine: an import crosses the (otherwise absolute) tenant
    // boundary ONLY with a matching export; without one it is a typed reject and NO data crosses;
    // an importer reaches EXACTLY the grant and nothing beyond it; the export's direction is
    // respected; revoking the export cuts the import off; a non-imported name stays isolated
    // (phase-1); two importers of one export are independent. A leak here is a cross-tenant BREACH.
    // ================================================================================================

    /// An audience over an explicit tenant allowlist.
    fn aud(names: &[&str]) -> crate::tenant::Audience {
        crate::tenant::Audience::Tenants(
            names
                .iter()
                .map(|n| crate::tenant::TenantId::parse(n).unwrap())
                .collect(),
        )
    }

    fn export_stream(
        name: &str,
        audience: crate::tenant::Audience,
        subscribe: bool,
        publish: bool,
    ) -> crate::tenant::Export {
        crate::tenant::Export {
            kind: crate::tenant::ShareKind::Stream,
            name: name.to_string(),
            audience,
            direction: crate::tenant::GrantDirection { subscribe, publish },
        }
    }

    fn export_subject(
        name: &str,
        audience: crate::tenant::Audience,
        subscribe: bool,
        publish: bool,
    ) -> crate::tenant::Export {
        crate::tenant::Export {
            kind: crate::tenant::ShareKind::Subject,
            name: name.to_string(),
            audience,
            direction: crate::tenant::GrantDirection { subscribe, publish },
        }
    }

    fn import_stream(from: &str, remote: &str, local: &str) -> crate::tenant::Import {
        crate::tenant::Import {
            kind: crate::tenant::ShareKind::Stream,
            from: crate::tenant::TenantId::parse(from).unwrap(),
            remote: remote.to_string(),
            local: local.to_string(),
        }
    }

    fn import_subject(from: &str, remote: &str, local: &str) -> crate::tenant::Import {
        crate::tenant::Import {
            kind: crate::tenant::ShareKind::Subject,
            from: crate::tenant::TenantId::parse(from).unwrap(),
            remote: remote.to_string(),
            local: local.to_string(),
        }
    }

    /// Builds an auth config: identities each bound to a tenant, PLUS a cross-tenant sharing registry
    /// built from the given per-tenant exports and imports. The tenant + the grants are properties of
    /// the credential/config — the client never supplies them.
    fn share_auth(
        specs: &[(&[u8], &[Scope], &str)],
        exports: &[(&str, crate::tenant::Export)],
        imports: &[(&str, crate::tenant::Import)],
    ) -> Arc<AuthConfig> {
        use crate::tenant::{Export, Import, SharingRegistry, TenantId};
        let mut cfg = AuthConfig::new();
        for (i, (token, scopes, tenant)) in specs.iter().enumerate() {
            cfg.add_identity(Identity {
                name: format!("id{i}"),
                scopes: ScopeSet::from_scopes(scopes),
                credential: CredentialSet::Bearer {
                    digests: vec![
                        crate::auth::parse_token_digest_hex(&sha256_hex_token(token)).unwrap(),
                    ],
                },
                tenant: Some(TenantId::parse(tenant).unwrap()),
            });
        }
        let mut ex_map: std::collections::HashMap<TenantId, Vec<Export>> =
            std::collections::HashMap::new();
        for (who, ex) in exports {
            ex_map
                .entry(TenantId::parse(who).unwrap())
                .or_default()
                .push(ex.clone());
        }
        let mut im_map: std::collections::HashMap<TenantId, Vec<Import>> =
            std::collections::HashMap::new();
        for (who, im) in imports {
            im_map
                .entry(TenantId::parse(who).unwrap())
                .or_default()
                .push(im.clone());
        }
        cfg.set_sharing(Arc::new(SharingRegistry::new(ex_map, im_map)));
        Arc::new(cfg)
    }

    /// The typed code carried on an `Err` reply (asserting the reply IS an `Err`).
    fn err_code(out: &[u8]) -> Option<ironbus_proto::err::ServerErrorCode> {
        let (ty, body) = one_response(out);
        assert_eq!(ty, FrameType::Err, "expected an Err frame");
        ironbus_proto::err::decode_err_body(&body).code
    }

    fn subsub_frame(subject: &[u8], group: &[u8], mode: u8) -> Vec<u8> {
        let mut s = Vec::new();
        ironbus_proto::message::encode_sub_subject(
            &ironbus_proto::message::SubSubjectBody {
                subject,
                group,
                filter_mode: mode,
            },
            &mut s,
        )
        .unwrap();
        frame(FrameType::SubSubject, &s)
    }

    fn bind_frame(stream: &[u8], pattern: &[u8]) -> Vec<u8> {
        let mut b = Vec::new();
        ironbus_proto::message::encode_bind_subject(
            &ironbus_proto::message::BindSubjectBody {
                stream_id: stream,
                pattern,
            },
            &mut b,
        )
        .unwrap();
        frame(FrameType::BindSubject, &b)
    }

    fn pubsub_frame(subject: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut p = Vec::new();
        ironbus_proto::message::encode_pub_subject(
            &ironbus_proto::message::PubSubjectBody {
                subject,
                pub_body: &pub_body(payload),
            },
            &mut p,
        )
        .unwrap();
        frame(FrameType::PubSubject, &p)
    }

    #[test]
    fn stream_import_reads_the_exporters_stream_only_with_a_matching_export() {
        // acme exports its stream "orders" (subscribe) to globex; globex imports it as "partner".
        // globex naming its alias reads acme's stream — the ONE controlled crossing.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-1aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-1bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[(
                "acme",
                export_stream("orders", aud(&["globex"]), true, false),
            )],
            &[("globex", import_stream("acme", "orders", "partner"))],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-1aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-1bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        let mut out = Vec::new();
        a.process(&e, &pubto_frame(b"orders", b"A-shared"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::PubAck, "acme produced");
        // globex subscribes to its LOCAL alias — resolves to acme/orders.
        out.clear();
        b.process(&e, &sub_to_frame(b"partner", b"g"), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "the import bound the exporter's stream"
        );
        assert_eq!(
            delivered_payloads(&flow(&mut b, &e, 8)),
            vec![b"A-shared".to_vec()],
            "globex reads acme's exported record through the alias"
        );
        // The record physically lives in ACME's stream (globex read it cross-tenant), and globex's
        // cursor is keyed under globex — the exporter's namespace is untouched.
        assert_eq!(e.engine_mut().stream_head("acme/orders").get(), 1);
        assert!(
            !e.engine_mut().stream_exists("globex/partner"),
            "the alias never minted a stream in the importer's namespace"
        );
    }

    #[test]
    fn a_stream_import_without_a_matching_export_is_denied_and_no_data_crosses() {
        // globex imports acme's "orders" as "partner", but acme exports NOTHING → a typed reject and
        // globex never reaches acme's data. This is the core invariant: no export, no crossing.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-2aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-2bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[], // acme exports nothing
            &[("globex", import_stream("acme", "orders", "partner"))],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-2aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-2bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        a.process(&e, &pubto_frame(b"orders", b"A-secret"), &mut Vec::new())
            .unwrap();
        let mut out = Vec::new();
        b.process(&e, &sub_to_frame(b"partner", b"g"), &mut out)
            .unwrap();
        assert_eq!(
            err_code(&out),
            Some(ironbus_proto::err::ServerErrorCode::ImportNotGranted),
            "import without an export is a typed ERR_IMPORT_NOT_GRANTED reject"
        );
        // The rejected subscribe bound nothing — globex is still on its own (empty) default stream and
        // a Flow yields nothing of acme's.
        assert!(
            delivered_payloads(&flow(&mut b, &e, 8)).is_empty(),
            "no cross-tenant data leaked past the reject"
        );
    }

    #[test]
    fn a_subject_import_cannot_reach_beyond_the_export_grant() {
        // acme exports subject `orders.*` (subscribe) to globex, imported as `partner.orders`.
        // A subscribe WITHIN `orders.*` is granted; one that widens past it (a deeper `>`) is denied —
        // no wildcard escalation, no sibling subtree.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-3aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "acme",
                ),
                (
                    b"tok-b-3bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "globex",
                ),
            ],
            &[(
                "acme",
                export_subject("orders.*", aud(&["globex"]), true, false),
            )],
            &[("globex", import_subject("acme", "orders", "partner.orders"))],
        );
        // acme connects (establishing its default stream) and binds `orders.>` to a covering stream so
        // the importer's filter has a real exporter stream to bind on.
        let mut a = mt_session(&e, &auth, 1, b"tok-a-3aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        a.process(&e, &bind_frame(b"ord", b"orders.>"), &mut Vec::new())
            .unwrap();
        let mut b = mt_session(&e, &auth, 2, b"tok-b-3bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        // WITHIN the grant: `partner.orders.*` -> `orders.*` ⊑ `orders.*` -> OK.
        let mut out = Vec::new();
        b.process(&e, &subsub_frame(b"partner.orders.*", b"w", 1), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "a subscribe within the grant is allowed"
        );
        // BEYOND the grant: `partner.orders.>` -> `orders.>`, which is BROADER than `orders.*` -> denied.
        out.clear();
        b.process(&e, &subsub_frame(b"partner.orders.>", b"w2", 1), &mut out)
            .unwrap();
        assert_eq!(
            err_code(&out),
            Some(ironbus_proto::err::ServerErrorCode::ImportNotGranted),
            "widening past the export grant is denied"
        );
    }

    #[test]
    fn export_direction_is_respected_subscribe_only_denies_publish() {
        // acme exports stream "inbox" SUBSCRIBE-only to globex; globex imports it as "ai".
        // globex may READ it but a PUBLISH into it is denied — direction is enforced.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-4aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-4bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[(
                "acme",
                export_stream("inbox", aud(&["globex"]), true, false),
            )],
            &[("globex", import_stream("acme", "inbox", "ai"))],
        );
        // acme creates its inbox so the SubTo existence check passes.
        let mut a = mt_session(&e, &auth, 1, b"tok-a-4aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        a.process(&e, &pubto_frame(b"inbox", b"seed"), &mut Vec::new())
            .unwrap();
        let mut b = mt_session(&e, &auth, 2, b"tok-b-4bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        // A cross-tenant PUBLISH into a subscribe-only export is denied.
        let mut out = Vec::new();
        b.process(&e, &pubto_frame(b"ai", b"B-write"), &mut out)
            .unwrap();
        assert_eq!(
            err_code(&out),
            Some(ironbus_proto::err::ServerErrorCode::ImportNotGranted),
            "publish into a subscribe-only export is denied"
        );
        // But a READ is granted.
        out.clear();
        b.process(&e, &sub_to_frame(b"ai", b"g"), &mut out).unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "the subscribe direction is allowed"
        );
    }

    #[test]
    fn a_publish_grant_lets_the_importer_write_into_the_exporters_stream() {
        // acme exports stream "drop" PUBLISH to globex, imported as "acme-drop". globex writes into it;
        // acme reads its own stream and sees globex's record — a controlled cross-tenant WRITE.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-5aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-5bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[("acme", export_stream("drop", aud(&["globex"]), false, true))],
            &[("globex", import_stream("acme", "drop", "acme-drop"))],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-5aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        let mut b = mt_session(&e, &auth, 2, b"tok-b-5bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        let mut out = Vec::new();
        b.process(&e, &pubto_frame(b"acme-drop", b"from-globex"), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::PubAck,
            "the publish-granted cross-tenant write is acked"
        );
        // The record landed in ACME's stream, not globex's namespace.
        assert_eq!(e.engine_mut().stream_head("acme/drop").get(), 1);
        assert!(!e.engine_mut().stream_exists("globex/acme-drop"));
        // acme reads its own "drop" stream and sees globex's write.
        out.clear();
        a.process(&e, &sub_to_frame(b"drop", b"g"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert_eq!(
            delivered_payloads(&flow(&mut a, &e, 8)),
            vec![b"from-globex".to_vec()],
            "acme consumes the record globex wrote through the export"
        );
    }

    #[test]
    fn revoking_the_export_stops_the_import() {
        // With the export present, globex reads acme's stream. Rebuild the auth config WITHOUT the
        // export (a config reload) and the very same import alias now resolves to a typed reject.
        let e = DirectEngine::new(engine());
        let specs: &[(&[u8], &[Scope], &str)] = &[
            (
                b"tok-a-6aaaaaaaaaaaaaaaaaaaaaaaaaa",
                &[Scope::Publish, Scope::Subscribe],
                "acme",
            ),
            (
                b"tok-b-6bbbbbbbbbbbbbbbbbbbbbbbbbb",
                &[Scope::Publish, Scope::Subscribe],
                "globex",
            ),
        ];
        let imports = &[("globex", import_stream("acme", "orders", "partner"))];
        // Phase A: export present.
        let granted = share_auth(
            specs,
            &[(
                "acme",
                export_stream("orders", aud(&["globex"]), true, false),
            )],
            imports,
        );
        let mut a = mt_session(&e, &granted, 1, b"tok-a-6aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        a.process(&e, &pubto_frame(b"orders", b"A-shared"), &mut Vec::new())
            .unwrap();
        let mut b = mt_session(&e, &granted, 2, b"tok-b-6bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        let mut out = Vec::new();
        b.process(&e, &sub_to_frame(b"partner", b"g"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok, "granted read binds");

        // Phase B: REVOKE — the same import, but no export. New sessions on the reloaded config.
        let revoked = share_auth(specs, &[], imports);
        let mut b2 = mt_session(&e, &revoked, 3, b"tok-b-6bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        out.clear();
        b2.process(&e, &sub_to_frame(b"partner", b"g2"), &mut out)
            .unwrap();
        assert_eq!(
            err_code(&out),
            Some(ironbus_proto::err::ServerErrorCode::ImportNotGranted),
            "revoking the export stops the import on the next resolution"
        );
    }

    #[test]
    fn a_non_imported_name_stays_in_the_importers_own_tenant() {
        // Even with a sharing registry configured, a name that is NOT an import alias resolves in the
        // importer's OWN tenant (phase-1 unchanged): globex's "myown" is globex/myown, never acme's.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-7aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-7bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
            ],
            &[(
                "acme",
                export_stream("orders", aud(&["globex"]), true, false),
            )],
            &[("globex", import_stream("acme", "orders", "partner"))],
        );
        // acme has a stream literally named "myown"; globex names "myown" (NOT its alias "partner").
        let mut a = mt_session(&e, &auth, 1, b"tok-a-7aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        a.process(&e, &pubto_frame(b"myown", b"A-private"), &mut Vec::new())
            .unwrap();
        let mut b = mt_session(&e, &auth, 2, b"tok-b-7bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        b.process(&e, &pubto_frame(b"myown", b"B-private"), &mut Vec::new())
            .unwrap();
        let mut out = Vec::new();
        b.process(&e, &sub_to_frame(b"myown", b"g"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        assert_eq!(
            delivered_payloads(&flow(&mut b, &e, 8)),
            vec![b"B-private".to_vec()],
            "a non-imported name stays isolated in the importer's own tenant"
        );
        // Two distinct isolated logs.
        assert_eq!(e.engine_mut().stream_head("acme/myown").get(), 1);
        assert_eq!(e.engine_mut().stream_head("globex/myown").get(), 1);
    }

    #[test]
    fn two_importers_of_the_same_export_are_independent() {
        // acme exports stream "feed" PUBLIC; globex and initech each import it under their own alias.
        // Both read acme's stream through INDEPENDENT (importer-scoped) cursors.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-8aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe],
                    "acme",
                ),
                (
                    b"tok-b-8bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe],
                    "globex",
                ),
                (
                    b"tok-c-8cccccccccccccccccccccccccc",
                    &[Scope::Publish, Scope::Subscribe],
                    "initech",
                ),
            ],
            &[(
                "acme",
                export_stream("feed", crate::tenant::Audience::Public, true, false),
            )],
            &[
                ("globex", import_stream("acme", "feed", "gfeed")),
                ("initech", import_stream("acme", "feed", "ifeed")),
            ],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-8aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        a.process(&e, &pubto_frame(b"feed", b"broadcast"), &mut Vec::new())
            .unwrap();
        let mut g = mt_session(&e, &auth, 2, b"tok-b-8bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        let mut it = mt_session(&e, &auth, 3, b"tok-c-8cccccccccccccccccccccccccc", true);
        let mut out = Vec::new();
        g.process(&e, &sub_to_frame(b"gfeed", b"w"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        out.clear();
        it.process(&e, &sub_to_frame(b"ifeed", b"w"), &mut out)
            .unwrap();
        assert_eq!(one_response(&out).0, FrameType::Ok);
        // Each independently reads the one shared record — neither steals it from the other (their
        // cursors are keyed by (acme/feed, <importer>/w)).
        assert_eq!(
            delivered_payloads(&flow(&mut g, &e, 8)),
            vec![b"broadcast".to_vec()],
            "globex reads the shared record"
        );
        assert_eq!(
            delivered_payloads(&flow(&mut it, &e, 8)),
            vec![b"broadcast".to_vec()],
            "initech independently reads the same shared record"
        );
    }

    #[test]
    fn subject_import_reads_the_exporters_subjects_filtered_and_isolated() {
        // The headline read use-case: acme binds `orders.>` to a stream and publishes `orders.us`;
        // acme exports subject `orders.>` (subscribe) to globex; globex imports it as `partner.orders`
        // and filtered-subscribes `partner.orders.>` — reading acme's subject records through an
        // importer-scoped cursor. A sibling acme subject globex did not import stays invisible.
        let e = DirectEngine::new(engine());
        let auth = share_auth(
            &[
                (
                    b"tok-a-9aaaaaaaaaaaaaaaaaaaaaaaaaa",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "acme",
                ),
                (
                    b"tok-b-9bbbbbbbbbbbbbbbbbbbbbbbbbb",
                    &[Scope::Publish, Scope::Subscribe, Scope::Admin],
                    "globex",
                ),
            ],
            &[(
                "acme",
                export_subject("orders.>", aud(&["globex"]), true, false),
            )],
            &[("globex", import_subject("acme", "orders", "partner.orders"))],
        );
        let mut a = mt_session(&e, &auth, 1, b"tok-a-9aaaaaaaaaaaaaaaaaaaaaaaaaa", true);
        let mut out = Vec::new();
        for f in [
            bind_frame(b"ord", b"orders.>"),
            pubsub_frame(b"orders.us", b"A-order"),
            bind_frame(b"sec", b"secret.>"),
            pubsub_frame(b"secret.k", b"A-secret"),
        ] {
            a.process(&e, &f, &mut out).unwrap();
        }
        // globex filtered-subscribes to its imported alias and reads acme's orders subject.
        let mut b = mt_session(&e, &auth, 2, b"tok-b-9bbbbbbbbbbbbbbbbbbbbbbbbbb", true);
        out.clear();
        b.process(&e, &subsub_frame(b"partner.orders.>", b"w", 1), &mut out)
            .unwrap();
        assert_eq!(
            one_response(&out).0,
            FrameType::Ok,
            "the subject import bound the exporter's covering stream"
        );
        assert_eq!(
            delivered_payloads(&flow(&mut b, &e, 8)),
            vec![b"A-order".to_vec()],
            "globex reads acme's exported orders subject — and NOT acme's un-exported secret subject"
        );
    }

    /// What a connection of a tenant can reach: the tenant's own streams, and what others export to it.
    mod tenant_boundary {
        use super::*;
        use crate::engine::AckResult;
        use ironbus_proto::message as wire;

        type Broker = DirectEngine<InMemoryFs, ManualClock>;

        const ACME: &[u8] = b"acme-00000000000000000000000000000";
        const GLOBEX: &[u8] = b"globex-000000000000000000000000000";
        const OPERATOR: &[u8] = b"operator-0000000000000000000000000";

        /// The streams that do not belong to the tenant `acme`. The tenant `globex` exports the last one to it.
        const OUTSIDE: [&str; 5] = ["", "orders", "globex", "globex/orders", "globex/shared"];

        /// Transactions of others that are neither committed nor rolled back, and the streams that they are for. The
        /// tenant calls its own one `t`, as they do.
        const OPEN: [(&[u8], &str); 2] = [(b"t", "orders"), (b"globex/t", "globex/orders")];

        fn auth() -> Arc<AuthConfig> {
            let scopes: &[Scope] = &[Scope::Publish, Scope::Subscribe, Scope::Admin];
            let mut auth = share_auth(
                &[(ACME, scopes, "acme"), (GLOBEX, scopes, "globex")],
                &[
                    (
                        "globex",
                        export_stream("shared", aud(&["acme"]), true, false),
                    ),
                    (
                        "globex",
                        export_subject("feed.>", aud(&["acme"]), true, false),
                    ),
                ],
                &[
                    ("acme", import_stream("globex", "shared", "partner")),
                    ("acme", import_subject("globex", "feed", "partner")),
                ],
            );
            let digest = crate::auth::parse_token_digest_hex(&sha256_hex_token(OPERATOR)).unwrap();
            Arc::get_mut(&mut auth).unwrap().add_identity(Identity {
                name: "operator".to_string(),
                scopes: ScopeSet::from_scopes(scopes),
                credential: CredentialSet::Bearer {
                    digests: vec![digest],
                },
                tenant: None,
            });
            auth
        }

        fn connect(token: &[u8], tier: wire::ConsumeTier) -> Vec<u8> {
            connect_as(token, tier, true)
        }

        fn connect_as(token: &[u8], tier: wire::ConsumeTier, knows_filters: bool) -> Vec<u8> {
            let mut body = Vec::new();
            encode_connect(
                &ConnectBody {
                    wants_ephemeral_groups: true,
                    requested_credit: None,
                    requested_credit_bytes: None,
                    wants_gap_marker: true,
                    default_ack_level: None,
                    understands_streaming: true,
                    default_tier: Some(tier.as_u8()),
                    understands_deliver_batch: false,
                    understands_streams: true,
                    understands_compressed_delivery: false,
                    wants_subject_filter: knows_filters,
                },
                &mut body,
            );
            let credential = AuthCredential {
                mechanism: WireMechanism::Bearer,
                material: token.to_vec(),
            };
            append_connect_auth(&mut body, &credential).unwrap();
            frame(FrameType::Connect, &body)
        }

        /// A connection of its own that has authenticated with `token`.
        fn session(e: &Broker, token: &[u8], tier: wire::ConsumeTier, member: u64) -> Session {
            let mut s = Session::with_member_id_and_auth(MemberId::new(member), auth(), None);
            let replies = send(&mut s, e, &connect(token, tier)).unwrap();
            assert_eq!(one_response(&replies).0, FrameType::Info);
            s
        }

        /// Sends `frames` and gives what comes back, also if the broker closes the connection then.
        fn send(s: &mut Session, e: &Broker, frames: &[u8]) -> Result<Vec<u8>, Vec<u8>> {
            let mut out = Vec::new();
            match s.process(e, frames, &mut out) {
                Ok(_) => Ok(out),
                Err(_) => Err(out),
            }
        }

        fn body(encode: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
            let mut body = Vec::new();
            encode(&mut body);
            body
        }

        fn sub(group: &str) -> Vec<u8> {
            frame(FrameType::Sub, group.as_bytes())
        }

        fn sub_to(stream: &str, group: &str) -> Vec<u8> {
            sub_to_frame(stream.as_bytes(), group.as_bytes())
        }

        fn sub_ephemeral(stream: &str, group: &str) -> Vec<u8> {
            frame(FrameType::SubTo, &ephemeral_sub_to(stream, group))
        }

        fn unsub() -> Vec<u8> {
            frame(FrameType::Unsub, b"")
        }

        fn stream_commit(group: &str, up_to: u64) -> Vec<u8> {
            let group = group.as_bytes();
            frame(
                FrameType::StreamCommit,
                &body(|out| {
                    wire::encode_stream_commit(&wire::StreamCommitBody { up_to, group }, out);
                }),
            )
        }

        fn cumulative_ack(group: &str, up_to: u64) -> Vec<u8> {
            let group = group.as_bytes();
            frame(
                FrameType::CumulativeAck,
                &body(|out| {
                    wire::encode_cumulative_ack(&wire::CumulativeAckBody { up_to, group }, out);
                }),
            )
        }

        fn ack(op: AckOp, offset: u64, generation: u64) -> Vec<u8> {
            let ack = AckBody {
                op,
                offset,
                generation,
                delay_ms: 0,
            };
            frame(FrameType::Ack, &body(|out| encode_ack(&ack, out)))
        }

        /// Everything that hands out messages.
        fn reads() -> Vec<u8> {
            [
                frame(FrameType::Flow, &10u32.to_le_bytes()),
                fetch_frame(10, 0, 0, true),
                stream_fetch_frame(0, 10, 0),
            ]
            .concat()
        }

        /// Requests of every kind, with the names that a client could use to get at something.
        fn requests() -> Vec<(&'static str, Vec<u8>)> {
            let mut requests = vec![
                ("Ping", frame(FrameType::Ping, b"")),
                ("Pub", pub_frame(b"mine")),
                ("Sub to nothing", sub("")),
                ("Sub", sub("g")),
                ("Sub to a scoped group", sub("globex/g")),
                ("Unsub", unsub()),
                ("CumulativeAck", cumulative_ack("b", 3)),
                ("StreamCommit without a group", stream_commit("", 3)),
                ("StreamCommit", stream_commit("g", 3)),
                (
                    "StreamCommit for a scoped group",
                    stream_commit("globex/g", 3),
                ),
                ("TxnPrepare", txn_prepare_frame(b"t", b"mine")),
                ("TxnCommit", txn_resolve_frame(FrameType::TxnCommit, b"t")),
                (
                    "TxnRollback",
                    txn_resolve_frame(FrameType::TxnRollback, b"t"),
                ),
                (
                    "TxnListen",
                    frame(
                        FrameType::TxnListen,
                        &body(|out| {
                            wire::encode_txn_listen(&wire::TxnListenBody { group: b"g" }, out)
                                .unwrap();
                        }),
                    ),
                ),
                (
                    "TxnCheckResult",
                    frame(
                        FrameType::TxnCheckResult,
                        &body(|out| {
                            let answer = wire::TxnCheckResultBody {
                                txn_id: b"t",
                                decision: wire::TxnCheckDecision::Commit,
                            };
                            wire::encode_txn_check_result(&answer, out).unwrap();
                        }),
                    ),
                ),
                ("BindSubject", bind_frame(b"orders", b"a.>")),
                ("PubSubject", pubsub_frame(b"a.b", b"mine")),
                ("SubSubject", subsub_frame(b"a.b", b"g", 0)),
                ("SubSubject with a filter", subsub_frame(b">", b"g", 1)),
                (
                    "PubSubject to a partner",
                    pubsub_frame(b"partner.a", b"mine"),
                ),
                (
                    "SubSubject to a partner",
                    subsub_frame(b"partner.a", b"g", 0),
                ),
                (
                    "SubSubject to a partner with a filter",
                    subsub_frame(b"partner.>", b"g", 1),
                ),
            ];
            for op in [AckOp::Ack, AckOp::Nack, AckOp::Term, AckOp::Progress] {
                let guesses = (0..3).flat_map(|n| ack(op, 1, n)).collect();
                requests.push(("Ack", guesses));
            }
            for name in [
                "",
                "orders",
                "partner",
                "globex",
                "globex/orders",
                "../orders",
            ] {
                requests.extend(requests_to(name));
            }
            requests
        }

        /// Everything that a client can ask for by the name of a stream.
        fn requests_to(name: &str) -> [(&'static str, Vec<u8>); 7] {
            let stream_id = name.as_bytes();
            let declare = wire::StreamDeclareBody {
                stream_id,
                partition_count: 0,
                priority: false,
            };
            let pause = wire::PauseGroupBody {
                stream_id,
                group: b"g",
                pause_ms: 60_000,
            };
            [
                (
                    "StreamDeclare",
                    frame(
                        FrameType::StreamDeclare,
                        &body(|out| wire::encode_stream_declare(&declare, out).unwrap()),
                    ),
                ),
                (
                    "StreamInfo",
                    frame(
                        FrameType::StreamInfo,
                        &body(|out| {
                            wire::encode_stream_info(&wire::StreamInfoBody { stream_id }, out)
                                .unwrap();
                        }),
                    ),
                ),
                ("PubTo", pubto_frame(stream_id, b"mine")),
                ("SubTo", sub_to(name, "g")),
                ("SubTo without a group", sub_to(name, "")),
                ("ephemeral SubTo", sub_ephemeral(name, "e")),
                (
                    "PauseGroup",
                    frame(
                        FrameType::PauseGroup,
                        &body(|out| wire::encode_pause_group(&pause, out).unwrap()),
                    ),
                ),
            ]
        }

        /// What a connection can have done before.
        fn histories(tier: wire::ConsumeTier) -> Vec<Vec<Vec<u8>>> {
            let again = || connect(ACME, tier);
            vec![
                vec![],
                vec![sub("g")],
                vec![sub("g"), unsub()],
                vec![sub("g"), again()],
                vec![sub_to("orders", "g")],
                vec![sub_to("orders", "g"), unsub()],
                vec![sub_to("orders", "g"), again()],
                vec![sub_to("partner", "g")],
                vec![sub_to("partner", "g"), unsub()],
                vec![sub_to("partner", "g"), again()],
                vec![sub_ephemeral("orders", "e"), again()],
                vec![subsub_frame(b">", b"g", 1), unsub()],
            ]
        }

        /// A broker with three messages in each of the streams outside. There, a consumer of the group `g` has read the
        /// first message and holds the second one, whose tokens it gives too.
        fn broker(tier: wire::ConsumeTier) -> (Broker, Vec<LeaseToken>) {
            let e = DirectEngine::new(engine());
            e.engine_mut().set_cross_tenant_sharing_active(true);
            e.engine_mut().set_broadcast_in("b", true).unwrap();
            let mut held = Vec::new();
            for stream in OUTSIDE {
                for number in 0..3 {
                    let word = if stream.ends_with("shared") {
                        "shared"
                    } else {
                        "secret"
                    };
                    let payload = format!("{word} {stream} {number}");
                    if stream.is_empty() {
                        produce(&e, payload.as_bytes());
                    } else {
                        produce_named(&e, stream, payload.as_bytes());
                    }
                }
                let mut engine = e.engine_mut();
                if tier == wire::ConsumeTier::Streaming {
                    engine.set_streaming_in_stream(stream, "g", true).unwrap();
                    engine
                        .stream_commit_in_stream(stream, "g", Offset::new(1))
                        .unwrap();
                    continue;
                }
                for number in 0..2 {
                    let Poll::Message(message) = engine.poll_in_stream(stream, "g", 0).unwrap()
                    else {
                        panic!("{stream}: no message");
                    };
                    if number == 1 {
                        held.push(message.token);
                    } else {
                        let acked = engine.ack_in_stream(stream, "g", &message.token);
                        assert_eq!(acked, AckResult::Acked);
                    }
                }
            }
            for stream in ["acme", "acme/orders"] {
                produce_named(&e, stream, b"mine");
            }
            e.engine_mut()
                .bind_subject("globex/orders", "globex.feed.>")
                .unwrap();
            let half = Append {
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: b"secret",
            };
            for (id, stream) in OPEN {
                e.engine_mut().txn_prepare(id, stream, &half, b"g").unwrap();
            }
            (e, held)
        }

        /// Nothing outside the tenant is different from what [`broker`] has made.
        fn check_outside(e: &Broker, held: &[LeaseToken], after: &str) {
            let mut engine = e.engine_mut();
            for (number, stream) in OUTSIDE.into_iter().enumerate() {
                assert_eq!(engine.stream_head(stream).get(), 3, "{after}: {stream:?}");
                let position = engine.committed_offset_in_stream(stream, "g");
                assert_eq!(position.get(), 1, "{after}: {stream:?}");
                let Some(token) = held.get(number) else {
                    continue;
                };
                let acked = engine.ack_in_stream(stream, "g", token);
                assert_eq!(acked, AckResult::Acked, "{after}: {stream:?}");
                match engine.poll_in_stream(stream, "g", 0).unwrap() {
                    Poll::Message(message) => {
                        let got = (message.offset.get(), message.deliveries);
                        assert_eq!(got, (2, 1), "{after}: {stream:?}");
                    }
                    other => panic!("{after}: {stream:?}: {other:?}"),
                }
            }
            for group in ["", "b"] {
                assert_eq!(engine.committed_offset_in(group).get(), 0, "{after}");
                match engine.poll_now_in_member(group, MemberId::new(99)).unwrap() {
                    Poll::Message(message) => {
                        let got = (message.offset.get(), message.deliveries);
                        assert_eq!(got, (0, 1), "{after}: {group:?}");
                    }
                    other => panic!("{after}: {group:?}: {other:?}"),
                }
            }
            for (id, stream) in OPEN {
                let offset = engine.txn_commit(id).unwrap();
                assert_eq!(offset.get(), 3, "{after}: {stream:?}");
            }
        }

        /// Whatever a tenant sends in whatever order, it sees and changes nothing outside.
        #[test]
        fn no_request_of_a_tenant_gets_outside() {
            let mut own_messages = 0;
            for tier in [wire::ConsumeTier::Work, wire::ConsumeTier::Streaming] {
                for (number, history) in histories(tier).into_iter().enumerate() {
                    for (name, request) in requests() {
                        let after = format!("{tier:?}, history {number}, {name}");
                        let (e, held) = broker(tier);
                        let mut s = session(&e, ACME, tier, 1);
                        for request in &history {
                            let replies = send(&mut s, &e, request).unwrap();
                            assert_ne!(one_response(&replies).0, FrameType::Err, "{after}");
                        }
                        let frames = [reads(), request, reads()].concat();
                        let (Ok(replies) | Err(replies)) = send(&mut s, &e, &frames);
                        let text = String::from_utf8_lossy(&replies);
                        assert!(!text.contains("secret"), "{after}: {text}");
                        own_messages += text.matches("mine").count();
                        check_outside(&e, &held, &after);
                    }
                }
            }
            assert!(own_messages > 100, "{own_messages}");
        }

        /// The operator can bind a pattern to a stream of its own that also matches the subjects of tenants, for example
        /// `>`. For a tenant, only the bindings of the tenant count.
        #[test]
        fn a_binding_of_the_operator_does_not_apply_to_a_tenant() {
            let tier = wire::ConsumeTier::Work;
            for stream in OUTSIDE {
                for pattern in [">", "*.a.>", "acme.>", "acme.a.b"] {
                    let after = format!("{pattern} is bound to {stream:?}");
                    let (e, held) = broker(tier);
                    e.engine_mut().bind_subject(stream, pattern).unwrap();
                    let mut s = session(&e, ACME, tier, 1);
                    let publish = pubsub_frame(b"a.b", b"mine");
                    for request in [&publish, &subsub_frame(b"a.b", b"g", 0)] {
                        let reply = send(&mut s, &e, request).unwrap();
                        let unbound = ironbus_proto::err::ServerErrorCode::NoStreamForSubject;
                        assert_eq!(err_code(&reply), Some(unbound), "{after}");
                    }
                    // A filter that no binding covers is for the default stream.
                    let filtered = subsub_frame(b"a.*", b"g", 1);
                    let reply = send(&mut s, &e, &filtered).unwrap();
                    assert_eq!(one_response(&reply).0, FrameType::Ok, "{after}");
                    assert!(delivered_payloads(&flow(&mut s, &e, 10)).is_empty());

                    let bind = bind_frame(b"orders", b"a.>");
                    for (request, answer) in [(&bind, FrameType::Ok), (&publish, FrameType::PubAck)]
                    {
                        let reply = send(&mut s, &e, request).unwrap();
                        assert_eq!(one_response(&reply).0, answer, "{after}");
                    }
                    // One message was there before, and it has no subject.
                    for (subscribe, count) in [(subsub_frame(b"a.b", b"h", 0), 2), (filtered, 1)] {
                        send(&mut s, &e, &subscribe).unwrap();
                        let got = delivered_payloads(&flow(&mut s, &e, 10));
                        assert_eq!(got, vec![b"mine".to_vec(); count], "{after}");
                    }
                    check_outside(&e, &held, &after);
                }
            }
        }

        /// A tenant that exports a subject shares the messages with this subject, and not what else is in the stream that it
        /// is bound to.
        #[test]
        fn an_imported_subject_gives_only_its_own_messages() {
            let tier = wire::ConsumeTier::Work;
            for (subject, mode, knows_filters, expected) in [
                ("partner.a", 0, true, vec!["shared a"]),
                ("partner.a", 0, false, vec!["shared a"]),
                ("partner.a", 1, true, vec!["shared a"]),
                ("partner.>", 1, true, vec!["shared a", "shared b"]),
            ] {
                let (e, _) = broker(tier);
                for (subject, payload) in [
                    ("globex.feed.a", "shared a"),
                    ("globex.internal.a", "secret"),
                    ("globex.feed.b", "shared b"),
                    ("globex.internal.b", "secret"),
                ] {
                    let message = Append {
                        timestamp_ms: 0,
                        flags: RecordFlags::EMPTY,
                        key: b"",
                        headers: b"",
                        payload: payload.as_bytes(),
                    };
                    e.engine_mut()
                        .produce_in_stream_with_subject(
                            "globex/orders",
                            &message,
                            subject.as_bytes(),
                        )
                        .unwrap();
                }
                let mut s = Session::with_member_id_and_auth(MemberId::new(1), auth(), None);
                send(&mut s, &e, &connect_as(ACME, tier, knows_filters)).unwrap();
                let expected: Vec<_> = expected.iter().map(|text| text.as_bytes()).collect();
                for (group, read) in [
                    (b"f", frame(FrameType::Flow, &10u32.to_le_bytes())),
                    (b"g", fetch_frame(10, 0, 0, true)),
                ] {
                    let subscribe = subsub_frame(subject.as_bytes(), group, mode);
                    let reply = send(&mut s, &e, &subscribe).unwrap();
                    assert_eq!(one_response(&reply).0, FrameType::Ok);
                    let got = send(&mut s, &e, &read).unwrap();
                    assert_eq!(delivered_payloads(&got), expected, "{subject}, {mode}");
                    // Only a client that knows filters is told what it has not got.
                    let is_told = decode_all(&got)
                        .iter()
                        .any(|(kind, _)| *kind == FrameType::GapMarker);
                    assert_eq!(is_told, knows_filters, "{subject}, {mode}");
                }
            }
        }

        /// A consumer need not subscribe to read the default stream, and it is there again when it leaves what it has
        /// subscribed to. All consumers without a named group share one there. For a tenant, this is no different.
        #[test]
        fn the_default_stream_needs_no_subscription() {
            let tier = wire::ConsumeTier::Work;
            let partition = wire::SubToBody {
                stream_id: b"parts",
                group: b"g",
                partition: Some(1),
                ephemeral: false,
            };
            let partition = body(|out| wire::encode_sub_to(&partition, out).unwrap());
            for (token, prefix) in [(ACME, "acme"), (OPERATOR, "")] {
                let histories = [
                    vec![],
                    vec![sub("")],
                    vec![sub_to("", "")],
                    vec![sub("g"), unsub()],
                    vec![sub_to("orders", "g"), unsub()],
                    vec![sub_to("orders", "g"), sub("")],
                    vec![sub_to("orders", "g"), sub_to("", "")],
                    vec![sub_to("orders", "g"), connect(token, tier)],
                    vec![frame(FrameType::SubTo, &partition), unsub()],
                    vec![frame(FrameType::SubTo, &partition), sub("")],
                    vec![sub_to("lanes", "g"), unsub()],
                    vec![sub_to("lanes", "g"), sub("")],
                ];
                let e = DirectEngine::new(engine());
                for (number, history) in histories.into_iter().enumerate() {
                    let mut s = session(&e, token, tier, number as u64);
                    if number == 0 {
                        let stream = |name: &str| match prefix {
                            "" => name.to_string(),
                            tenant => format!("{tenant}/{name}"),
                        };
                        let mut engine = e.engine_mut();
                        engine.declare_stream(&stream("orders")).unwrap();
                        engine
                            .declare_partitioned_stream(&stream("parts"), 2)
                            .unwrap();
                        engine.declare_priority_stream(&stream("lanes"), 2).unwrap();
                    }
                    for request in history {
                        let reply = send(&mut s, &e, &request).unwrap();
                        assert_ne!(one_response(&reply).0, FrameType::Err, "{number}");
                    }
                    let message = format!("message {number}").into_bytes();
                    let published = send(&mut s, &e, &pub_frame(&message)).unwrap();
                    assert_eq!(one_response(&published).0, FrameType::PubAck);
                    let got = flow(&mut s, &e, 10);
                    assert_eq!(delivered_payloads(&got), [message], "{prefix:?}, {number}");
                    let (offset, generation) = delivered_tokens(&got)[0];
                    let status = send(&mut s, &e, &ack(AckOp::Ack, offset, generation)).unwrap();
                    assert_eq!(one_response(&status), (FrameType::AckStatus, vec![1]));
                }
            }
        }

        /// A connection that has left a subscription confirms nothing with its tokens. In the stream that it is on then,
        /// others can have the same ones.
        #[test]
        fn the_tokens_of_a_subscription_end_with_it() {
            let tier = wire::ConsumeTier::Work;
            for token in [ACME, OPERATOR] {
                for (number, leave) in [unsub(), connect(token, tier), sub("")]
                    .into_iter()
                    .enumerate()
                {
                    let (e, _) = broker(tier);
                    let mut s = session(&e, token, tier, 1);
                    send(&mut s, &e, &sub_to("orders", "new")).unwrap();
                    let tokens = delivered_tokens(&flow(&mut s, &e, 1));
                    send(&mut s, &e, &leave).unwrap();
                    for (member, subscribe) in [(2, sub("")), (3, sub("new"))] {
                        let mut other = session(&e, token, tier, member);
                        send(&mut other, &e, &subscribe).unwrap();
                        let theirs = delivered_tokens(&flow(&mut other, &e, 1));
                        assert_eq!(theirs, tokens, "{number}");
                    }
                    let (offset, generation) = tokens[0];
                    let status = send(&mut s, &e, &ack(AckOp::Ack, offset, generation)).unwrap();
                    let fenced = (FrameType::AckStatus, vec![0]);
                    assert_eq!(one_response(&status), fenced, "{number}");
                }
            }
        }

        /// A commit moves the group that the consumer is in. On an imported stream, this is not the exporter's group of
        /// the same name.
        #[test]
        fn a_streaming_consumer_commits_its_own_position() {
            let tier = wire::ConsumeTier::Streaming;
            for (subscribe, group, stream, moved) in [
                (sub_to("partner", "g"), "g", "globex/shared", "acme/g"),
                (sub_to("partner", ""), "", "globex/shared", "acme/"),
                (sub_to("orders", "g"), "g", "acme/orders", "g"),
                (sub("g"), "g", "acme", "g"),
                (sub(""), "", "acme", "acme/"),
            ] {
                let (e, _) = broker(tier);
                let mut s = session(&e, ACME, tier, 1);
                send(&mut s, &e, &subscribe).unwrap();
                let reply = send(&mut s, &e, &stream_commit(group, 1)).unwrap();
                assert_eq!(one_response(&reply).0, FrameType::Ok, "{stream}");
                let position = e.engine_mut().committed_offset_in_stream(stream, moved);
                assert_eq!(position.get(), 1, "{stream}");
            }
            // Of the tenant's own streams, only the default one has a group without a name.
            let (e, _) = broker(tier);
            let mut s = session(&e, ACME, tier, 1);
            send(&mut s, &e, &sub_to("orders", "g")).unwrap();
            let reply = send(&mut s, &e, &stream_commit("", 1)).unwrap();
            assert_eq!(one_response(&reply).0, FrameType::Err);
        }

        /// The connection counts for its tenant, and what it has registered belongs to that one.
        #[test]
        fn a_connection_keeps_its_tenant() {
            let tier = wire::ConsumeTier::Work;
            for (first, second) in [
                (ACME, GLOBEX),
                (ACME, OPERATOR),
                (OPERATOR, ACME),
                (ACME, ACME),
                (OPERATOR, OPERATOR),
            ] {
                let (e, _) = broker(tier);
                let (audit, log) = capturing_audit();
                let mut s = Session::with_member_id_and_auth(MemberId::new(1), auth(), None)
                    .with_audit(audit);
                send(&mut s, &e, &connect(first, tier)).unwrap();
                let again = send(&mut s, &e, &connect(second, tier));
                assert_eq!(again.is_ok(), first == second);
                let refused = audit_text(&log).matches("outcome=failure").count();
                assert_eq!(refused, usize::from(first != second));
                let (Ok(reply) | Err(reply)) = again;
                let expected = if first == second {
                    FrameType::Info
                } else {
                    FrameType::Err
                };
                assert_eq!(one_response(&reply).0, expected);
            }
        }

        /// A second `Connect` takes the connection back to its default stream, so it has to leave the group it was in.
        #[test]
        fn a_second_connect_leaves_the_group() {
            let tier = wire::ConsumeTier::Work;
            for (token, default, stream) in
                [(ACME, "acme", "acme/orders"), (OPERATOR, "", "orders")]
            {
                let (e, _) = broker(tier);
                let mut s = session(&e, token, tier, 1);
                for (name, stream) in [("", default), ("orders", stream)] {
                    send(&mut s, &e, &sub_ephemeral(name, "e")).unwrap();
                    assert!(e.engine_mut().is_ephemeral_in_stream(stream, "e"));
                    send(&mut s, &e, &connect(token, tier)).unwrap();
                    assert!(!e.engine_mut().is_ephemeral_in_stream(stream, "e"));
                }

                e.engine_mut()
                    .set_configured_key_shared_groups(["k".to_string()]);
                send(&mut s, &e, &sub_to("orders", "k")).unwrap();
                send(&mut s, &e, &connect(token, tier)).unwrap();
                for key in 0..20u8 {
                    e.engine_mut()
                        .produce_in_stream(
                            stream,
                            &Append {
                                timestamp_ms: 0,
                                flags: RecordFlags::EMPTY,
                                key: &[key],
                                headers: b"",
                                payload: b"keyed",
                            },
                        )
                        .unwrap();
                }
                // The messages of all keys come to the only member that is left.
                let mut other = session(&e, token, tier, 2);
                send(&mut other, &e, &sub_to("orders", "k")).unwrap();
                let mut keyed = 0;
                for _ in 0..10 {
                    let got = flow(&mut other, &e, 10);
                    let tokens = delivered_tokens(&got);
                    if tokens.is_empty() {
                        break;
                    }
                    keyed += delivered_payloads(&got)
                        .iter()
                        .filter(|payload| *payload == b"keyed")
                        .count();
                    for (offset, generation) in tokens {
                        send(&mut other, &e, &ack(AckOp::Ack, offset, generation)).unwrap();
                    }
                }
                assert_eq!(keyed, 20, "{stream}");
            }
        }

        /// It is on that stream already, and what it has not confirmed yet is still its own.
        #[test]
        fn a_second_connect_keeps_a_durable_subscription_of_the_default_stream() {
            let tier = wire::ConsumeTier::Work;
            for token in [ACME, OPERATOR] {
                let (e, _) = broker(tier);
                let mut s = session(&e, token, tier, 1);
                send(&mut s, &e, &sub("h")).unwrap();
                let (offset, generation) = delivered_tokens(&flow(&mut s, &e, 1))[0];
                send(&mut s, &e, &connect(token, tier)).unwrap();
                let status = send(&mut s, &e, &ack(AckOp::Ack, offset, generation)).unwrap();
                assert_eq!(one_response(&status), (FrameType::AckStatus, vec![1]));
            }
        }

        /// With `--group-idle-evict-ms`, an unsubscribe gives up the group's position, and retention no longer keeps
        /// the messages that the group has not read.
        #[test]
        fn an_unsubscribe_gives_up_no_group_of_the_root_log() {
            for (token, first, is_kept) in [
                (ACME, sub("g"), true),
                (OPERATOR, sub_to("orders", "g"), true),
                (OPERATOR, sub("g"), false),
            ] {
                let mut config = test_config();
                config.group_idle_evict_ms = 60_000;
                let engine = Engine::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
                let e = DirectEngine::new(engine);
                produce(&e, b"read");
                produce_named(&e, "orders", b"read");
                let mut engine = e.engine_mut();
                let Poll::Message(message) = engine.poll_in_stream("", "g", 0).unwrap() else {
                    panic!("no message");
                };
                engine.ack_in_stream("", "g", &message.token);
                let groups = engine.group_count();
                drop(engine);

                let mut s = session(&e, token, wire::ConsumeTier::Work, 1);
                send(&mut s, &e, &first).unwrap();
                send(&mut s, &e, &unsub()).unwrap();
                let left = e.engine_mut().group_count();
                assert_eq!(left == groups, is_kept, "{groups}, now {left}");
            }
        }
    }
}
