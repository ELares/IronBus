// SPDX-License-Identifier: MIT OR Apache-2.0
//! An async (tokio) IronBus client: the ASYNC TWIN of the synchronous [`ironbus_client`].
//!
//! [`AsyncClient`] owns one [`tokio::net::TcpStream`] and speaks the EXACT SAME wire protocol
//! ([`ironbus_proto`]) request/response the blocking [`ironbus_client::Client`] does: it sends a
//! frame and reads the response, framing the byte stream with a persistent buffer so a read that
//! delivers several frames at once is never lost. Every wire codec, every body type, and every
//! returned data type is REUSED unchanged from the sync client (this crate redefines none of them);
//! only the IO is swapped from blocking `std::net` to async `tokio::net`. As for the sync client, TLS is a
//! feature of this crate (`tls`). Without it, there is only plain TCP, and no C code in the build.
//!
//! Broker-side payload compression (ADR-0003) is TRANSPARENT here, identically to the sync client: a
//! delivery whose flags carry the `COMPRESSED` bit is decompressed back to the original payload
//! before it is handed to the caller (with the bit cleared from [`Message::flags`]), bounded by the
//! per-record decompressed-size cap; an unresolvable codec/dictionary or a corrupt stream surfaces as
//! the typed [`ClientError::Decompress`], never a panic.
//!
//! # Concurrency model
//!
//! The wire contract is request-response, FIFO per connection: one in-flight request-response at a
//! time. So every method takes `&mut self` and `await`s its own reply before returning, mirroring the
//! sync client's one-in-flight discipline exactly. This crate deliberately does NOT build a concurrent
//! multiplexer (one that pipelines many awaited requests over the single connection and demuxes
//! replies), because the replies are positional — interleaving awaited requests risks handing one
//! caller another's reply. A multiplexer (a background reader task plus per-request oneshot channels)
//! is possible FUTURE WORK; for now, drive concurrency by using one [`AsyncClient`] per task.
//!
//! For the same reason a call that is cancelled part-way (its future dropped by [`tokio::time::timeout`]
//! or `tokio::select!`) closes the client: its reply may still arrive. See [`AsyncClient`].
//!
//! # Example
//!
//! ```no_run
//! use ironbus_client_async::AsyncClient;
//! use ironbus_client_async::proto::PubBody;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let mut client = AsyncClient::connect("127.0.0.1:7000").await?;
//!
//! // Produce a record (durable on the awaited ack).
//! let offset = client
//!     .produce(&PubBody {
//!         flags: 0,
//!         timestamp_ms: 0,
//!         key: b"key",
//!         headers: b"",
//!         dedup: None,
//!         fire_and_forget: false,
//!         payload: b"hello",
//!     })
//!     .await?;
//! assert_eq!(offset, 0);
//!
//! // Subscribe to a work-group, fetch the record back, and ack it.
//! client.subscribe("workers").await?;
//! let fetched = client.fetch(10).await?;
//! for message in &fetched.messages {
//!     client.ack(message.offset, message.generation).await?;
//! }
//! # Ok(())
//! # }
//! ```

use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{
    decode_dead_letter, decode_deliver, decode_deliver_batch, decode_deliver_subject,
    decode_flow_end, decode_gap_marker, decode_info, decode_stream_info_response, encode_ack,
    encode_bind_subject, encode_connect, encode_cumulative_ack, encode_fetch, encode_pause_group,
    encode_pub, encode_stream_commit, encode_stream_declare, encode_stream_fetch,
    encode_stream_info, encode_sub, encode_sub_to, encode_txn_listen, encode_txn_prepare,
    encode_txn_resolve, AckBody, AckLevel, AckOp, BindSubjectBody, ConnectBody, ConsumeTier,
    CumulativeAckBody, DeliverBody, FetchBody, PauseGroupBody, PubBody, StreamCommitBody,
    StreamDeclareBody, StreamFetchBody, StreamInfoBody, StreamInfoResponseBody, SubBody, SubToBody,
    TxnListenBody, TxnPrepareBody, TxnResolveBody,
};
// The connection-scoped auth encoder (#631, #884): appends the auth section the broker verifies to
// an already-encoded `Connect` body. A verbatim port of the sync client's `connect_with` auth wiring;
// the credential itself lives on the re-exported `ClientConfig::credential`.
use ironbus_proto::message::append_connect_auth;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::sync::Notify;

/// The smallest per-read scratch size. Reading at least this many bytes even when the decoder asks
/// for fewer preserves the small-frame batching the client has always relied on: one socket read can
/// pull several tiny frames, so the trailing frames stay buffered rather than forcing a read apiece.
/// Matches the historical fixed 4 KiB read chunk. VERBATIM port of the sync client's `READ_WINDOW`.
const READ_WINDOW: usize = 4096;

/// The largest per-read scratch size. Bounds the reused scratch buffer so a large frame (a ~16 MiB
/// `DeliverBatch`) is assembled in ~64 capped reads rather than one giant allocation, while the
/// decoder's `needed` hint still lets a single read pull as much of the frame as the socket has.
/// VERBATIM port of the sync client's `READ_CAP`.
const READ_CAP: usize = 256 * 1024;

/// How many bytes to read next while completing a frame, given the decoder's `needed` total-length
/// hint and how many valid bytes are already buffered (`filled`). Sizes the read to the outstanding
/// deficit, clamped into `[READ_WINDOW, READ_CAP]`. Reading past `needed` (when the deficit is under
/// the window) is harmless — the extra bytes belong to following frames and stay buffered. VERBATIM
/// port of the sync client's `frame_read_size`.
fn frame_read_size(needed: usize, filled: usize) -> usize {
    needed.saturating_sub(filled).clamp(READ_WINDOW, READ_CAP)
}

// Re-export the sync client's public data types VERBATIM: this crate's API RETURNS these exact types
// (it does not redefine them), so a caller can name them without depending on `ironbus-client`
// directly. They are the SYNC client's types, shared unchanged — the wire contract is identical.
use ironbus_client::leader::{Limits, Search, Step};
use ironbus_client::notices::{answer_txn_check, expect_pong, Notices, Polls, TXN_ANSWER_DELAY};
use ironbus_client::rpc::{self, Request};
use ironbus_client::{deadline_after, not_leader_error, publish, within_patience};
#[doc(no_inline)]
pub use ironbus_client::{
    pack_password_material, AuthCredential, AuthMechanism, ClientConfig, ClientError,
    ConfirmOutcome, DeadLetter, DeliveryTimes, Destination, Fetch, FlushSummary, Gap, Message,
    ProduceAck, ProduceConfirmation, ProgressOutcome, Reply, RequestMessage, ServerError,
    ServerErrorCode, StreamBatch, StreamConsumerConfig, StreamInfo, StreamStart, StreamSummary,
    SubjectOptions, SubscribeOptions, Truncation, TxnDecision, TxnId, Unreadable,
    DEFAULT_PIPELINE_WINDOW, DEFAULT_STREAM_COMMIT_EVERY_BATCHES, DEFAULT_STREAM_FETCH_RECORDS,
};
use ironbus_core::request_reply;
use ironbus_core::subject::Subject;

// Re-export the SHARED client TLS config (ADR-0004 / #957) under the `tls` feature, so an async caller
// can build [`ClientConfig::tls`] without depending on `ironbus-client` directly. This is the SAME type
// the sync client uses — there is no async-specific TLS config; the async client just drives its handshake
// on the tokio runtime. Brings `TlsClientConfig` into module scope for the async `Wire::connect_tls`.
#[cfg(feature = "tls")]
#[doc(no_inline)]
pub use ironbus_client::{TlsClientConfig, TlsClientError};

/// The proto body/codec types a caller constructs to drive [`AsyncClient`] (e.g. [`PubBody`]),
/// re-exported so a caller can build requests without depending on `ironbus-proto` directly.
pub mod proto {
    pub use ironbus_proto::message::{AckLevel, ConsumeTier, PubBody, PubDedup};
}

/// One coalesced write's byte budget for the async coalescing fire-and-forget producer
/// ([`AsyncClient::fire_and_forget_producer`]): large enough to amortize the syscall, small enough
/// that the buffered tail a flush makes durable-on-the-wire is bounded. Mirrors the sync client's
/// `STREAM_FLUSH_BYTES` (32 KiB).
const FAF_FLUSH_BYTES: usize = 32 * 1024;

/// Sleeps for `pause`. If that is no time at all, tokio's timer would still wait for its next millisecond.
async fn sleep(pause: Duration) {
    if !pause.is_zero() {
        tokio::time::sleep(pause).await;
    }
}

/// Waits for `call`, but not for longer than `most`.
async fn within<T, E: From<io::Error>>(
    most: Option<Duration>,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let Some(most) = most else {
        return call.await;
    };
    let result = tokio::time::timeout(most, call).await;
    result.unwrap_or_else(|_| Err(io::Error::from(io::ErrorKind::TimedOut).into()))
}

/// How long a client waits while nothing moves on its connection: [`ClientConfig::read_timeout`] and
/// [`ClientConfig::write_timeout`].
#[derive(Debug, Default)]
struct Patience {
    read: Option<Duration>,
    write: Option<Duration>,
    /// Changes whenever something has moved. The broker answers a window while the client still sends it. As long as that goes on,
    /// the answers can take their time, and the other way round.
    moves: AtomicUsize,
}

impl Patience {
    /// Waits until `step` has read or written something, but not for longer than `limit` if nothing has moved in either direction.
    async fn wait_for<T>(
        &self,
        limit: Option<Duration>,
        step: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        let mut step = pin!(step);
        loop {
            let before = self.moves.load(Ordering::Relaxed);
            let result = match limit {
                Some(limit) => tokio::time::timeout(limit, step.as_mut()).await.ok(),
                None => Some(step.as_mut().await),
            };
            if let Some(result) = result {
                self.moves.fetch_add(1, Ordering::Relaxed);
                return result;
            }
            if self.moves.load(Ordering::Relaxed) == before {
                return Err(io::ErrorKind::TimedOut.into());
            }
        }
    }

    /// Reads what has arrived, or 0 bytes at the end of the connection.
    async fn read(
        &self,
        stream: &mut (impl AsyncRead + Unpin),
        into: &mut [u8],
    ) -> io::Result<usize> {
        self.wait_for(self.read, stream.read(into)).await
    }

    /// Sends all of `wire`. A TLS stream may accept bytes before it has sent them, and only a flush makes sure
    /// that they leave: without it, the broker could be waiting for the end of a request that the client is
    /// waiting for the reply to.
    async fn write_out(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        mut wire: &[u8],
    ) -> io::Result<()> {
        while !wire.is_empty() {
            let written = self.wait_for(self.write, stream.write(wire)).await?;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            wire = &wire[written..];
        }
        self.wait_for(self.write, stream.flush()).await
    }
}

/// Reads frames from `stream` until one is a reply, setting [`Notices`] aside.
async fn read_reply_from(
    stream: &mut (impl AsyncRead + Unpin),
    buf: &mut Vec<u8>,
    notices: &mut Notices,
    patience: &Patience,
) -> Result<(FrameType, Vec<u8>), ClientError> {
    loop {
        let (ty, body) = read_frame_from(stream, buf, patience).await?;
        if !notices.set_aside(ty, &body)? {
            return Ok((ty, body));
        }
    }
}

/// Reads one whole frame from `stream`, buffering partial bytes in `buf`. The async port of the sync
/// client's `read_frame_from`: the decode/buffer logic is IDENTICAL — loop `decode_frame(buf)`, and on
/// `Incomplete` read more bytes from the socket and append. The ONLY change is the read: tokio's
/// `AsyncReadExt::read(...).await` in place of the blocking `std::io::Read::read`.
async fn read_frame_from(
    stream: &mut (impl AsyncRead + Unpin),
    buf: &mut Vec<u8>,
    patience: &Patience,
) -> Result<(FrameType, Vec<u8>), ClientError> {
    // Reused scratch for each socket read. `buf` grows ONLY via `extend_from_slice`, run
    // SYNCHRONOUSLY after the read future resolves — so `buf.len()` is always exactly the count of
    // valid buffered bytes. This is cancellation-safe: if the read future is dropped (a
    // `tokio::time::timeout` firing mid-read), the `extend` never runs and `buf` is untouched, so a
    // later read decodes from clean bytes instead of zero pollution. Error-safe too: `?` propagates
    // without having touched `buf`.
    let mut scratch: Vec<u8> = Vec::new();
    loop {
        let needed = match decode_frame(buf).map_err(ClientError::Frame)? {
            FrameDecode::Frame {
                type_tag,
                body,
                consumed,
            } => {
                let ty =
                    FrameType::from_u8(type_tag).ok_or(ClientError::UnknownFrameType(type_tag))?;
                let body = body.to_vec();
                buf.drain(..consumed);
                return Ok((ty, body));
            }
            FrameDecode::Incomplete { needed } => needed,
        };
        let read_size = frame_read_size(needed, buf.len());
        if scratch.len() < read_size {
            scratch.resize(read_size, 0);
        }
        let n = patience.read(stream, &mut scratch[..read_size]).await?;
        if n == 0 {
            return Err(ClientError::Closed);
        }
        buf.extend_from_slice(&scratch[..n]);
    }
}

/// The transport under an [`AsyncClient`]: a plain tokio TCP stream, or — behind the `tls` feature and
/// when [`ClientConfig::tls`] is set — a TLS 1.3 session over that stream. `AsyncClient` performs ALL of
/// its IO through this enum, so the produce/consume/handshake paths are transport-agnostic. The async twin
/// of the sync client's `Wire` (same Plain/Tls shape); it implements tokio's [`AsyncRead`]/[`AsyncWrite`]
/// so `read_frame_from` and `Patience::write_out` work over either transport. There is no `try_clone` analog: a call
/// that reads while it writes borrows both halves of the one owned stream, which a TLS session allows too.
enum Wire {
    /// A plaintext TCP connection (the default; the only variant on a non-`tls` build).
    Plain(TcpStream),
    /// A TLS 1.3 session over the TCP connection (broker verified; optional mTLS client cert). Boxed so
    /// the large rustls connection state does not bloat the `Plain` variant.
    #[cfg(feature = "tls")]
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl std::fmt::Debug for Wire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Wire::Plain(_) => f.write_str("Wire::Plain"),
            #[cfg(feature = "tls")]
            Wire::Tls(_) => f.write_str("Wire::Tls"),
        }
    }
}

impl Wire {
    /// The local socket address of the underlying TCP connection (a stable per-connection seed for
    /// transaction ids), whether plaintext or wrapped in TLS.
    ///
    /// # Errors
    /// Returns the underlying [`std::io::Error`] when the OS cannot report the local address.
    fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Wire::Plain(s) => s.local_addr(),
            #[cfg(feature = "tls")]
            Wire::Tls(s) => s.get_ref().0.local_addr(),
        }
    }

    /// Read back the `TCP_NODELAY` state of the underlying socket (used by a test), whether plaintext or
    /// wrapped in TLS.
    #[cfg(test)]
    fn nodelay(&self) -> io::Result<bool> {
        match self {
            Wire::Plain(s) => s.nodelay(),
            #[cfg(feature = "tls")]
            Wire::Tls(s) => s.get_ref().0.nodelay(),
        }
    }

    /// Establish a TLS 1.3 client session over an already-connected socket (#957): VERIFY the broker's
    /// certificate against the configured trust anchor (mandatory — a verification failure returns an
    /// error, never a silent fallback to plaintext), drive the async handshake to completion, and wrap.
    /// The async twin of the sync client's `Wire::connect_tls`, using `tokio_rustls::TlsConnector` in
    /// place of the blocking `complete_io`. The shared [`TlsClientConfig::build`] yields the rustls
    /// `ClientConfig`; both crates resolve the SAME rustls 0.23, so the config type unifies.
    #[cfg(feature = "tls")]
    async fn connect_tls(socket: TcpStream, config: &TlsClientConfig) -> Result<Wire, ClientError> {
        let client_config = config
            .build()
            .map_err(|e| ClientError::Tls(e.to_string()))?;
        let server_name =
            tokio_rustls::rustls::pki_types::ServerName::try_from(config.server_name().to_string())
                .map_err(|_| {
                    ClientError::Tls(format!("invalid server name `{}`", config.server_name()))
                })?;
        let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client_config));
        // Drive the TLS 1.3 handshake to completion. A certificate that does not verify, or a server
        // name mismatch, fails HERE and returns the error — before any Connect frame is sent.
        let tls = connector
            .connect(server_name, socket)
            .await
            .map_err(ClientError::Io)?;
        Ok(Wire::Tls(Box::new(tls)))
    }
}

// `Wire` delegates every poll to the active variant. Both variants are `Unpin` (a tokio `TcpStream` is
// `Unpin`, and a `Box<T>` is always `Unpin`), so `self.get_mut()` + `Pin::new(inner)` is sound without a
// pin-projection crate.
impl AsyncRead for Wire {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Wire::Plain(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Wire::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Wire::Plain(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Wire::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Wire::Plain(s) => Pin::new(s).poll_flush(cx),
            #[cfg(feature = "tls")]
            Wire::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Wire::Plain(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Wire::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// What the broker still owes this connection, which decides whether another request may be sent on it.
/// The same rule as the sync client's: replies carry no request id, so one that was not read whole would
/// be taken for the reply to the next request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owed {
    /// Nothing: every request so far has had its whole reply read.
    Nothing,
    /// The reply to an [`AsyncStreamingConsumer`] read-ahead, and the frame limit that reading it must
    /// honor. The caller never made this request, so if the consumer is dropped the next one discards
    /// the reply.
    ReadAhead(usize),
    /// The reply to a request in progress. Seen when another request STARTS, it means the earlier one
    /// was interrupted.
    Reply,
}

/// A connected async IronBus client over one [`tokio::net::TcpStream`].
///
/// The async twin of [`ironbus_client::Client`]: it carries the same negotiated-capability state and
/// exposes the same method surface, but every IO call `await`s. One in-flight request-response at a
/// time (the FIFO wire contract); see the crate docs for the concurrency model.
///
/// # After an error, or a cancelled call
///
/// Replies carry no request id: the broker answers in order, one reply per request. A request that does
/// not get its whole reply therefore CLOSES the client. Its reply may still be on the way, and the next
/// request would take it for its own: a produce could report the previous message as stored. That
/// includes a call that has run into a time limit ([`ClientConfig::read_timeout`]) and one whose future was
/// dropped before it finished, as [`tokio::time::timeout`] and `tokio::select!` do, besides a lost
/// connection and a reply this client cannot read. Every later call
/// returns [`ClientError::Closed`], and [`AsyncClient::is_closed`] tells without making one. Connect
/// again to continue. The interrupted request itself may or may not have taken effect on the broker.
///
/// Everything else leaves the client usable: a complete reply that says no ([`ClientError::Server`]), a
/// delivery that arrived whole but would not decompress ([`ClientError::Decompress`]), and an error
/// raised before anything was sent (an over-large field, a capability that was not negotiated).
// Each bool records a DISTINCT server-CONFIRMED wire capability for this connection (gap-marker /
// streaming / deliver-batch / streams), each set from its `Info` echo bit — protocol negotiation
// state, not internal flags a bitfield could replace. Mirrors the sync `Client` struct.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug)]
pub struct AsyncClient {
    stream: Wire,
    patience: Patience,
    buf: Vec<u8>,
    /// What the broker still owes this connection. See [`AsyncClient::begin_request`].
    owed: Owed,
    /// The per-consumer MESSAGE credit NEGOTIATED for this connection, learned from the server's
    /// `Info` at handshake. `None` if the server did not advertise (an old/empty `Info`).
    negotiated_credit: Option<u32>,
    /// [`ClientConfig::decompresses`].
    decompresses: bool,
    /// So many bytes the payloads of one fetch can have: [`Fetch::room`].
    room: usize,
    /// So many messages there was room for in an answer that was too large. The client asks for no more from then on, because
    /// the broker counts an attempt each time for those that are left out.
    has_room_for: u32,
    /// The per-consumer BYTE budget negotiated for this connection. `None` if not advertised.
    negotiated_credit_bytes: Option<u64>,
    /// Whether the gap-marker capability is ACTIVE on this connection (a skipped span arrives in
    /// [`Fetch::gaps`] when `true`, else in [`Fetch::truncations`]).
    gap_marker_enabled: bool,
    /// Whether the streaming consume tier (Tier-S) is ACTIVE on this connection.
    streaming_enabled: bool,
    /// Whether the raw-framed `DeliverBatch` frame is ACTIVE on this connection.
    deliver_batch_enabled: bool,
    /// Whether the stream-addressed wire verbs are ACTIVE on this connection.
    streams_enabled: bool,
    /// Whether the server CONFIRMED the ephemeral-groups capability for this connection (#771):
    /// `true` only when [`ClientConfig::request_ephemeral_groups`] was advertised AND the server's
    /// `Info` echoed the confirmation. Gates the ephemeral subscribe locally: an OLD server never
    /// confirms, so the client fails typed instead of silently binding a durable group.
    ephemeral_groups_enabled: bool,
    /// Whether the broker knows how to start a new group with the new messages. An older one would send it all old ones.
    knows_only_new: bool,
    /// Whether the broker lets a streaming fetch wait for messages ([`StreamConsumerConfig::wait`]).
    streams_can_wait: bool,
    tells_subjects: bool,
    takes_stream_and_subject: bool,
    /// The connection-wide DEFAULT consume tier the SERVER adopted for this connection (echoed in
    /// `Info`), or `None`.
    negotiated_default_tier: Option<ConsumeTier>,
    /// Whether this connection reads for a group that it has subscribed to. Without one, it reads the default stream.
    is_subscribed: bool,
    /// What the broker has sent on its own initiative.
    notices: Notices,
}

impl AsyncClient {
    /// Connects to a broker at `addr` with the default [`ClientConfig`] and completes the async
    /// handshake.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on a connection failure or an unexpected handshake reply.
    pub async fn connect<A: ToSocketAddrs>(addr: A) -> Result<AsyncClient, ClientError> {
        AsyncClient::connect_with(addr, &ClientConfig::default()).await
    }

    /// Connects to a broker at `addr` using `config` and completes the async handshake.
    ///
    /// The handshake is a verbatim port of the sync client's: build a `ConnectBody` from `config`,
    /// `encode_connect`, send a `Connect` frame, read one frame; on `Info` adopt the negotiated
    /// credit/gap-marker/streaming/deliver-batch/streams/default-tier state, on `Err` surface
    /// [`ClientError::Server`], else [`ClientError::Unexpected`].
    ///
    /// If this is a node of a cluster that does not lead, it says which one does, and the client goes on there by itself. If there is
    /// no leader at the moment, it asks again until [`ClientConfig::connect_timeout`] is over. `addr` can be the addresses of several
    /// nodes, so that one of them can be down. The client also asks again then if a node ends the connection, because nodes do that when
    /// they begin or stop to lead.
    ///
    /// The time limits of `config` hold for this call and for all later ones, as in the blocking client. A call that runs into one
    /// returns a [`ClientError::Io`] of the kind [`io::ErrorKind::TimedOut`] and closes the client (see [`AsyncClient`]), so connect
    /// again after that. They need the timer of the runtime, which it has with `#[tokio::main]` and with `enable_all`.
    ///
    /// Without the TLS settings of `config` (feature `tls`), its [`ClientConfig::credential`] goes over plain TCP, so a token or a
    /// password is only for loopback or an already-secured transport then.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on a connection failure, a timeout, or an unexpected handshake reply. After a
    /// [`ClientError::NotLeader`], the client has not found the leader in this time.
    pub async fn connect_with<A: ToSocketAddrs>(
        addr: A,
        config: &ClientConfig,
    ) -> Result<AsyncClient, ClientError> {
        let found = within(config.connect_timeout, tokio::net::lookup_host(addr)).await?;
        let mut search = Search::new(found.collect(), config.connect_timeout);
        loop {
            let opened = match search.next_step() {
                Step::Try(address, limits) => AsyncClient::open(address, limits, config).await,
                Step::Follow(leader, limits) => {
                    AsyncClient::open(leader, Some(limits), config).await
                }
                Step::Wait(time) => {
                    tokio::time::sleep(time).await;
                    continue;
                }
                Step::GiveUp(error) => return Err(error),
            };
            match opened {
                Ok(client) => return Ok(client),
                Err(error) => search.failed(error)?,
            }
        }
    }

    /// Connects to `addr`, and says hello there.
    async fn open(
        addr: impl ToSocketAddrs,
        limits: Option<Limits>,
        config: &ClientConfig,
    ) -> Result<AsyncClient, ClientError> {
        let shorter = |one: Option<Duration>, other| [one, other].into_iter().flatten().min();
        let most = limits.map(|limits| limits.connect);
        let most = shorter(config.connect_timeout, most);
        let stream = within(most, TcpStream::connect(addr)).await?;
        let most = limits.map(|limits| limits.answer);
        let most = shorter(config.read_timeout, most);
        within(most, AsyncClient::say_hello(stream, config)).await
    }

    /// Makes a client of a connection.
    async fn say_hello(
        stream: TcpStream,
        config: &ClientConfig,
    ) -> Result<AsyncClient, ClientError> {
        // Disable Nagle (#1028), a verbatim port of the sync client's `dial`: the produce/ack and
        // fetch paths are small-frame request-response, where Nagle + the broker's delayed ACK
        // stacks an RTT-scale stall onto every awaited round-trip on a real network. BEST-EFFORT:
        // a failed setsockopt degrades latency only, never correctness, so it must not fail an
        // otherwise-successful connect.
        let _ = stream.set_nodelay(true);
        // Wrap the socket: TLS 1.3 when `config.tls` is set (verify the broker + drive the handshake
        // HERE, so a bad certificate fails the connect, never a silent plaintext fallback), else a
        // zero-cost plaintext `Wire`. On a non-tls build every connection is plaintext. A verbatim port
        // of the sync client's `connect_with` wrap, swapping the blocking handshake for the async one.
        #[cfg(feature = "tls")]
        let stream = match &config.tls {
            Some(tls_config) => Wire::connect_tls(stream, tls_config).await?,
            None => Wire::Plain(stream),
        };
        #[cfg(not(feature = "tls"))]
        let stream = Wire::Plain(stream);
        let mut client = AsyncClient {
            stream,
            patience: Patience {
                read: config.read_timeout,
                write: config.write_timeout,
                ..Patience::default()
            },
            buf: Vec::new(),
            owed: Owed::Nothing,
            negotiated_credit: None,
            decompresses: config.decompresses,
            room: Fetch::room(None),
            has_room_for: u32::MAX,
            negotiated_credit_bytes: None,
            gap_marker_enabled: false,
            streaming_enabled: false,
            deliver_batch_enabled: false,
            streams_enabled: false,
            ephemeral_groups_enabled: false,
            knows_only_new: false,
            streams_can_wait: false,
            tells_subjects: false,
            takes_stream_and_subject: false,
            negotiated_default_tier: None,
            is_subscribed: false,
            notices: Notices::default(),
        };
        // The handshake: send a versioned Connect body carrying any requested credit and the
        // capability bits, then read the Info advertisement and adopt the negotiated state. Byte-for-byte
        // the sync client's `connect_with` body.
        let mut connect_body = Vec::new();
        encode_connect(
            &ConnectBody {
                wants_ephemeral_groups: config.request_ephemeral_groups,
                requested_credit: config.requested_consumer_credit,
                requested_credit_bytes: config.requested_consumer_credit_bytes,
                wants_gap_marker: config.request_gap_marker,
                default_ack_level: config.default_ack_level.map(AckLevel::as_u8),
                understands_streaming: config.understands_streaming,
                default_tier: config.default_consume_tier.map(ConsumeTier::as_u8),
                understands_deliver_batch: config.understands_deliver_batch,
                understands_streams: config.understands_streams,
                // The compressed-delivery capability bit (#1066), ON by default — byte-for-byte the sync
                // client's body, so a `--compression` broker ships this decode-capable client
                // stored-compressed records verbatim.
                understands_compressed_delivery: config.understands_compressed_delivery,
                wants_subject_filter: config.request_subject_filter,
                wants_subjects: true,
            },
            &mut connect_body,
        );
        // Append the connection-scoped auth section (#631, #884) IFF the caller configured a credential,
        // AFTER the v1 body — byte-for-byte the sync client's `connect_with` auth wiring and the exact
        // wire the server parses with `parse_connect_auth`. With no credential (the default) nothing is
        // appended and the body stays the pre-#631 `Connect`, so an unauthenticated connect is unchanged.
        if let Some(cred) = &config.credential {
            // The `Mtls` mechanism authenticates on the client CERTIFICATE presented at the TLS handshake
            // — its `Connect` body carries no credential bytes (#957). Guard it client-side: sending
            // `Mtls` without a configured client certificate would be rejected by the server as an
            // authorization violation, so fail fast here with an actionable error instead. A verbatim port
            // of the sync client's guard.
            #[cfg(feature = "tls")]
            if matches!(cred.mechanism, AuthMechanism::Mtls)
                && !config
                    .tls
                    .as_ref()
                    .is_some_and(TlsClientConfig::has_client_cert)
            {
                return Err(ClientError::Tls(
                    "the Mtls credential authenticates on a client certificate, but none is \
                     configured: set ClientConfig.tls to a TlsClientConfig::with_client_cert(...)"
                        .to_string(),
                ));
            }
            append_connect_auth(&mut connect_body, cred).map_err(ClientError::Body)?;
        }
        // An EMPTY/old-server Info decodes to no advertisement, leaving the negotiated state at its
        // defaults (backward-compat); a malformed Info body is a typed error, never a panic.
        let info = client
            .call(FrameType::Connect, &connect_body, |ty, body| match ty {
                FrameType::Info => decode_info(body).map_err(ClientError::Body),
                FrameType::NotLeader => Err(not_leader_error(body)),
                other => Err(ClientError::Unexpected(other)),
            })
            .await?;
        client.negotiated_credit = info.credit.map(|c| c.negotiated);
        client.negotiated_credit_bytes = info.credit_bytes.map(|c| c.negotiated);
        client.room = Fetch::room(client.negotiated_credit_bytes);
        client.gap_marker_enabled = info.gap_marker;
        client.streaming_enabled = info.streaming;
        client.negotiated_default_tier = info.default_tier.map(ConsumeTier::from_u8);
        client.deliver_batch_enabled = info.deliver_batch;
        client.streams_enabled = info.streams;
        client.ephemeral_groups_enabled = info.ephemeral_groups;
        client.knows_only_new = info.only_new;
        client.streams_can_wait = info.streams_wait;
        client.tells_subjects = info.subjects;
        client.takes_stream_and_subject = info.pub_to_subject;
        Ok(client)
    }

    /// Whether this client is closed, because a request on it was interrupted: every further call returns
    /// [`ClientError::Closed`], so connect again. See "After an error" on [`AsyncClient`].
    ///
    /// This reads the client's own state and does not probe the socket: a broker that has gone away is
    /// noticed by the next request, not here.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.owed == Owed::Reply
    }

    /// The local socket address of this connection, if the OS reports it.
    ///
    /// # Errors
    /// Returns the underlying [`std::io::Error`] (as a [`ClientError::Io`]) when the OS cannot report
    /// the address.
    pub fn local_addr(&self) -> Result<SocketAddr, ClientError> {
        self.stream.local_addr().map_err(ClientError::Io)
    }

    /// The per-consumer MESSAGE credit NEGOTIATED for this connection, or `None` if the server did not
    /// advertise one. [`AsyncClient::fetch`] caps its batch at this value.
    #[must_use]
    pub fn negotiated_credit(&self) -> Option<u32> {
        self.negotiated_credit
    }

    /// The per-consumer BYTE budget negotiated for this connection, or `None` if not advertised.
    #[must_use]
    pub fn negotiated_credit_bytes(&self) -> Option<u64> {
        self.negotiated_credit_bytes
    }

    /// Whether the gap-marker capability is ACTIVE on this connection: when `true`, a skipped span
    /// arrives in [`Fetch::gaps`] as a typed [`Gap`]; when `false`, in [`Fetch::truncations`].
    #[must_use]
    pub fn gap_marker_enabled(&self) -> bool {
        self.gap_marker_enabled
    }

    /// Whether the streaming consume tier (Tier-S) is ACTIVE on this connection.
    #[must_use]
    pub fn streaming_enabled(&self) -> bool {
        self.streaming_enabled
    }

    /// Whether the raw-framed `DeliverBatch` frame is ACTIVE on this connection.
    #[must_use]
    pub fn deliver_batch_enabled(&self) -> bool {
        self.deliver_batch_enabled
    }

    /// Whether the stream-addressed wire verbs are ACTIVE on this connection.
    #[must_use]
    pub fn streams_enabled(&self) -> bool {
        self.streams_enabled
    }

    /// Whether EPHEMERAL consumer groups are ACTIVE on this connection (#771): `true` only when
    /// this client advertised [`ClientConfig::request_ephemeral_groups`] AND the server confirmed
    /// the capability in `Info`. When `false`, [`AsyncClient::subscribe_ephemeral`] fails locally
    /// with [`ClientError::CapabilityNotNegotiated`] — the guard against an OLD server that would
    /// tolerate the subscribe flag and silently bind a DURABLE group.
    #[must_use]
    pub fn ephemeral_groups_enabled(&self) -> bool {
        self.ephemeral_groups_enabled
    }

    /// Whether the broker says with which subject a message was published ([`Message::subject`]). One of version 0.1.0 does not.
    #[must_use]
    pub fn tells_subjects(&self) -> bool {
        self.tells_subjects
    }

    /// Whether the broker stores a message with a subject in a stream that the message names, too ([`Destination::Exact`]). One of
    /// version 0.1.0 does not.
    #[must_use]
    pub fn takes_stream_and_subject(&self) -> bool {
        self.takes_stream_and_subject
    }

    /// The connection-wide DEFAULT consume tier the SERVER adopted for this connection (echoed in
    /// `Info`), or `None`.
    #[must_use]
    pub fn negotiated_default_tier(&self) -> Option<ConsumeTier> {
        self.negotiated_default_tier
    }

    /// Produces a message and returns its assigned log offset.
    ///
    /// The async port of [`ironbus_client::Client::produce`]: it writes the `Pub` frame and `await`s
    /// the covering group-commit `PubAck`, so on return the record is durable (ack-implies-durable).
    /// One publish in flight at a time.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, an over-large field, or a server error.
    pub async fn produce(&mut self, message: &PubBody<'_>) -> Result<u64, ClientError> {
        self.produce_dedup(message).await.map(|ack| ack.offset)
    }

    /// Produces a message and returns the full [`ProduceAck`]: the assigned (or, on a dedup hit, the
    /// ORIGINAL) offset plus the `duplicate` indication. The async port of
    /// [`ironbus_client::Client::produce_dedup`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, an over-large field, or a server error.
    pub async fn produce_dedup(
        &mut self,
        message: &PubBody<'_>,
    ) -> Result<ProduceAck, ClientError> {
        let mut body = Vec::new();
        let verb = publish::request(Destination::Stream(""), message, &mut body)?;
        self.call_produce(verb, &body).await
    }

    /// Produces a message FIRE-AND-FORGET (QoS-0): writes the `Pub` frame with the canonical
    /// fire-and-forget bit set and returns WITHOUT reading a reply (the broker sends no `PubAck` for a
    /// faf produce). The async port of [`ironbus_client::Client::produce_fire_and_forget`]; the broker
    /// may drop the publish under load and the producer accepts loss by contract.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error or an over-large field. There is no reply, so a
    /// broker-side drop is not reported.
    pub async fn produce_fire_and_forget(
        &mut self,
        message: &PubBody<'_>,
    ) -> Result<(), ClientError> {
        let faf = PubBody {
            fire_and_forget: true,
            ..*message
        };
        let mut body = Vec::new();
        encode_pub(&faf, &mut body).map_err(ClientError::Body)?;
        self.send(FrameType::Pub, &body).await?;
        // The broker sends no PubAck for a fire-and-forget produce, so there is no reply to wait for.
        self.owed = Owed::Nothing;
        Ok(())
    }

    /// Publishes a message to the default stream, and waits for as much as `level` says (#494). The async port of
    /// [`ironbus_client::Client::produce_with_ack_level`].
    ///
    /// - [`AckLevel::NoAck`]: for nothing, like [`AsyncClient::produce_fire_and_forget`]. The result is `None`.
    /// - [`AckLevel::ServerAck`]: until the message is stored, like [`AsyncClient::produce`]. The result is its offset.
    /// - [`AckLevel::ServerAndClientAck`]: the same. The broker also says when a consumer has confirmed the message, but
    ///   only [`AsyncClient::produce_confirmed`] waits for that.
    ///
    /// What the message itself says about this does not count.
    ///
    /// # Errors
    /// As [`AsyncClient::produce`]. With [`AckLevel::NoAck`], nobody hears about a message that the broker has not stored.
    pub async fn produce_with_ack_level(
        &mut self,
        message: &PubBody<'_>,
        level: AckLevel,
    ) -> Result<Option<u64>, ClientError> {
        if level == AckLevel::NoAck {
            self.produce_fire_and_forget(message).await?;
            return Ok(None);
        }
        let message = publish::at_level(message, level);
        self.produce(&message).await.map(Some)
    }

    /// Publishes a message to the default stream, and waits until a consumer has confirmed it (#497). The async port of
    /// [`ironbus_client::Client::produce_confirmed`].
    ///
    /// The result says where the message is, and what has become of it. It is stored in any case, also after `timeout`
    /// ([`ConfirmOutcome::LocalTimeout`]). What counts is what the consumers of the default group do, the one without a name. A
    /// message that the broker had already is only confirmed to the connection from which it came first.
    ///
    /// The broker only says something while it answers a request. So this sends a `Ping` from time to time, with pauses of at
    /// most 32 milliseconds. Whoever cancels this call in one of these pauses can go on with the client.
    ///
    /// Only messages in the default stream of the broker can be confirmed like this. A client that belongs to a tenant has a
    /// default stream of its own, and gets an error.
    ///
    /// # Errors
    /// As [`AsyncClient::produce`]. If the connection ends after the broker has stored the message, that is an error, too. But if
    /// the broker just does not answer any more, the result is [`ConfirmOutcome::LocalTimeout`]. The client is closed then
    /// ([`AsyncClient::is_closed`]), and all this can take [`ClientConfig::read_timeout`] longer than `timeout`.
    pub async fn produce_confirmed(
        &mut self,
        message: &PubBody<'_>,
        timeout: Duration,
    ) -> Result<ProduceConfirmation, ClientError> {
        let message = publish::at_level(message, AckLevel::ServerAndClientAck);
        let offset = self.produce(&message).await?;
        let mut polls = Polls::until(deadline_after(timeout));
        loop {
            // It may be here before the first round: an earlier request can have met it.
            if let Some(outcome) = self.notices.take_confirm(offset) {
                return Ok(ProduceConfirmation { offset, outcome });
            }
            let Some(pause) = polls.next_pause() else {
                let outcome = ConfirmOutcome::LocalTimeout;
                return Ok(ProduceConfirmation { offset, outcome });
            };
            sleep(pause).await;
            self.collect_notices(polls.deadline).await?;
        }
    }

    /// Gives the broker one chance to send this connection its [`Notices`]: a `Ping` that also sets aside what came with the
    /// `Pong`. The async port of the sync client's `collect_notices`.
    ///
    /// If the `Pong` is still missing at `deadline`, this returns without one and the client is closed, since
    /// that `Pong` could still arrive.
    async fn collect_notices(&mut self, deadline: Instant) -> Result<(), ClientError> {
        self.send(FrameType::Ping, &[]).await?;
        let (ty, body) = loop {
            match self.read_reply().await {
                Ok(reply) => break reply,
                // The broker may only be busy, so this goes on waiting for the same reply.
                Err(ClientError::Io(e)) if e.kind() == io::ErrorKind::TimedOut => {
                    if Instant::now() >= deadline {
                        return Ok(());
                    }
                }
                Err(e) => return Err(e),
            }
        };
        self.notices.set_aside_buffered(&mut self.buf)?;
        self.finish_call(ty, &body, expect_pong)
    }

    /// Produces a WINDOW of messages PIPELINED (#450): no `Pub` frame waits for the ack of the one before
    /// it, so the broker's group commit covers the whole window with ONE `fdatasync` instead of one
    /// per message. The async port of [`ironbus_client::Client::produce_window`]. The replies are FIFO in
    /// frame order, the per-connection wire contract, so the Nth returned ack belongs to the Nth message.
    /// Every ack keeps the unchanged at-least-once meaning: the record is fsynced-durable before the ack
    /// exists. Pipelining changes WHEN the client awaits, never what an ack means.
    ///
    /// Per-message `dedup` blocks are honored exactly as in [`AsyncClient::produce_dedup`] (a dedup hit
    /// returns `duplicate = true` for that slot). The `fire_and_forget` field is forced clear on every
    /// message: a QoS-0 produce has no reply and would desynchronize the FIFO window; use
    /// [`AsyncClient::produce_fire_and_forget`] for that path.
    ///
    /// On a server `Err` reply mid-window, the REMAINING replies are still drained (one reply per message
    /// is the contract, so the connection stays usable for the next call) and the FIRST error returns. An
    /// IO error or an unexpected frame type aborts immediately and closes the client. An empty window
    /// returns an empty vec without touching the wire.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, an over-large field, an unexpected frame, or the first
    /// server error in the window.
    pub async fn produce_window(
        &mut self,
        messages: &[PubBody<'_>],
    ) -> Result<Vec<ProduceAck>, ClientError> {
        let to = Destination::Stream("");
        let messages = messages.iter().map(|message| (to, *message));
        let results = self.send_window(publish::requests(messages)?).await?;
        results.into_iter().collect()
    }

    /// Publishes many messages at once, each to a stream, a priority level or a subject of its own. The async port of
    /// [`ironbus_client::Client::publish_window`], which says more about it.
    ///
    /// The result says for each message, in their order, where it is now or why the broker has not stored it. A message that is
    /// refused does not concern the others.
    ///
    /// # Errors
    /// [`ClientError::Body`] or [`ClientError::Frame`] if a message is too large, and [`ClientError::CapabilityNotNegotiated`] if
    /// the broker is too old for one of them. The client has sent none of them then. Any other error closes the client, and the
    /// broker may have stored some of the messages.
    pub async fn publish_window(
        &mut self,
        messages: &[(Destination<'_>, PubBody<'_>)],
    ) -> Result<Vec<Result<ProduceAck, ClientError>>, ClientError> {
        publish::check(messages, self.takes_stream_and_subject)?;
        let requests = publish::requests(messages.iter().copied())?;
        self.send_window(requests).await
    }

    /// Publishes one message to any [`Destination`]. The result says where it is, and whether the broker had it already
    /// ([`AsyncClient::produce_dedup`]).
    ///
    /// # Errors
    /// As [`AsyncClient::publish_window`], and [`ClientError::Server`] if the broker has not stored the message.
    pub async fn publish(
        &mut self,
        to: Destination<'_>,
        message: &PubBody<'_>,
    ) -> Result<ProduceAck, ClientError> {
        let mut results = self.publish_window(&[(to, *message)]).await?;
        let missing = ClientError::BadResponse("no answer to a publish");
        results.pop().unwrap_or(Err(missing))
    }

    /// Sends so many requests that publish a message, and takes their answers.
    async fn send_window(
        &mut self,
        (wire, count): (Vec<u8>, usize),
    ) -> Result<Vec<Result<ProduceAck, ClientError>>, ClientError> {
        let mut results = Vec::with_capacity(count);
        if count > 0 {
            self.exchange(&wire, count, |ty, body| {
                results.push(publish::outcome(ty, body)?);
                Ok(())
            })
            .await?;
        }
        Ok(results)
    }

    /// Publishes many messages to the default stream, and takes the broker's answers while it still sends (#458). So neither of the
    /// two waits for the other, as they do between two calls of [`AsyncClient::produce_window`]. The async port of
    /// [`ironbus_client::Client::produce_stream`]. Unlike that one, it can be used over TLS, too.
    ///
    /// At most `window` messages have no answer yet at any time. If the broker refuses a message, the others are sent all the
    /// same, and the result says how many it has refused and why the first of them.
    ///
    /// `messages` must not block, because it runs as a part of this call. If the messages come one by one, for example out of a
    /// channel, use [`AsyncClient::pipelined_producer`].
    ///
    /// ```no_run
    /// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// use ironbus_client_async::{proto::PubBody, AsyncClient};
    ///
    /// let mut client = AsyncClient::connect("127.0.0.1:7777").await?;
    /// let lines = ["first", "second", "third"];
    /// let messages = lines.iter().map(|line| PubBody {
    ///     flags: 0, timestamp_ms: 0, key: b"", headers: b"",
    ///     dedup: None, fire_and_forget: false, payload: line.as_bytes(),
    /// });
    /// let summary = client.produce_stream(messages, 256).await?;
    /// println!("{} stored, {} refused", summary.acked, summary.server_errors);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// [`ClientError::Body`] or [`ClientError::Frame`] if a message is too large, or another error if the connection fails. Every
    /// error closes the client, and so does a call that is cancelled. The broker may have stored some of the messages then.
    pub async fn produce_stream<'a>(
        &mut self,
        messages: impl IntoIterator<Item = PubBody<'a>>,
        window: usize,
    ) -> Result<StreamSummary, ClientError> {
        let window = window.max(1);
        self.begin_request().await?;
        let (mut reader, mut writer) = tokio::io::split(&mut self.stream);
        let (buf, notices, patience) = (&mut self.buf, &mut self.notices, &self.patience);
        let (flow, room) = (Mutex::new(publish::Flow::default()), Notify::new());
        let lock = || flow.lock().unwrap_or_else(PoisonError::into_inner);
        let send = async {
            let (mut messages, mut buffer) = (messages.into_iter(), publish::Buffer::default());
            let mut is_over = false;
            while !is_over {
                if let Some(message) = messages.next() {
                    buffer.add(&message)?;
                } else {
                    buffer.add_ping()?;
                    is_over = true;
                }
                if is_over || buffer.is_full(window) {
                    // A slow disk makes a small write as expensive as a large one, so this waits until there is room for all.
                    while !lock().try_send(&buffer, window) {
                        room.notified().await;
                    }
                    patience.write_out(&mut writer, &buffer.wire).await?;
                    buffer.clear();
                }
            }
            Ok::<(), ClientError>(())
        };
        let receive = async {
            loop {
                let (ty, body) = read_reply_from(&mut reader, buf, notices, patience).await?;
                if lock().take(ty, &body)? {
                    return Ok(());
                }
                room.notify_one();
            }
        };
        tokio::try_join!(send, receive)?;
        self.owed = Owed::Nothing;
        let flow = flow.into_inner().unwrap_or_else(PoisonError::into_inner);
        Ok(flow.summary)
    }

    /// As in the blocking client: so many messages the client asks for if the caller wants `max`.
    fn within_credit(&self, max: u32) -> u32 {
        let credit = self.negotiated_credit.unwrap_or(u32::MAX);
        max.min(credit).min(self.has_room_for)
    }

    /// Fetches up to `max` messages. Returns the delivered messages (possibly fewer, or none).
    ///
    /// A message that this client cannot decompress is in [`Fetch::unreadable`].
    ///
    /// The async port of [`ironbus_client::Client::fetch`]: the requested batch is capped at the
    /// negotiated per-consumer credit when the server advertised one, and the deliver path applies the
    /// same transparent decompression. The decode/credit-bound logic is identical to the sync client.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, a decode failure, or a server that
    /// streams more frames than the requested credit.
    pub async fn fetch(&mut self, max: u32) -> Result<Fetch, ClientError> {
        let max = self.within_credit(max);
        self.send(FrameType::Flow, &max.to_le_bytes()).await?;
        let limit = usize::try_from(max).unwrap_or(usize::MAX);
        self.read_fetch_response(limit).await
    }

    /// Reads and decodes a batch delivery response (the shared tail of [`AsyncClient::fetch`]): a run of
    /// `Deliver` / `DeliverBatch` frames (transparently decompressed), with any interleaved
    /// `DeadLetter` / `Truncated` / `GapMarker` advisories, terminated by exactly one `FlowEnd` (or an
    /// `Err`). `limit` bounds the TOTAL frames so a buggy or hostile server cannot stream without bound.
    /// A verbatim port of the sync client's `read_fetch_response` with the reads awaited.
    #[allow(clippy::too_many_lines)] // one cohesive frame-dispatch loop (deliver / batch / advisory)
    async fn read_fetch_response(&mut self, limit: usize) -> Result<Fetch, ClientError> {
        let mut fetch = Fetch::default();
        // Each message and each notice takes one of the places that the client has asked for, so a buggy or hostile server cannot
        // send more of them.
        let mut frames = 0usize;
        let mut room = self.room;
        // Whether the messages of this fetch end before the answer does: at a damaged record, or because there is no room for
        // more. The rest is left for a later fetch. That of a streaming consumer starts with it, so that the broker can report
        // the damage.
        let mut cut_short = false;
        loop {
            // Buffer one complete frame, then decode its body by BORROWING it out of `self.buf`
            // (#818) rather than copying it into a throwaway owned `Vec` as `read_frame_from` does. Every
            // byte that survives into a `Message` is copied exactly once, while the borrow is live;
            // the frame is drained only after all surviving copies are made (`self.buf.drain` at the
            // loop bottom / before each terminal return), so the borrow-then-drain ordering holds.
            self.fill_frame().await?;
            let FrameDecode::Frame {
                type_tag,
                body,
                consumed,
            } = decode_frame(&self.buf).map_err(ClientError::Frame)?
            else {
                // `fill_frame` returns only once `decode_frame` yielded a complete `Frame`, and
                // `self.buf` is unchanged since, so a re-decode here cannot be `Incomplete`.
                unreachable!("fill_frame guarantees a complete frame at the front of the buffer");
            };
            let frame_type =
                FrameType::from_u8(type_tag).ok_or(ClientError::UnknownFrameType(type_tag))?;
            if self.notices.set_aside(frame_type, body)? {
                self.buf.drain(..consumed);
                continue;
            }
            if !matches!(frame_type, FrameType::FlowEnd | FrameType::Err) {
                if frames >= limit {
                    return Err(ClientError::BadResponse(
                        "server streamed more frames than the requested credit",
                    ));
                }
                frames += 1;
            }
            match frame_type {
                FrameType::Deliver | FrameType::DeliverSubject | FrameType::DeliverBatch
                    if cut_short => {}
                FrameType::Deliver | FrameType::DeliverSubject => {
                    let message = match frame_type {
                        FrameType::DeliverSubject => decode_deliver_subject(body),
                        _ => decode_deliver(body).map(|message| (&b""[..], message)),
                    };
                    let (subject, d) = message.map_err(ClientError::Body)?;
                    if !fetch.add(&d, subject, self.decompresses, &mut room) {
                        cut_short = true;
                        self.has_room_for = fetch.message_count();
                    }
                }
                // A raw-framed batch: ONE frame carrying a contiguous run of records as their ON-DISK
                // frame bytes. Decode the header, then each on-disk frame, reconstructing each offset
                // POSITIONALLY (first_offset + i) and feeding it through the SAME per-record path a
                // `Deliver` takes — byte-for-byte the sync client's DeliverBatch arm.
                FrameType::DeliverBatch => {
                    let (header, record_bytes) =
                        decode_deliver_batch(body).map_err(ClientError::Body)?;
                    frames = frames
                        .saturating_add(header.record_count as usize)
                        .saturating_sub(1);
                    if frames > limit {
                        return Err(ClientError::BadResponse(
                            "server streamed more records than the requested credit",
                        ));
                    }
                    let mut cursor = 0usize;
                    let mut offset = header.first_offset;
                    let mut decoded = 0u32;
                    while cursor < record_bytes.len() {
                        // The broker sends the records as they lie on its disk, and checks only the first.
                        let Ok((view, subject, _, consumed)) =
                            ironbus_core::codec::decode_with_names(&record_bytes[cursor..])
                        else {
                            cut_short = true;
                            break;
                        };
                        let d = DeliverBody {
                            offset,
                            generation: header.generation,
                            flags: view.flags.bits(),
                            timestamp_ms: view.timestamp_ms,
                            key: view.key,
                            headers: view.headers,
                            payload: view.payload,
                        };
                        // An older broker sends such a record to a tenant with the name that only the broker uses.
                        let subject = if self.tells_subjects { subject } else { b"" };
                        if !fetch.add(&d, subject, self.decompresses, &mut room) {
                            cut_short = true;
                            self.has_room_for = fetch.message_count();
                            break;
                        }
                        offset = offset.saturating_add(1);
                        decoded = decoded.saturating_add(1);
                        cursor += consumed;
                    }
                    if cut_short {
                        if fetch.message_count() == 0 {
                            return Err(ClientError::BadResponse(
                                "DeliverBatch starts with a malformed record",
                            ));
                        }
                    } else if cursor != record_bytes.len() || decoded != header.record_count {
                        return Err(ClientError::BadResponse(
                            "DeliverBatch record_count or body length mismatch",
                        ));
                    }
                }
                FrameType::DeadLetter => {
                    let dl = decode_dead_letter(body).map_err(ClientError::Body)?;
                    fetch.dead_letters.push(DeadLetter {
                        offset: dl.offset,
                        reason: dl.reason,
                    });
                }
                FrameType::Truncated => {
                    let t = decode_truncated(body)?;
                    fetch.truncations.push(t);
                }
                FrameType::GapMarker => {
                    let g = decode_gap_marker(body).map_err(ClientError::Body)?;
                    fetch.gaps.push(Gap {
                        from: g.from,
                        to: g.to,
                        bytes_skipped: g.bytes_skipped,
                        reason: g.reason,
                    });
                }
                FrameType::FlowEnd => {
                    let end = decode_flow_end(body).map_err(ClientError::Body)?;
                    // Drain the terminating FlowEnd before returning so the connection is left framed
                    // for the next request, exactly as the old `read_frame` (drain-then-return) did.
                    self.buf.drain(..consumed);
                    self.owed = Owed::Nothing;
                    fetch.start_offset = end.start;
                    return Ok(fetch);
                }
                FrameType::Err => {
                    // Err is a connection-preserving per-Flow terminator (the server keeps the
                    // connection open after a fetch Err), so drain the terminating Err frame before
                    // returning to keep the connection framed for reuse, exactly as FlowEnd and the
                    // old `read_frame` (drain-then-return) did. Materialize the owned message first
                    // since `body` borrows `self.buf`, which the drain then mutates.
                    let err = ServerError::from_wire(body);
                    self.buf.drain(..consumed);
                    self.owed = Owed::Nothing;
                    return Err(ClientError::Server(err));
                }
                other => return Err(ClientError::Unexpected(other)),
            }
            // A non-terminating frame (delivery / batch / advisory) was fully ingested above; every
            // surviving byte is now owned by a `Message`, so the borrow is dead and the frame can be
            // dropped from the buffer.
            self.buf.drain(..consumed);
        }
    }

    /// Acks a fetched message by its offset and fencing generation. Returns `true` if committed,
    /// `false` if the token was fenced (stale). The async port of [`ironbus_client::Client::ack`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, or a wrong-shape reply.
    pub async fn ack(&mut self, offset: u64, generation: u64) -> Result<bool, ClientError> {
        let ack = AckBody {
            op: AckOp::Ack,
            offset,
            generation,
            delay_ms: 0,
        };
        self.call_settle(&ack, "ack reply was not a one-byte status", |status| {
            Some(status == 1)
        })
        .await
    }

    /// Acks MANY fetched messages in ONE pipelined round-trip: encode every `(offset, generation)` ack
    /// into one buffer, write it once, then drain exactly one `AckStatus` reply per ack in FIFO order.
    /// Returns one `bool` per ack IN INPUT ORDER (`true` = committed, `false` = fenced). The async port
    /// of [`ironbus_client::Client::ack_many`]. An empty slice is a no-op `Ok(vec![])`.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO/encode error, a wrong-shape reply, an unexpected frame, or a
    /// server `Err` reply (the first one kept).
    pub async fn ack_many(&mut self, acks: &[(u64, u64)]) -> Result<Vec<bool>, ClientError> {
        if acks.is_empty() {
            return Ok(Vec::new());
        }
        // Phase 1: encode every Ack into ONE buffer and write it with ONE write.
        let mut body = Vec::new();
        let mut wire = Vec::with_capacity(acks.len() * 32);
        for &(offset, generation) in acks {
            body.clear();
            encode_ack(
                &AckBody {
                    op: AckOp::Ack,
                    offset,
                    generation,
                    delay_ms: 0,
                },
                &mut body,
            );
            encode_frame(FrameType::Ack, &body, &mut wire).map_err(ClientError::Frame)?;
        }
        // Phase 2: drain exactly one reply per ack, FIFO. A server Err consumes its slot and is
        // remembered; the drain continues so the connection is not desynchronized.
        let mut statuses = Vec::with_capacity(acks.len());
        let mut first_err: Option<ClientError> = None;
        self.exchange(&wire, acks.len(), |ty, body| {
            match (ty, body) {
                (FrameType::AckStatus, &[status]) => statuses.push(status == 1),
                (FrameType::AckStatus, _) => {
                    return Err(ClientError::BadResponse(
                        "ack reply was not a one-byte status",
                    ))
                }
                (FrameType::Err, body) => {
                    first_err
                        .get_or_insert_with(|| ClientError::Server(ServerError::from_wire(body)));
                }
                (other, _) => return Err(ClientError::Unexpected(other)),
            }
            Ok(())
        })
        .await?;
        match first_err {
            Some(e) => Err(e),
            None => Ok(statuses),
        }
    }

    /// Negatively-acks a fetched message so the broker requeues it for redelivery. `delay_ms`
    /// caps the redelivery backoff for this attempt; `None` lets the broker apply its configured
    /// backoff schedule. Returns `true` if the broker requeued it, `false` if the token was fenced
    /// (stale: it already redelivered, was acked, or you nacked it before; either way do not drop
    /// local state). The async port of [`ironbus_client::Client::nack`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, or a wrong-shape reply.
    pub async fn nack(
        &mut self,
        offset: u64,
        generation: u64,
        delay_ms: Option<u64>,
    ) -> Result<bool, ClientError> {
        let nack = AckBody {
            op: AckOp::Nack,
            offset,
            generation,
            // u64::MAX is the wire sentinel for "no explicit delay, use the server schedule".
            delay_ms: delay_ms.unwrap_or(u64::MAX),
        };
        self.call_settle(&nack, "nack reply was not a one-byte status", |status| {
            Some(status == 1)
        })
        .await
    }

    /// Terminates delivery of a fetched message: an intentional drop. The broker commits past it so
    /// it never redelivers and is NOT dead-lettered. Returns `true` if it was dropped, `false` if the
    /// token was fenced (stale: it already redelivered or was acked). The async port of
    /// [`ironbus_client::Client::term`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, or a wrong-shape reply.
    pub async fn term(&mut self, offset: u64, generation: u64) -> Result<bool, ClientError> {
        let term = AckBody {
            op: AckOp::Term,
            offset,
            generation,
            delay_ms: 0,
        };
        self.call_settle(&term, "term reply was not a one-byte status", |status| {
            Some(status == 1)
        })
        .await
    }

    /// Reports that work on a fetched message is still in progress, extending its lease by one
    /// visibility window so it is not redelivered while the consumer keeps working. The async port
    /// of [`ironbus_client::Client::progress`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, or a wrong-shape reply.
    pub async fn progress(
        &mut self,
        offset: u64,
        generation: u64,
    ) -> Result<ProgressOutcome, ClientError> {
        let progress = AckBody {
            op: AckOp::Progress,
            offset,
            generation,
            delay_ms: 0,
        };
        self.call_settle(
            &progress,
            "progress reply was not a known one-byte status",
            |status| match status {
                1 => Some(ProgressOutcome::Extended),
                2 => Some(ProgressOutcome::CapReached),
                0 => Some(ProgressOutcome::Fenced),
                _ => None,
            },
        )
        .await
    }

    /// Sends a keepalive ping and awaits the pong. The async port of [`ironbus_client::Client::ping`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, or an unexpected reply.
    pub async fn ping(&mut self) -> Result<(), ClientError> {
        self.call(FrameType::Ping, &[], expect_pong).await
    }

    /// Subscribes this connection to a named work-group: subsequent fetches and acks route to that
    /// group. An empty name selects the default group. The async port of
    /// [`ironbus_client::Client::subscribe`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the subscription, or a frame/connection error.
    pub async fn subscribe(&mut self, group: &str) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_sub(
            &SubBody {
                group: group.as_bytes(),
            },
            &mut body,
        );
        self.call_ok(FrameType::Sub, &body).await
    }

    /// Reverts this connection to the default work-group. The async port of
    /// [`ironbus_client::Client::unsubscribe`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] on a server error, or a connection error.
    pub async fn unsubscribe(&mut self) -> Result<(), ClientError> {
        self.call_ok(FrameType::Unsub, &[]).await
    }

    /// Sends a BROADCAST cumulative ack: commits the named broadcast group's single cursor up to the
    /// EXCLUSIVE offset `up_to` in one move. Safe ONLY for a broadcast group (the server hard-rejects it
    /// for a competing/`key_shared` group). An empty `group` selects the default group. The async port
    /// of [`ironbus_client::Client::cumulative_ack`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the verb, or a frame/connection error.
    pub async fn cumulative_ack(&mut self, group: &str, up_to: u64) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_cumulative_ack(
            &CumulativeAckBody {
                up_to,
                group: group.as_bytes(),
            },
            &mut body,
        );
        self.call_ok(FrameType::CumulativeAck, &body).await
    }

    /// Batch-pull FETCH: drains up to `max_records` records (and at most `max_bytes` total payload
    /// bytes) in ONE round-trip, the amortized twin of [`AsyncClient::fetch`]. The response is
    /// byte-for-byte a `fetch` response past the request frame. The async port of
    /// [`ironbus_client::Client::fetch_batch`].
    ///
    /// If there is no message, the broker waits as long as `expires` for one. It waits for at most 30 seconds, or
    /// as long as `--consume-longpoll-ms` says if that is more, and for at most three quarters of
    /// [`ClientConfig::read_timeout`], because this client gives up after that. With [`Duration::ZERO`], the
    /// setting of the broker counts, and the default is not to wait. With `no_wait`, the answer has what is ready.
    /// A call that is cancelled closes the client. So wait less than the limit that you have for the whole call.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error, or a server that delivers more frames
    /// than the requested record cap.
    pub async fn fetch_batch(
        &mut self,
        max_records: u32,
        max_bytes: u64,
        expires: Duration,
        no_wait: bool,
    ) -> Result<Fetch, ClientError> {
        let max_records = self.within_credit(max_records);
        let mut body = Vec::new();
        encode_fetch(
            &FetchBody {
                max_records,
                max_bytes,
                expires_ms: within_patience(expires, self.patience.read),
                no_wait,
            },
            &mut body,
        );
        self.send(FrameType::Fetch, &body).await?;
        let limit = usize::try_from(max_records).unwrap_or(usize::MAX);
        self.read_fetch_response(limit).await
    }

    // ---- stream-addressed wire verbs (#588) ----

    /// CREATE-OR-ENSURE a NAMED stream by id (#588): the `StreamDeclare` verb. The async port of
    /// [`ironbus_client::Client::declare_stream`]. Idempotent — re-declaring an existing stream is a
    /// no-op success — and the broker materializes the stream's independent log on the first declare.
    /// Requires the connection to have negotiated stream addressing
    /// ([`ClientConfig::understands_streams`] AND the server confirming it, observable via
    /// [`AsyncClient::streams_enabled`]); a server that did not negotiate it replies an `Err`. The
    /// default stream (the empty name) is always present and need not be declared.
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the declare (capability not negotiated, or
    /// a malformed/over-long name), [`ClientError::Body`] on an over-large field, or a frame/connection
    /// error.
    pub async fn declare_stream(&mut self, stream: &str) -> Result<(), ClientError> {
        self.declare_stream_with(stream, 1, false).await
    }

    /// Creates a stream with `partitions` partitions, 1 to 4,096 (#693). Nothing happens if it exists already with as many.
    ///
    /// Each message goes to one of them: those with the same key always to the same one, and those without a key to each in
    /// turn. The order of the messages is kept within a partition. So several consumers can read a stream at the same time, one
    /// partition each ([`AsyncClient::subscribe_to_partition`]), and still get the messages of a key in their order.
    ///
    /// The number of partitions never changes, because the messages of a key would move to another one.
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, for example because the stream exists with another number of
    /// partitions, or because of `--max-streams`, where each partition counts. Another error if the connection fails.
    pub async fn declare_partitioned_stream(
        &mut self,
        stream: &str,
        partitions: u32,
    ) -> Result<(), ClientError> {
        self.declare_stream_with(stream, partitions, false).await
    }

    /// CREATE-OR-ENSURE a PRIORITY-MODE stream with `levels` priority lanes (#553): the async port of
    /// [`ironbus_client::Client::declare_priority_stream`]. `levels` must be `>= 2`; delivery drains the
    /// highest-priority non-empty lane first. MUTUALLY EXCLUSIVE with key-partitioning.
    ///
    /// # Errors
    /// As [`AsyncClient::declare_stream`], plus a server rejection for `levels < 2` or a mode conflict.
    pub async fn declare_priority_stream(
        &mut self,
        stream: &str,
        levels: u32,
    ) -> Result<(), ClientError> {
        self.declare_stream_with(stream, levels, true).await
    }

    async fn declare_stream_with(
        &mut self,
        stream: &str,
        partition_count: u32,
        priority: bool,
    ) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_stream_declare(
            &StreamDeclareBody {
                stream_id: stream.as_bytes(),
                partition_count,
                priority,
            },
            &mut body,
        )
        .map_err(ClientError::Body)?;
        self.call_ok(FrameType::StreamDeclare, &body).await
    }

    /// PAUSES delivery for the named work-group `group` of `stream` for `pause_ms` milliseconds
    /// (#771, the `PauseGroup` verb): the async port of [`ironbus_client::Client::pause_group`].
    /// The empty stream name addresses the default stream; `pause_ms = 0` is exactly
    /// [`AsyncClient::resume_group`]. The broker gates the group's delivery until the window
    /// elapses (auto-resume) or an explicit resume, with the group's cursor, in-flight leases
    /// (their visibility clock stopped for the paused span), and subscriptions intact. Requires
    /// the `admin` scope on an auth-enabled broker; a NAMED stream additionally requires the
    /// negotiated streams capability.
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the broker rejects the pause (a malformed/default group
    /// name, an unknown stream, the group cap, or a missing scope/capability),
    /// [`ClientError::Body`] on an over-large field, or a frame/connection error.
    pub async fn pause_group(
        &mut self,
        stream: &str,
        group: &str,
        pause_ms: u64,
    ) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_pause_group(
            &PauseGroupBody {
                stream_id: stream.as_bytes(),
                group: group.as_bytes(),
                pause_ms,
            },
            &mut body,
        )
        .map_err(ClientError::Body)?;
        self.call_ok(FrameType::PauseGroup, &body).await
    }

    /// RESUMES delivery for a paused work-group immediately (#771): sugar for
    /// [`AsyncClient::pause_group`] with `pause_ms = 0`. A no-op success on a group that is not
    /// paused.
    ///
    /// # Errors
    /// As [`AsyncClient::pause_group`].
    pub async fn resume_group(&mut self, stream: &str, group: &str) -> Result<(), ClientError> {
        self.pause_group(stream, group, 0).await
    }

    /// Asks what the broker knows about `stream` (#588): whether it exists, its first and last offset, and how many partitions or
    /// priority levels it has. It does not have to exist. The empty name is the default stream.
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker cannot tell, for example because the files of the stream are damaged, or another
    /// error if the connection fails.
    pub async fn stream_info(&mut self, stream: &str) -> Result<StreamInfo, ClientError> {
        self.ask_about(stream, false).await.map(StreamInfo::from)
    }

    /// Asks for the id of the history of `stream`, as [`Client::stream_history`](ironbus_client::Client::stream_history) does it. As
    /// long as it stays the same, an offset of the stream always means the same message.
    ///
    /// # Errors
    /// As [`AsyncClient::stream_info`].
    pub async fn stream_history(&mut self, stream: &str) -> Result<Option<[u8; 16]>, ClientError> {
        let answer = self.ask_about(stream, true).await?;
        Ok(answer.history)
    }

    async fn ask_about(
        &mut self,
        stream: &str,
        wants_history: bool,
    ) -> Result<StreamInfoResponseBody, ClientError> {
        let mut body = Vec::new();
        let request = StreamInfoBody {
            stream_id: stream.as_bytes(),
            wants_history,
        };
        encode_stream_info(&request, &mut body).map_err(ClientError::Body)?;
        self.call(FrameType::StreamInfo, &body, |ty, body| match ty {
            FrameType::StreamInfo => decode_stream_info_response(body)
                .map_err(|_| ClientError::BadResponse("malformed stream-info response")),
            other => Err(ClientError::Unexpected(other)),
        })
        .await
    }

    /// Publishes a message to a NAMED stream by id (#588): the `PubTo` verb, the stream-addressed twin
    /// of [`AsyncClient::produce`]. The async port of [`ironbus_client::Client::publish_to`]. The publish
    /// body is the SAME [`PubBody`] the default-stream produce carries, prefixed with the target stream
    /// id, so the broker appends it to that named stream's own log and replies a `PubAck` with the
    /// assigned offset (ack-implies-durable per stream). An EMPTY `stream` targets the default stream
    /// (equivalent to [`AsyncClient::produce`]). The publish is at-least-once (server-ack, Level 1).
    /// Requires the stream-addressing capability (see [`AsyncClient::declare_stream`]).
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the publish (capability not negotiated, a
    /// malformed name, or a non-server-ack level), [`ClientError::Body`] on an over-large field,
    /// [`ClientError::BadResponse`] on a malformed ack, or a frame/connection error.
    pub async fn publish_to(
        &mut self,
        stream: &str,
        message: &PubBody<'_>,
    ) -> Result<u64, ClientError> {
        self.publish_to_with_priority(stream, 0, message).await
    }

    /// Does what [`AsyncClient::publish_to`] does, and also says whether the broker had the message already. The async port
    /// of [`ironbus_client::Client::publish_to_dedup`].
    ///
    /// # Errors
    /// As [`AsyncClient::publish_to`] and [`AsyncClient::produce_dedup`].
    pub async fn publish_to_dedup(
        &mut self,
        stream: &str,
        message: &PubBody<'_>,
    ) -> Result<ProduceAck, ClientError> {
        self.call_publish_to(stream, 0, message).await
    }

    /// PUBLISH `message` to a PRIORITY-MODE stream at priority `priority` (#553): the async port of
    /// [`ironbus_client::Client::publish_to_with_priority`]. The broker routes the record to the lane of
    /// this priority (higher delivered first; over-max saturates to the top lane). `priority = 0` is
    /// exactly [`AsyncClient::publish_to`]. At-least-once (server-ack, Level 1).
    ///
    /// # Errors
    /// As [`AsyncClient::publish_to`].
    pub async fn publish_to_with_priority(
        &mut self,
        stream: &str,
        priority: u8,
        message: &PubBody<'_>,
    ) -> Result<u64, ClientError> {
        self.call_publish_to(stream, priority, message)
            .await
            .map(|ack| ack.offset)
    }

    async fn call_publish_to(
        &mut self,
        stream: &str,
        priority: u8,
        message: &PubBody<'_>,
    ) -> Result<ProduceAck, ClientError> {
        let mut body = Vec::new();
        let verb = publish::request(Destination::Priority(stream, priority), message, &mut body)?;
        self.call_produce(verb, &body).await
    }

    /// Subscribes this connection's consume path to a NAMED stream's work-group (#588): the `SubTo`
    /// verb, the stream-addressed twin of [`AsyncClient::subscribe`]. The async port of
    /// [`ironbus_client::Client::subscribe_to`]. Subsequent [`AsyncClient::fetch`] and
    /// [`AsyncClient::ack`] consume from and commit to THAT stream's own competing work-group
    /// (independent per stream). The stream must already exist (declare or publish to it first); an EMPTY
    /// `stream` targets the default stream (equivalent to [`AsyncClient::subscribe`]). Requires the
    /// stream-addressing capability (see [`AsyncClient::declare_stream`]).
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the subscription (capability not negotiated,
    /// an unknown stream, or a malformed name), [`ClientError::Body`] on an over-large field, or a
    /// frame/connection error.
    pub async fn subscribe_to(&mut self, stream: &str, group: &str) -> Result<(), ClientError> {
        self.subscribe_with(stream, group, &SubscribeOptions::default())
            .await
    }

    /// Reads one partition of `stream` from now on, as a member of `group` (#693). The first partition has the number 0, and
    /// [`AsyncClient::stream_info`] says how many there are.
    ///
    /// The group has a position in each partition. A connection reads one of them at a time, so whoever wants to read all of
    /// them needs a connection for each. The broker does not share them out: the consumers have to agree on who reads which. If
    /// two of a group read the same one, each message goes to one of the two.
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, for example because there is no such stream or partition, or another
    /// error if the connection fails.
    pub async fn subscribe_to_partition(
        &mut self,
        stream: &str,
        partition: u32,
        group: &str,
    ) -> Result<(), ClientError> {
        let options = SubscribeOptions {
            partition: Some(partition),
            ..SubscribeOptions::default()
        };
        self.subscribe_with(stream, group, &options).await
    }

    async fn send_sub_to(&mut self, to: &SubToBody<'_>) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_sub_to(to, &mut body).map_err(ClientError::Body)?;
        self.call_ok(FrameType::SubTo, &body).await
    }

    /// Reads `stream` from now on as a member of `group`, as `options` say. As [`ironbus_client::Client::subscribe_with`].
    ///
    /// # Errors
    /// [`ClientError::CapabilityNotNegotiated`] if the broker is too old for one of the options, [`ClientError::Server`] if it
    /// refuses the subscription, for example because there is no such stream, or another error if the connection fails.
    pub async fn subscribe_with(
        &mut self,
        stream: &str,
        group: &str,
        options: &SubscribeOptions,
    ) -> Result<(), ClientError> {
        options.check(self.ephemeral_groups_enabled, self.knows_only_new)?;
        self.send_sub_to(&options.to(stream, group)).await
    }

    /// Subscribes this connection's consume path to an EPHEMERAL work-group (#771, V2-M1), the
    /// async port of the sync client's `subscribe_ephemeral` (see there for the full contract): a
    /// `SubTo` carrying the ephemeral subscribe flag binds a group with NO durable broker state,
    /// reaped in full when its last subscriber disconnects or unsubscribes: at-least-once within
    /// this subscription's lifetime only; a re-subscribe starts fresh at the earliest retained
    /// offset, or with the new messages if [`AsyncClient::subscribe_with`] asks for it. An EMPTY
    /// `stream` targets the default stream; a NAMED stream must already exist.
    /// Checked LOCALLY against the negotiated capability, because an old server would tolerate the
    /// flag byte and silently bind a DURABLE group.
    ///
    /// # Errors
    /// [`ClientError::CapabilityNotNegotiated`] when ephemeral groups were not negotiated,
    /// [`ClientError::Server`] on a typed broker reject (unknown stream, name/cap validation, a
    /// durability-mode conflict), [`ClientError::Body`] on an over-large field, or a
    /// frame/connection error.
    pub async fn subscribe_ephemeral(
        &mut self,
        stream: &str,
        group: &str,
    ) -> Result<(), ClientError> {
        let options = SubscribeOptions {
            ephemeral: true,
            ..SubscribeOptions::default()
        };
        self.subscribe_with(stream, group, &options).await
    }

    // ---- subjects (#585, #594) ----

    /// Says that the messages for the subjects that match `pattern` belong to `stream`. If the stream is not there yet, the
    /// broker makes it. In a pattern, `*` stands for one part of a subject, and `>` for one or more at the end. The async port of
    /// [`ironbus_client::Client::bind_subject`].
    ///
    /// On a broker with a login, this needs the scope `admin`.
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, or another error if the connection fails.
    pub async fn bind_subject(&mut self, stream: &str, pattern: &str) -> Result<(), ClientError> {
        self.change_binding(FrameType::BindSubject, stream, pattern)
            .await
    }

    /// Takes back [`AsyncClient::bind_subject`]: `pattern` no longer belongs to `stream`. Returns whether it did before. The
    /// stream stays, with its messages and its consumers. The async port of [`ironbus_client::Client::unbind_subject`].
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, also if it is older than this request, or another error if the
    /// connection fails.
    pub async fn unbind_subject(
        &mut self,
        stream: &str,
        pattern: &str,
    ) -> Result<bool, ClientError> {
        let answer = self.change_binding(FrameType::UnbindSubject, stream, pattern);
        match answer.await {
            Ok(()) => Ok(true),
            Err(ClientError::Server(e)) if e.code() == Some(ServerErrorCode::SubjectNotBound) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    async fn change_binding(
        &mut self,
        request: FrameType,
        stream: &str,
        pattern: &str,
    ) -> Result<(), ClientError> {
        let mut body = Vec::new();
        let binding = BindSubjectBody {
            stream_id: stream.as_bytes(),
            pattern: pattern.as_bytes(),
        };
        encode_bind_subject(&binding, &mut body).map_err(ClientError::Body)?;
        self.call_ok(request, &body).await
    }

    /// Publishes a message to the stream that `subject` belongs to ([`AsyncClient::bind_subject`]), and returns its offset there.
    /// If there is no such stream, or if there are several, the broker refuses the message. The async port of
    /// [`ironbus_client::Client::publish_subject`].
    ///
    /// # Errors
    /// As [`AsyncClient::publish_to`].
    pub async fn publish_subject(
        &mut self,
        subject: &str,
        message: &PubBody<'_>,
    ) -> Result<u64, ClientError> {
        let ack = self.publish_subject_dedup(subject, message).await?;
        Ok(ack.offset)
    }

    /// Does what [`AsyncClient::publish_subject`] does, and also says whether the broker had the message already. The async port
    /// of [`ironbus_client::Client::publish_subject_dedup`].
    ///
    /// # Errors
    /// As [`AsyncClient::publish_subject`] and [`AsyncClient::produce_dedup`].
    pub async fn publish_subject_dedup(
        &mut self,
        subject: &str,
        message: &PubBody<'_>,
    ) -> Result<ProduceAck, ClientError> {
        self.publish(Destination::Subject(subject), message).await
    }

    /// Reads the stream that `subject` belongs to from now on, as a member of `group`. It gets all messages of this stream, also
    /// those with other subjects. For some of them only, see [`AsyncClient::subscribe_subject_filtered`]. The async port of
    /// [`ironbus_client::Client::subscribe_subject`].
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, for example because the subject belongs to no stream or to several, or
    /// another error if the connection fails.
    pub async fn subscribe_subject(
        &mut self,
        subject: &str,
        group: &str,
    ) -> Result<(), ClientError> {
        self.subscribe_subject_with(subject, group, &SubjectOptions::default())
            .await
    }

    /// Reads only the messages with a subject that matches `pattern` from now on, as a member of `group`. All consumers of a group
    /// have the same pattern. The subjects must belong to one stream. The async port of
    /// [`ironbus_client::Client::subscribe_subject_filtered`].
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, for example because no stream or several streams have these subjects, or
    /// another error if the connection fails.
    pub async fn subscribe_subject_filtered(
        &mut self,
        pattern: &str,
        group: &str,
    ) -> Result<(), ClientError> {
        let options = SubjectOptions {
            filtered: true,
            ..SubjectOptions::default()
        };
        self.subscribe_subject_with(pattern, group, &options).await
    }

    /// Reads the messages of a subject from now on as a member of `group`, as `options` say. As
    /// [`ironbus_client::Client::subscribe_subject_with`].
    ///
    /// # Errors
    /// As [`AsyncClient::subscribe_subject`] and [`AsyncClient::subscribe_subject_filtered`], and
    /// [`ClientError::CapabilityNotNegotiated`] if the broker is too old for one of the options.
    pub async fn subscribe_subject_with(
        &mut self,
        subject: &str,
        group: &str,
        options: &SubjectOptions,
    ) -> Result<(), ClientError> {
        let body = options.request(subject, group, self.knows_only_new)?;
        self.call_ok(FrameType::SubSubject, &body).await
    }

    // ---- request/reply over subjects (#764) ----

    /// Sends `payload` as a request to `subject`, and returns the first reply. Somebody answers it who has registered for
    /// this subject ([`AsyncClient::register_responder`]). The async port of [`ironbus_client::Client::request`].
    ///
    /// After `timeout`, the request expires, so a responder that is only there later does not work on it any more.
    ///
    /// Until the reply comes, this connection is subscribed to it. So it cannot have a subscription of its own: use
    /// another connection for that. Without one, a client can read the default stream. Then it confirms its messages first,
    /// because it cannot do that after the request any more.
    ///
    /// On a broker with a login, this needs the scopes `publish` and `subscribe`.
    ///
    /// # Errors
    /// - [`ClientError::NoResponders`] at once if nobody has ever registered for `subject`,
    /// - [`ClientError::RequestTimeout`] if there is no reply in time. The client can still be used then,
    /// - [`ClientError::Decompress`] if this client cannot decompress the reply,
    /// - [`ClientError::WrongSubscription`] if the client is subscribed to something,
    /// - [`ClientError::CapabilityNotNegotiated`] if the broker is too old for this,
    /// - [`ClientError::Server`] if the broker refuses it, or another error if the connection fails.
    pub async fn request(
        &mut self,
        subject: &str,
        payload: &[u8],
        timeout: Duration,
    ) -> Result<Reply, ClientError> {
        let mut replies = self.request_many(subject, payload, 1, timeout).await?;
        replies.pop().ok_or(ClientError::RequestTimeout)
    }

    /// The same as [`AsyncClient::request`], but this waits for `expected` replies. Each group of responders sends one. After
    /// `timeout`, it returns the replies that have come by then, also if there are none.
    ///
    /// # Errors
    /// See [`AsyncClient::request`]. A timeout is no error here. A reply that this client cannot decompress is left out, unless
    /// there is no other one.
    pub async fn request_many(
        &mut self,
        subject: &str,
        payload: &[u8],
        expected: usize,
        timeout: Duration,
    ) -> Result<Vec<Reply>, ClientError> {
        if self.is_subscribed {
            return Err(ClientError::WrongSubscription(
                "a request needs a connection that is not subscribed to anything",
            ));
        }
        let mut request = Request::new(expected.max(1), timeout);
        self.subscribe_to_replies(&request).await?;
        let answer = self.send_request(subject, payload, &mut request).await;
        // The group ends with this. If it fails, the client is closed, and its next call says so.
        let _ = self.unsubscribe().await;
        answer?;
        request.end()
    }

    async fn subscribe_to_replies(&mut self, request: &Request) -> Result<(), ClientError> {
        let (inbox, group) = (request.inbox(), request.group());
        let answer = self.subscribe_subject_with(&inbox, &group, &rpc::REPLIES);
        let answer = answer.await;
        if !rpc::is_unbound(&answer) {
            return answer;
        }
        // This is the first request ever.
        self.bind_subject(request_reply::INBOX_STREAM, request_reply::INBOX_PATTERN)
            .await?;
        self.subscribe_subject_with(&inbox, &group, &rpc::REPLIES)
            .await
    }

    async fn send_request(
        &mut self,
        subject: &str,
        payload: &[u8],
        request: &mut Request,
    ) -> Result<(), ClientError> {
        let headers = request.headers();
        let message = rpc::message(&headers, payload);
        let sent = self.publish_subject(subject, &message).await.map(drop);
        if rpc::is_unbound(&sent) {
            return Err(ClientError::NoResponders);
        }
        sent?;
        while let Some(patience) = request.patience() {
            let asked = Instant::now();
            let answer = self.fetch_batch(rpc::REPLIES_AT_ONCE, 0, patience, false);
            let tokens = request.take(answer.await?);
            if tokens.is_empty() {
                self.pause_after(asked).await;
            } else if request.patience().is_some() {
                self.ack_many(&tokens).await?;
            }
        }
        Ok(())
    }

    /// Waits a moment if the broker has answered a request for messages from `asked` at once with nothing. This is a part of a longer
    /// call, so it closes the client if it is cancelled, like all other parts: the call could not end its subscription any more.
    async fn pause_after(&mut self, asked: Instant) {
        let pause = rpc::pause_after(asked);
        if !pause.is_zero() {
            self.owed = Owed::Reply;
            tokio::time::sleep(pause).await;
            self.owed = Owed::Nothing;
        }
    }

    /// Registers this connection as a responder for `subject`: it gets the requests that are sent from now on. It takes them
    /// with [`AsyncClient::next_request`], or answers them all with [`AsyncClient::serve_requests`]. The async port of
    /// [`ironbus_client::Client::register_responder`].
    ///
    /// The responders with the same `group` share the requests, so one of them answers each. Every other group gets all
    /// requests, too ([`AsyncClient::request_many`]). A responder that was away goes on with the requests that its group has
    /// missed and that have not expired yet.
    ///
    /// `subject` cannot have wildcards. If it does not belong to a stream yet, it gets one of its own. On a broker with a
    /// login, that needs the scope `admin`. Otherwise, a responder needs the scopes `subscribe` and `publish`. So an operator
    /// can bind the subjects of all responders to a stream beforehand, for example `rpc.>`.
    ///
    /// This takes the place of the connection's subscription.
    ///
    /// # Errors
    /// - [`ClientError::InvalidSubject`],
    /// - [`ClientError::CapabilityNotNegotiated`] if the broker is too old for this,
    /// - [`ClientError::Server`] if the broker refuses it, or another error if the connection fails.
    pub async fn register_responder(
        &mut self,
        subject: &str,
        group: &str,
    ) -> Result<(), ClientError> {
        Subject::parse_literal(subject).map_err(ClientError::InvalidSubject)?;
        let (stream, group) = (rpc::stream_for(subject), rpc::group_for(subject, group));
        let answer = self.subscribe_subject_with(subject, &group, &rpc::REQUESTS);
        let answer = answer.await;
        if !rpc::is_unbound(&answer) {
            return answer;
        }
        self.declare_stream(&stream).await?;
        // The group must be there before the first request can come. There is nothing to filter yet.
        let options = SubscribeOptions {
            only_new: true,
            ..SubscribeOptions::default()
        };
        self.subscribe_with(&stream, &group, &options).await?;
        self.bind_subject(&stream, subject).await
    }

    /// Takes back [`AsyncClient::register_responder`] when nobody answers `subject` any more. From then on, a request to it fails
    /// at once ([`ClientError::NoResponders`]) and does not have to wait for its timeout. If other connections still answer
    /// it, just use [`AsyncClient::unsubscribe`]: they would get no further requests. The async port of
    /// [`ironbus_client::Client::unregister_responder`].
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, or another error if the connection fails.
    pub async fn unregister_responder(&mut self, subject: &str) -> Result<(), ClientError> {
        self.unsubscribe().await?;
        let stream = rpc::stream_for(subject);
        self.unbind_subject(&stream, subject).await.map(drop)
    }

    /// Waits up to `wait` for a request to this responder ([`AsyncClient::register_responder`]). It answers with
    /// [`AsyncClient::reply`]. It has as long for that as for every message (`--visibility-timeout-ms`, 30 seconds by default).
    /// After that, another responder of its group gets the request, unless it says that it still works on it
    /// ([`AsyncClient::progress`]). The async port of [`ironbus_client::Client::next_request`].
    ///
    /// A message that is no request is confirmed and left out.
    ///
    /// # Errors
    /// - [`ClientError::WrongSubscription`] if the client is not subscribed to anything,
    /// - [`ClientError::Server`] if the broker refuses it, or another error if the connection fails.
    pub async fn next_request(
        &mut self,
        wait: Duration,
    ) -> Result<Option<RequestMessage>, ClientError> {
        if !self.is_subscribed {
            return Err(ClientError::WrongSubscription(
                "only a responder that has registered gets requests",
            ));
        }
        let deadline = deadline_after(wait);
        loop {
            let asked = Instant::now();
            let left = deadline.saturating_duration_since(asked);
            let answer = self.fetch_batch(1, 0, left, left.is_zero()).await?;
            if let Some(message) = answer.messages.into_iter().next() {
                let (offset, generation) = (message.offset, message.generation);
                if let Some(request) = RequestMessage::read(message) {
                    return Ok(Some(request));
                }
                self.ack_if_possible(offset, generation).await?;
            } else if left.is_zero() {
                return Ok(None);
            } else {
                self.pause_after(asked).await;
            }
        }
    }

    /// Answers `request` with `payload`, and confirms it, so that nobody else gets it. The async port of
    /// [`ironbus_client::Client::reply`].
    ///
    /// # Errors
    /// - [`ClientError::Server`] if the broker refuses the reply. If the requester has named a subject to which nobody can
    ///   send anything, the request is confirmed all the same. In all other cases, it comes again.
    /// - Another error if the connection fails.
    pub async fn reply(
        &mut self,
        request: &RequestMessage,
        payload: &[u8],
    ) -> Result<(), ClientError> {
        let headers = request_reply::encode_reply_headers(&request.correlation_id, b"");
        let reply = rpc::message(&headers, payload);
        let sent = self.publish_subject(&request.reply_to, &reply).await;
        let sent = sent.map(drop);
        if sent.is_ok() || rpc::is_undeliverable(&sent) {
            // If the broker refuses this, somebody else has the request already.
            self.ack_if_possible(request.offset, request.generation)
                .await?;
        }
        sent
    }

    /// Answers requests with what `handler` makes of their payloads, one after the other. Returns how many there were when
    /// it has answered `max`, or when no request has come for so long as `idle`.
    ///
    /// The replies that a requester can never get, because it has named a wrong subject for them, do not count. If this call is
    /// cancelled, the request that `handler` was working on comes again.
    ///
    /// ```no_run
    /// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// use ironbus_client_async::AsyncClient;
    /// use std::time::Duration;
    ///
    /// let mut client = AsyncClient::connect("127.0.0.1:7777").await?;
    /// client.register_responder("rpc.upper", "workers").await?;
    /// let upper = |payload: Vec<u8>| async move { payload.to_ascii_uppercase() };
    /// client.serve_requests(100, Duration::from_secs(60), upper).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// See [`AsyncClient::next_request`] and [`AsyncClient::reply`].
    pub async fn serve_requests<F>(
        &mut self,
        max: usize,
        idle: Duration,
        mut handler: impl FnMut(Vec<u8>) -> F,
    ) -> Result<usize, ClientError>
    where
        F: Future<Output = Vec<u8>>,
    {
        let mut served = 0;
        while served < max {
            let Some(mut request) = self.next_request(idle).await? else {
                break;
            };
            let answer = handler(std::mem::take(&mut request.payload)).await;
            let sent = self.reply(&request, &answer).await;
            if rpc::is_undeliverable(&sent) {
                continue;
            }
            sent?;
            served += 1;
        }
        Ok(served)
    }

    /// Acks a delivery whose ack may be refused without harm (it is only redelivered), but still reports
    /// an error that closed the client.
    async fn ack_if_possible(&mut self, offset: u64, generation: u64) -> Result<(), ClientError> {
        match self.ack(offset, generation).await {
            Err(e) if self.is_closed() => Err(e),
            _ => Ok(()),
        }
    }

    // ---- durable Tier-S streaming consume (#544 / #550) ----

    /// Writes ONE `StreamFetch` request (Tier-S) WITHOUT reading its response: the low-level write half
    /// of [`AsyncClient::stream_fetch`], pulled out so an [`AsyncStreamingConsumer`] can PIPELINE the
    /// next window's request ahead of processing the current batch (the bounded read-ahead). The matching
    /// response is drained by [`AsyncClient::read_stream_fetch_response`]. The async port of the sync
    /// client's `send_stream_fetch`.
    ///
    /// Returns the client-side `limit` (the frame cap the matching read must honor): `max_records`
    /// capped at the negotiated per-consumer credit (#292) when the server advertised one, exactly as
    /// the per-record and batch-pull fetches cap.
    async fn send_stream_fetch(
        &mut self,
        mut fetch: StreamFetchBody,
    ) -> Result<usize, ClientError> {
        fetch.max_records = self.within_credit(fetch.max_records);
        let mut body = Vec::new();
        encode_stream_fetch(&fetch, &mut body);
        self.send(FrameType::StreamFetch, &body).await?;
        Ok(usize::try_from(fetch.max_records).unwrap_or(usize::MAX))
    }

    /// Sends this streaming fetch and reads the answer.
    async fn stream_fetch_with(&mut self, fetch: StreamFetchBody) -> Result<Fetch, ClientError> {
        let limit = self.send_stream_fetch(fetch).await?;
        self.read_stream_fetch_response(limit).await
    }

    /// Reads the response to a previously-sent `StreamFetch` (the read half of
    /// [`AsyncClient::stream_fetch`]). The Tier-S delivery response is byte-for-byte a
    /// [`AsyncClient::fetch`] response past the request frame — a run of `Deliver` (or one raw-framed
    /// `DeliverBatch`) frames plus any advisories, terminated by exactly one `FlowEnd` — so it shares
    /// [`AsyncClient::read_fetch_response`] verbatim (including the transparent deliver-path
    /// decompression). The async port of the sync client's `read_stream_fetch_response`.
    async fn read_stream_fetch_response(&mut self, limit: usize) -> Result<Fetch, ClientError> {
        // From here on, a read-ahead's response can be interrupted like any other reply.
        self.owed = Owed::Reply;
        self.read_fetch_response(limit).await?.up_to_unreadable()
    }

    /// STREAMING (Tier-S, #544 / #550) consumer-managed-offset fetch: serves a CONTIGUOUS batch of
    /// records `[start_offset, ...)` off the durable prefix, bounded by `max_records` and `max_bytes`,
    /// with NO lease, NO generation fence, and NO per-record cursor write. The async port of
    /// [`ironbus_client::Client::stream_fetch`]. The consumer NAMES its own `start_offset` (normally its
    /// last committed offset) and advances durability separately via a PERIODIC
    /// [`AsyncClient::stream_commit`] — the Kafka / NATS-pull contract.
    ///
    /// AT-LEAST-ONCE holds BY CONSTRUCTION: because the consumer drives the offset, a crash or reconnect
    /// simply re-fetches from its last committed offset and the uncommitted span redelivers. The returned
    /// messages carry `generation = 0` (there is no fence on this path) and MUST be settled by offset via
    /// [`AsyncClient::stream_commit`], never by [`AsyncClient::ack`].
    ///
    /// The connection MUST be subscribed to a streaming group: [`AsyncClient::streaming_consumer`] does that, and so does
    /// [`AsyncClient::subscribe`] with a [`ClientConfig::default_consume_tier`] of [`ConsumeTier::Streaming`]. Otherwise the
    /// server rejects the verb with a [`ClientError::Server`]. The ergonomic batched-default loop is
    /// [`AsyncClient::streaming_consumer`]; reach for this raw method only for precise, hand-driven control.
    ///
    /// If the messages at `start_offset` have been deleted or are damaged, the answer begins with a notice about them
    /// ([`Fetch::gaps`] or [`Fetch::truncations`]).
    ///
    /// - `start_offset`: the inclusive offset to begin the contiguous read at. The server refuses one after the end of the
    ///   stream.
    /// - `max_records`: the most records to return, capped at the negotiated per-consumer credit (#292)
    ///   when the server advertised one.
    /// - `max_bytes`: the byte budget (`0` = unbounded by bytes; the record count and the durable prefix
    ///   still bind). The server applies the floor-of-one.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error (e.g. the group is not streaming, or the
    /// connection did not negotiate Tier-S), or a server that streams more frames than the cap.
    pub async fn stream_fetch(
        &mut self,
        start_offset: u64,
        max_records: u32,
        max_bytes: u64,
    ) -> Result<Fetch, ClientError> {
        self.stream_fetch_with(StreamFetchBody {
            start_offset,
            max_records,
            max_bytes,
            ..StreamFetchBody::default()
        })
        .await
    }

    /// STREAMING (Tier-S) SEEK-BY-TIME fetch (#772): the async wall-clock twin of
    /// [`AsyncClient::stream_fetch`]. Delivery begins at the FIRST record whose producer timestamp is
    /// at or after `start_time_ms` (milliseconds since the Unix epoch), resolved off the broker's
    /// sparse per-segment `.tindex`, and is OPTIONALLY bounded above by `end_time_ms` (exclusive) for
    /// a `[start, end)` time-window replay — NATS `JetStream` `DeliverByStartTime` / Kafka
    /// `offsetsForTimes` parity. Offset-authoritative and exact versus a full scan even for
    /// non-monotonic producer timestamps; an old `start_time_ms` clamps to the earliest retained
    /// offset, a future one starts at the tail. Settle by offset via [`AsyncClient::stream_commit`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error (the group is not streaming, or the
    /// connection did not negotiate Tier-S), or a server that streams more frames than the cap.
    pub async fn stream_fetch_by_time(
        &mut self,
        start_time_ms: u64,
        end_time_ms: Option<u64>,
        max_records: u32,
        max_bytes: u64,
    ) -> Result<Fetch, ClientError> {
        self.stream_fetch_with(StreamFetchBody {
            max_records,
            max_bytes,
            start_time_ms: Some(start_time_ms),
            end_time_ms,
            ..StreamFetchBody::default()
        })
        .await
    }

    /// STREAMING (Tier-S, #544 / #550) periodic CUMULATIVE COMMIT: advances the streaming group's
    /// committed cursor up to the EXCLUSIVE offset `up_to`. The async port of
    /// [`ironbus_client::Client::stream_commit`]. This is the durability point of the
    /// consumer-managed-offset model: a [`AsyncClient::stream_fetch`] never advances the cursor, so
    /// retention is pinned only by this commit, and a crash redelivers everything fetched-but-not-yet-
    /// committed (the at-least-once window).
    ///
    /// Commit PERIODICALLY (once per N batches or T milliseconds), NOT per record. A re-commit at or
    /// below the current commit is an idempotent no-op success; the server HARD-REJECTS the verb on a
    /// group that is not streaming. An empty `group` selects the default group.
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the verb (the group is not a streaming
    /// consumer, or `up_to` is outside the retained window), or a frame or connection error.
    pub async fn stream_commit(&mut self, group: &str, up_to: u64) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_stream_commit(
            &StreamCommitBody {
                up_to,
                group: group.as_bytes(),
            },
            &mut body,
        );
        self.call_ok(FrameType::StreamCommit, &body).await
    }

    /// Opens the ERGONOMIC batched-default streaming consumer (Tier-S, #550): the high-throughput
    /// companion to the raw [`AsyncClient::stream_fetch`] / [`AsyncClient::stream_commit`] pair, and the
    /// recommended way to durably consume a streaming group. The async port of
    /// [`ironbus_client::Client::streaming_consumer`]. The handle's [`AsyncStreamingConsumer::next_batch`]
    /// loop FETCHES A WINDOW at a time, commits the offset PERIODICALLY and cumulatively rather than per
    /// record, and PREFETCHES the next window while the caller processes the current batch — the Kafka /
    /// NATS-pull ergonomic default.
    ///
    /// The consumer reads `stream` (an empty name is the default one, and any other has to exist) in the group `group`, and
    /// goes on where that has got to with its commits. A new group begins with the first message. The connection is subscribed
    /// to the group from then on, also when the consumer is gone.
    ///
    /// # Errors
    /// As [`ironbus_client::Client::streaming_consumer`].
    pub async fn streaming_consumer<'a>(
        &'a mut self,
        stream: &str,
        group: &str,
    ) -> Result<AsyncStreamingConsumer<'a>, ClientError> {
        self.streaming_consumer_with(stream, group, &StreamConsumerConfig::default())
            .await
    }

    /// Opens the batched-default streaming consumer (Tier-S, #550) with an explicit
    /// [`StreamConsumerConfig`]: the window size, the periodic-commit cadence, the start, and
    /// whether read-ahead is on. The async port of [`ironbus_client::Client::streaming_consumer_with`].
    /// See [`AsyncClient::streaming_consumer`] for the default-config entry point and the full contract.
    ///
    /// # Errors
    /// As [`ironbus_client::Client::streaming_consumer_with`].
    pub async fn streaming_consumer_with<'a>(
        &'a mut self,
        stream: &str,
        group: &str,
        config: &StreamConsumerConfig,
    ) -> Result<AsyncStreamingConsumer<'a>, ClientError> {
        let options = config.start.options();
        options.check(self.ephemeral_groups_enabled, self.knows_only_new)?;
        config.check(self.streams_can_wait)?;
        self.send_sub_to(&SubToBody {
            streaming: true,
            ..options.to(stream, group)
        })
        .await?;
        let start = self.find_start(config.start).await?;
        Ok(AsyncStreamingConsumer {
            client: self,
            stream: stream.to_string(),
            group: group.to_string(),
            config: config.clone(),
            next_offset: start,
            committed: start,
            batches_since_commit: 0,
            prefetch: None,
            stashed: None,
        })
    }

    /// The offset that `start` means for the group that this connection streams.
    async fn find_start(&mut self, start: StreamStart) -> Result<u64, ClientError> {
        // A fetch without messages is enough to hear where it would start.
        let nothing = StreamFetchBody::default();
        let fetch = match start {
            StreamStart::Offset(offset) => return Ok(offset),
            StreamStart::GroupPosition | StreamStart::OnlyNew => StreamFetchBody {
                from_position: true,
                ..nothing
            },
            StreamStart::Time(time_ms) => StreamFetchBody {
                // 0 stands for no time there.
                start_time_ms: Some(time_ms.max(1)),
                ..nothing
            },
        };
        let answer = self.stream_fetch_with(fetch).await?;
        let start = answer.start_offset;
        start.ok_or(ClientError::CapabilityNotNegotiated(
            "a streaming consumer that leaves its start to the broker (#550)",
        ))
    }

    /// PREPAREs a transactional half-message on `stream` (a NAMED stream id; empty selects the default),
    /// returning a [`TxnId::random`] id for a later [`AsyncClient::commit`] /
    /// [`AsyncClient::rollback`]. The async port of [`ironbus_client::Client::prepare`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the prepare, [`ClientError::Body`] on an
    /// over-large field, or a frame/connection error.
    pub async fn prepare(
        &mut self,
        stream: &str,
        message: &PubBody<'_>,
    ) -> Result<TxnId, ClientError> {
        let txn = TxnId::random();
        self.prepare_with_id(&txn, stream, message).await?;
        Ok(txn)
    }

    /// Like [`AsyncClient::prepare`] but with a producer-SUPPLIED `txn` id. The async port of
    /// [`ironbus_client::Client::prepare_with_id`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the prepare, [`ClientError::Body`] on an
    /// over-large field, or a frame/connection error.
    pub async fn prepare_with_id(
        &mut self,
        txn: &TxnId,
        stream: &str,
        message: &PubBody<'_>,
    ) -> Result<(), ClientError> {
        // The half message is always at-least-once server-ack; clear the wire-only faf bit so a half
        // message is never a QoS-0 drop (it must be durably buffered to commit).
        let durable = PubBody {
            fire_and_forget: false,
            ..*message
        };
        let mut pub_body = Vec::new();
        encode_pub(&durable, &mut pub_body).map_err(ClientError::Body)?;
        let mut body = Vec::new();
        encode_txn_prepare(
            &TxnPrepareBody {
                txn_id: txn.as_bytes(),
                stream_id: stream.as_bytes(),
                pub_body: &pub_body,
            },
            &mut body,
        )
        .map_err(ClientError::Body)?;
        self.call_ok(FrameType::TxnPrepare, &body).await
    }

    /// COMMITs the prepared half message named by `txn`: the broker appends the buffered payload to the
    /// real target stream (it becomes VISIBLE) and returns the committed offset. IDEMPOTENT. The async
    /// port of [`ironbus_client::Client::commit`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] for an unknown / already-rolled-back txn, [`ClientError::Body`] on
    /// an over-large field, [`ClientError::BadResponse`] on a malformed reply, or a frame/connection error.
    pub async fn commit(&mut self, txn: &TxnId) -> Result<u64, ClientError> {
        let mut body = Vec::new();
        encode_txn_resolve(
            &TxnResolveBody {
                txn_id: txn.as_bytes(),
            },
            &mut body,
        )
        .map_err(ClientError::Body)?;
        let stored = self.call_produce(FrameType::TxnCommit, &body).await?;
        self.notices.forget_txn(txn.as_bytes());
        Ok(stored.offset)
    }

    /// ROLLs BACK the prepared half message named by `txn`: the broker discards the buffered payload (it
    /// is never appended, never delivered). IDEMPOTENT. The async port of
    /// [`ironbus_client::Client::rollback`].
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] for an unknown / already-committed txn, [`ClientError::Body`] on an
    /// over-large field, or a frame/connection error.
    pub async fn rollback(&mut self, txn: &TxnId) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_txn_resolve(
            &TxnResolveBody {
                txn_id: txn.as_bytes(),
            },
            &mut body,
        )
        .map_err(ClientError::Body)?;
        self.call_ok(FrameType::TxnRollback, &body).await?;
        self.notices.forget_txn(txn.as_bytes());
        Ok(())
    }

    /// Publishes `message` to `stream` if, and only if, `local_transaction` succeeds (#640), and returns its offset. An empty
    /// name stands for the default stream. The async port of [`ironbus_client::Client::transact`].
    ///
    /// First, the broker stores the message so that no consumer gets it. Then this runs `local_transaction`. If that
    /// returns `Ok`, the consumers get the message. Otherwise, it is thrown away.
    ///
    /// If the program ends or this call is cancelled after the broker has stored the message, the transaction stays open. The
    /// broker then asks a producer what has become of it ([`AsyncClient::register_transaction_listener`]), and throws the message
    /// away if nobody says so in time. So it is best to write down in the local transaction itself that `txn` was successful.
    ///
    /// ```no_run
    /// # async fn charge(_: &str) -> Result<(), String> { Ok(()) }
    /// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// use ironbus_client_async::{proto::PubBody, AsyncClient, TxnId};
    ///
    /// let mut client = AsyncClient::connect("127.0.0.1:7777").await?;
    /// let paid = PubBody {
    ///     flags: 0, timestamp_ms: 0, key: b"", headers: b"",
    ///     dedup: None, fire_and_forget: false, payload: b"order 4711 is paid",
    /// };
    /// let txn = TxnId::new(*b"order-4711");
    /// client.transact(&txn, "orders", &paid, async { charge("4711").await }).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// - [`ClientError::LocalTransaction`] with the error of `local_transaction`, after the message is thrown away,
    /// - [`ClientError::Server`] if the broker refuses something. If it refuses the message, `local_transaction` does not run,
    /// - another error if the connection fails.
    pub async fn transact<E: std::fmt::Display>(
        &mut self,
        txn: &TxnId,
        stream: &str,
        message: &PubBody<'_>,
        local_transaction: impl Future<Output = Result<(), E>>,
    ) -> Result<u64, ClientError> {
        self.prepare_with_id(txn, stream, message).await?;
        let reason = match local_transaction.await {
            Ok(()) => return self.commit(txn).await,
            Err(e) => e.to_string(),
        };
        self.rollback(txn).await?;
        Err(ClientError::LocalTransaction(reason))
    }

    /// Says to which `group` of producers this client belongs (#640). The transactions that it prepares after that belong to the
    /// group, too. If one of them stays open, the broker asks a producer of the group what became of it: call
    /// [`AsyncClient::run_transaction_listener`] to answer. The async port of
    /// [`ironbus_client::Client::register_transaction_listener`].
    ///
    /// The broker asks the first producer of the group that it hears from. So each of them must be able to answer for the
    /// transactions of all, for example because they have the same database. Otherwise, give each producer a group of its own,
    /// and use the same one again after a crash.
    ///
    /// # Errors
    /// [`ClientError::Server`] if the broker refuses it, for example because the group has no name, or another error if the
    /// connection fails.
    pub async fn register_transaction_listener(&mut self, group: &[u8]) -> Result<(), ClientError> {
        let mut body = Vec::new();
        encode_txn_listen(&TxnListenBody { group }, &mut body).map_err(ClientError::Body)?;
        self.call_ok(FrameType::TxnListen, &body).await
    }

    /// Answers the broker's questions about open transactions for up to `timeout` (#640), and returns how many it has answered.
    /// The client says before that to which group it belongs ([`AsyncClient::register_transaction_listener`]). The async port of
    /// [`ironbus_client::Client::run_transaction_listener`].
    ///
    /// `check_transaction` gets the id of a transaction, looks up what has become of it, for example in the database of the
    /// producer, and answers [`TxnDecision::Commit`] or [`TxnDecision::Rollback`]. If it answers [`TxnDecision::Unknown`], the
    /// broker asks again later. It gets one question after the other. With a `timeout` of zero, this looks once whether there are
    /// any.
    ///
    /// If this call is cancelled while `check_transaction` works, or in a pause because there are no questions, the client can
    /// still be used, and the questions that are not answered yet are there for the next call. Only if it is cancelled just when
    /// the broker is about to say something, that closes the client, as with all other calls.
    ///
    /// # Errors
    /// - [`ClientError::Server`] if the broker refuses an answer, for example because the transaction has ended the other way. The
    ///   questions after it are there for the next call.
    /// - Another error if the connection fails, or if the broker does not say within [`ClientConfig::read_timeout`] that it has
    ///   got an answer.
    ///
    /// If the broker does not answer when this asks whether there is a question, that is no error, but it closes the client
    /// ([`AsyncClient::is_closed`]), as in [`AsyncClient::produce_confirmed`].
    pub async fn run_transaction_listener<F>(
        &mut self,
        mut check_transaction: impl FnMut(TxnId) -> F,
        timeout: Duration,
    ) -> Result<usize, ClientError>
    where
        F: Future<Output = TxnDecision>,
    {
        let mut polls = Polls::until(deadline_after(timeout));
        let mut answered = 0;
        while let Some(pause) = polls.next_pause() {
            sleep(pause).await;
            self.collect_notices(polls.deadline).await?;
            if self.is_closed() {
                break;
            }
            let count = self.answer_txn_checks(&mut check_transaction).await?;
            if count > 0 {
                answered += count;
                polls.go_on();
            }
        }
        Ok(answered)
    }

    /// Answers all questions about transactions that are here, and returns how many there were. The answers go out together, but
    /// none waits long for the next one.
    async fn answer_txn_checks<F>(
        &mut self,
        check_transaction: &mut impl FnMut(TxnId) -> F,
    ) -> Result<usize, ClientError>
    where
        F: Future<Output = TxnDecision>,
    {
        let questions = self.notices.txn_checks();
        let (mut answers, mut since) = (Vec::new(), Instant::now());
        for txn in &questions {
            let mut decision = pin!(check_transaction(txn.clone()));
            let rest = TXN_ANSWER_DELAY.saturating_sub(since.elapsed());
            let in_time = tokio::time::timeout(rest, decision.as_mut()).await;
            let decision = if let Ok(decision) = in_time {
                decision
            } else {
                self.send_txn_answers(&mut answers).await?;
                let decision = decision.await;
                since = Instant::now();
                decision
            };
            answers.push((txn, decision));
        }
        self.send_txn_answers(&mut answers).await?;
        Ok(questions.len())
    }

    /// Sends answers to questions about transactions. A question is only forgotten when the broker has its answer, so none gets
    /// lost if the listener is cancelled.
    async fn send_txn_answers(
        &mut self,
        answers: &mut Vec<(&TxnId, TxnDecision)>,
    ) -> Result<(), ClientError> {
        if answers.is_empty() {
            return Ok(());
        }
        let mut wire = Vec::new();
        for (txn, decision) in answers.iter() {
            answer_txn_check(txn.as_bytes(), *decision, &mut wire)?;
        }
        let mut refusal = None;
        let on_reply = |ty, body: &[u8]| match ty {
            FrameType::Ok => Ok(()),
            FrameType::Err => {
                refusal.get_or_insert_with(|| ServerError::from_wire(body));
                Ok(())
            }
            other => Err(ClientError::Unexpected(other)),
        };
        self.exchange(&wire, answers.len(), on_reply).await?;
        for (txn, _) in answers.drain(..) {
            self.notices.forget_txn(txn.as_bytes());
        }
        refusal.map_or(Ok(()), |refusal| Err(ClientError::Server(refusal)))
    }

    /// Opens a COALESCING fire-and-forget producer over this client: a handle that BUFFERS `Pub` frames
    /// and flushes them with one `write_all` once the buffer reaches [`FAF_FLUSH_BYTES`] (32 KiB) — the
    /// async twin of the sync client's coalesced fire-and-forget write path. No reply is ever read (the
    /// QoS-0 contract), so this amortizes the per-publish syscall across a buffer's worth of records. The
    /// caller MUST [`AsyncFireForgetProducer::flush`] (or drop, which cannot flush) at the end to push the
    /// buffered tail; an un-flushed tail is never written.
    pub fn fire_and_forget_producer(&mut self) -> AsyncFireForgetProducer<'_> {
        AsyncFireForgetProducer {
            client: self,
            wire: Vec::with_capacity(FAF_FLUSH_BYTES),
        }
    }

    /// Opens a producer that sends [`DEFAULT_PIPELINE_WINDOW`] messages at once (#508), so that they share one sync of the broker's
    /// disk. See [`AsyncPipelinedProducer`]. The async port of [`ironbus_client::Client::pipelined_producer`].
    pub fn pipelined_producer(&mut self) -> AsyncPipelinedProducer<'_> {
        self.pipelined_producer_with_window(DEFAULT_PIPELINE_WINDOW)
    }

    /// [`AsyncClient::pipelined_producer`] with another number of messages. 0 counts as 1: then it sends each message at once.
    pub fn pipelined_producer_with_window(&mut self, window: usize) -> AsyncPipelinedProducer<'_> {
        AsyncPipelinedProducer {
            client: self,
            window: window.max(1),
            buffer: publish::Buffer::default(),
        }
    }

    /// Claims the connection for one request. Every request does this before its first byte is sent, and
    /// the claim is released (`owed = Owed::Nothing`) only once its whole reply has been read and
    /// understood. So a request that stops anywhere in between keeps the claim, and the next one is
    /// refused here instead of reading a reply that is not its own. A dropped future needs no handling of
    /// its own: it never reaches the release. The async port of the sync client's `begin_request`.
    async fn begin_request(&mut self) -> Result<(), ClientError> {
        if let Owed::ReadAhead(limit) = self.owed {
            // A streaming consumer was dropped with a read-ahead still in flight. Its records were never
            // handed out and nothing past them was committed, so discarding them loses nothing.
            if let Err(e) = self.read_stream_fetch_response(limit).await {
                if self.is_closed() {
                    return Err(e);
                }
            }
        }
        if self.is_closed() {
            return Err(ClientError::Closed);
        }
        self.owed = Owed::Reply;
        Ok(())
    }

    /// Sends one request and interprets its one-frame reply: the path every request/reply verb shares.
    /// `parse` handles the replies the verb expects, and the broker's `Err` reply is handled here. The
    /// claim is released only for a reply that made sense, a refusal included: a reply of the wrong type
    /// or shape means the two sides no longer agree on what is being answered, so it closes the client.
    /// The async port of the sync client's `call`.
    async fn call<T>(
        &mut self,
        request: FrameType,
        body: &[u8],
        parse: impl FnOnce(FrameType, &[u8]) -> Result<T, ClientError>,
    ) -> Result<T, ClientError> {
        self.send(request, body).await?;
        let (ty, body) = self.read_reply().await?;
        self.finish_call(ty, &body, parse)
    }

    /// The end of [`AsyncClient::call`], when the reply is there.
    fn finish_call<T>(
        &mut self,
        ty: FrameType,
        body: &[u8],
        parse: impl FnOnce(FrameType, &[u8]) -> Result<T, ClientError>,
    ) -> Result<T, ClientError> {
        let reply = match ty {
            FrameType::Err => Err(ClientError::Server(ServerError::from_wire(body))),
            _ => parse(ty, body),
        };
        if matches!(reply, Ok(_) | Err(ClientError::Server(_))) {
            self.owed = Owed::Nothing;
        }
        reply
    }

    /// [`AsyncClient::call`] for a verb whose reply is a body-less `Ok`.
    async fn call_ok(&mut self, request: FrameType, body: &[u8]) -> Result<(), ClientError> {
        self.call(request, body, |ty, _| match ty {
            FrameType::Ok => Ok(()),
            other => Err(ClientError::Unexpected(other)),
        })
        .await?;
        // If the broker refuses a subscription, the one before stays.
        match request {
            FrameType::Sub | FrameType::SubTo | FrameType::SubSubject => self.is_subscribed = true,
            FrameType::Unsub => self.is_subscribed = false,
            _ => {}
        }
        Ok(())
    }

    /// [`AsyncClient::call`] for a verb that publishes something.
    ///
    /// If this node of a cluster is not the leader, nothing was stored. The connection stays usable.
    async fn call_produce(
        &mut self,
        request: FrameType,
        body: &[u8],
    ) -> Result<ProduceAck, ClientError> {
        let outcome = |ty, body: &[u8]| publish::outcome(ty, body)?;
        self.call(request, body, outcome).await
    }

    /// [`AsyncClient::call`] for a settlement (ack / nack / term / progress), whose reply is an
    /// `AckStatus` (#179) carrying exactly one status byte. `status` interprets it, or returns `None` for
    /// a value the verb does not know.
    async fn call_settle<T>(
        &mut self,
        settlement: &AckBody,
        malformed: &'static str,
        status: impl FnOnce(u8) -> Option<T>,
    ) -> Result<T, ClientError> {
        let mut body = Vec::new();
        encode_ack(settlement, &mut body);
        self.call(FrameType::Ack, &body, |ty, body| match (ty, body) {
            (FrameType::AckStatus, &[byte]) => {
                status(byte).ok_or(ClientError::BadResponse(malformed))
            }
            (FrameType::AckStatus, _) => Err(ClientError::BadResponse(malformed)),
            (other, _) => Err(ClientError::Unexpected(other)),
        })
        .await
    }

    /// Writes one request frame. The caller reads the reply and releases the claim. The async port of the
    /// sync client's `send`.
    async fn send(&mut self, frame_type: FrameType, body: &[u8]) -> Result<(), ClientError> {
        let mut frame = Vec::new();
        encode_frame(frame_type, body, &mut frame).map_err(ClientError::Frame)?;
        self.begin_request().await?;
        self.patience.write_out(&mut self.stream, &frame).await?;
        Ok(())
    }

    /// Sends `wire`, a run of whole requests, and hands each of their `replies` to `on_reply`, in order.
    ///
    /// The broker answers while it reads, and once its unread replies fill the socket buffers it stops
    /// reading. A client that sent everything before it read the first reply would then wait for the
    /// broker, which waits for the client. So this sends and reads at the same time.
    async fn exchange(
        &mut self,
        wire: &[u8],
        replies: usize,
        mut on_reply: impl FnMut(FrameType, &[u8]) -> Result<(), ClientError>,
    ) -> Result<(), ClientError> {
        self.begin_request().await?;
        let (mut reader, mut writer) = tokio::io::split(&mut self.stream);
        let (buf, notices, patience) = (&mut self.buf, &mut self.notices, &self.patience);
        let send = async { Ok(patience.write_out(&mut writer, wire).await?) };
        let receive = async {
            for _ in 0..replies {
                let (ty, body) = read_reply_from(&mut reader, buf, notices, patience).await?;
                on_reply(ty, &body)?;
            }
            Ok::<(), ClientError>(())
        };
        tokio::try_join!(send, receive)?;
        self.owed = Owed::Nothing;
        Ok(())
    }

    /// Reads the next reply, setting [`Notices`] aside, and buffers leftover bytes for the next
    /// call. The async port of the sync client's `read_reply`.
    async fn read_reply(&mut self) -> Result<(FrameType, Vec<u8>), ClientError> {
        let (buf, notices) = (&mut self.buf, &mut self.notices);
        read_reply_from(&mut self.stream, buf, notices, &self.patience).await
    }

    /// Buffers bytes from the socket until at least one complete frame sits at the front of
    /// `self.buf`, WITHOUT consuming it. The borrowing counterpart to [`read_frame_from`]
    /// (#818): the delivery fan-in ([`AsyncClient::read_fetch_response`]) decodes each
    /// `Deliver` / `DeliverBatch` body directly out of `self.buf` and copies each surviving payload
    /// exactly once into its `Message`, then drains — avoiding the throwaway owned `Vec` (a heap alloc
    /// plus a full-body memcpy, a whole-batch copy for `DeliverBatch`) that `read_frame_from` materializes
    /// per frame. The decoded `Message`s handed to the caller are byte-for-byte identical either way.
    /// The async port of the sync client's `fill_frame`, with the read awaited.
    ///
    /// On return, `decode_frame(&self.buf)` is guaranteed to yield [`FrameDecode::Frame`].
    async fn fill_frame(&mut self) -> Result<(), ClientError> {
        // See `read_frame_from`: `self.buf` grows ONLY via a synchronous `extend_from_slice` after
        // the read future resolves, so dropping this future mid-read (a timeout) leaves `self.buf`
        // holding exactly its valid bytes — the next read decodes clean, no zero pollution.
        let mut scratch: Vec<u8> = Vec::new();
        loop {
            let needed = match decode_frame(&self.buf).map_err(ClientError::Frame)? {
                FrameDecode::Frame { .. } => return Ok(()),
                FrameDecode::Incomplete { needed } => needed,
            };
            let read_size = frame_read_size(needed, self.buf.len());
            if scratch.len() < read_size {
                scratch.resize(read_size, 0);
            }
            let into = &mut scratch[..read_size];
            let n = self.patience.read(&mut self.stream, into).await?;
            if n == 0 {
                return Err(ClientError::Closed);
            }
            self.buf.extend_from_slice(&scratch[..n]);
        }
    }
}

/// Decodes a `Truncated` advisory body into the public [`Truncation`]. A tiny local helper so the
/// fetch loop reads the same as the sync client's (whose `decode_truncated` returns the proto body it
/// then maps field-for-field).
fn decode_truncated(body: &[u8]) -> Result<Truncation, ClientError> {
    let t = ironbus_proto::message::decode_truncated(body).map_err(ClientError::Body)?;
    Ok(Truncation {
        earliest_retained: t.earliest_retained,
        skipped: t.skipped,
    })
}

/// A producer that sends many messages at once ([`AsyncClient::pipelined_producer`], #508). The async port of
/// [`ironbus_client::PipelinedProducer`].
///
/// [`AsyncClient::produce`] waits until its message is safe on the broker's disk, so a single producer stores one message with each
/// sync of the disk. But one sync can store many messages, if they are there at the same time. So this producer holds messages
/// back until there are as many as its window has room for. Then it sends them all and waits for the answers.
///
/// So a message is not safe yet when [`AsyncPipelinedProducer::produce`] returns. It is after the next
/// [`AsyncPipelinedProducer::flush`], or after the [`AsyncPipelinedProducer::finish`] at the end. Messages that are still held back
/// when the producer is dropped are never sent.
///
/// ```no_run
/// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
/// use ironbus_client_async::{proto::PubBody, AsyncClient};
///
/// let mut client = AsyncClient::connect("127.0.0.1:7777").await?;
/// let mut producer = client.pipelined_producer();
/// for number in 0..1000 {
///     let payload = format!("message {number}");
///     let message = PubBody {
///         flags: 0, timestamp_ms: 0, key: b"", headers: b"",
///         dedup: None, fire_and_forget: false, payload: payload.as_bytes(),
///     };
///     producer.produce(&message).await?;
/// }
/// producer.finish().await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
/// If the broker refuses messages, the call that has sent them returns the first refusal ([`ClientError::Server`]). The others are
/// stored, and the producer can go on. Any other error closes the client, and so does a call that is cancelled while it waits for
/// the broker. Some of the messages may be stored then.
#[derive(Debug)]
pub struct AsyncPipelinedProducer<'a> {
    client: &'a mut AsyncClient,
    window: usize,
    buffer: publish::Buffer,
}

impl AsyncPipelinedProducer<'_> {
    /// How many messages it sends at once.
    #[must_use]
    pub fn window(&self) -> usize {
        self.window
    }

    /// How many messages it holds back at the moment.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.buffer.count
    }

    /// Takes one more message for the default stream. If that fills the window, this sends all of them and returns what
    /// [`AsyncPipelinedProducer::flush`] says about them. Otherwise, the result is empty.
    ///
    /// # Errors
    /// [`ClientError::Body`] or [`ClientError::Frame`] if the message is too large. The others are still held back then. And the
    /// errors of [`AsyncPipelinedProducer::flush`].
    pub async fn produce(&mut self, message: &PubBody<'_>) -> Result<FlushSummary, ClientError> {
        self.buffer.add(message)?;
        if self.buffer.count < self.window {
            return Ok(FlushSummary::default());
        }
        self.flush().await
    }

    /// Sends all messages that it holds back, and waits until they are safe on the broker's disk. If there are none, it does
    /// nothing.
    ///
    /// # Errors
    /// See [`AsyncPipelinedProducer`].
    pub async fn flush(&mut self) -> Result<FlushSummary, ClientError> {
        let mut answers = publish::Answers::default();
        if self.buffer.count > 0 {
            let on_reply = |ty, body: &[u8]| answers.add(ty, body);
            self.client
                .exchange(&self.buffer.wire, self.buffer.count, on_reply)
                .await?;
            self.buffer.clear();
        }
        answers.finish()
    }

    /// The last [`AsyncPipelinedProducer::flush`]. After it, the client can be used for other things again.
    ///
    /// # Errors
    /// See [`AsyncPipelinedProducer`].
    pub async fn finish(mut self) -> Result<FlushSummary, ClientError> {
        self.flush().await
    }
}

/// A COALESCING fire-and-forget producer (QoS-0) over an [`AsyncClient`]: it buffers `Pub` frames and
/// flushes them with one `write_all` once the buffer reaches [`FAF_FLUSH_BYTES`], never reading a reply.
/// The async twin of the sync client's coalesced fire-and-forget write path. Borrows the client
/// exclusively for its lifetime (one in-flight write path at a time, the FIFO contract).
#[derive(Debug)]
pub struct AsyncFireForgetProducer<'a> {
    client: &'a mut AsyncClient,
    /// The coalescing buffer of encoded `Pub` frames, flushed once it crosses [`FAF_FLUSH_BYTES`].
    wire: Vec<u8>,
}

impl AsyncFireForgetProducer<'_> {
    /// Buffers one fire-and-forget produce, flushing the buffer to the socket with one `write_all` if it
    /// crosses [`FAF_FLUSH_BYTES`] (32 KiB). No reply is read (QoS-0). The broker may drop the publish
    /// under load and the producer accepts loss by contract.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error (during a triggered flush) or an over-large field.
    pub async fn produce(&mut self, message: &PubBody<'_>) -> Result<(), ClientError> {
        let faf = PubBody {
            fire_and_forget: true,
            ..*message
        };
        let mut body = Vec::new();
        encode_pub(&faf, &mut body).map_err(ClientError::Body)?;
        encode_frame(FrameType::Pub, &body, &mut self.wire).map_err(ClientError::Frame)?;
        if self.wire.len() >= FAF_FLUSH_BYTES {
            self.flush().await?;
        }
        Ok(())
    }

    /// Flushes the buffered `Pub` frames to the socket with one `write_all`. A no-op when the buffer is
    /// empty. The caller MUST call this at the end to push the buffered tail (a dropped producer cannot
    /// flush, since flushing is async).
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error.
    pub async fn flush(&mut self) -> Result<(), ClientError> {
        if self.wire.is_empty() {
            return Ok(());
        }
        let client = &mut *self.client;
        client.begin_request().await?;
        let sent = client.patience.write_out(&mut client.stream, &self.wire);
        sent.await?;
        // No reply is owed for a fire-and-forget publish.
        client.owed = Owed::Nothing;
        self.wire.clear();
        Ok(())
    }
}

/// The ERGONOMIC batched-default streaming consumer (Tier-S, #550), opened by
/// [`AsyncClient::streaming_consumer`] / [`AsyncClient::streaming_consumer_with`]: the async twin of the
/// sync client's [`ironbus_client::StreamConsumerConfig`]-driven `StreamingConsumer`. Per
/// [`AsyncStreamingConsumer::next_batch`] it fetches a WINDOW (one [`AsyncClient::stream_fetch`]),
/// commits the cumulative offset PERIODICALLY ([`AsyncClient::stream_commit`]) rather than per record,
/// and (by default) PREFETCHES the next window while the caller processes the current one.
///
/// # Bounded read-ahead
///
/// When [`StreamConsumerConfig::read_ahead`] is on (the default), the handle pipelines the NEXT window's
/// `StreamFetch` the instant it has read the current batch off the wire, so at most ONE window is
/// outstanding ahead of the caller, bounded by the same `max_records` / `max_bytes` budget — the
/// outstanding memory is at most two windows and never an unbounded buffer.
///
/// # At-least-once preserved
///
/// The periodic commit covers only windows the caller is DONE with: calling
/// [`AsyncStreamingConsumer::next_batch`] says that every window returned before has been processed. The
/// one in hand and a prefetched one are never committed. A crash redelivers every uncommitted record and
/// loses nothing: the consumer-managed at-least-once contract.
///
/// # Errors and connection state
///
/// An error affects the underlying [`AsyncClient`] exactly as it does for [`AsyncClient::fetch_batch`].
///
/// - A server error (the group is not streaming, a commit was refused) leaves it usable. A window that was
///   read before the error is returned by the next call. A refused commit is tried again a few windows later
///   with the position reached by then.
/// - An interrupted or cancelled call closes it. Whatever was not committed is delivered again to a new consumer
///   of the group.
///
/// Dropping the handle without [`AsyncStreamingConsumer::finish`] is safe too: the next request on the
/// [`AsyncClient`] discards a read-ahead that is still in flight.
#[derive(Debug)]
pub struct AsyncStreamingConsumer<'a> {
    client: &'a mut AsyncClient,
    /// The stream that it reads. Empty for the default one.
    stream: String,
    /// The streaming group this handle commits to (the `StreamCommit` group name).
    group: String,
    /// The window size, commit cadence, and read-ahead policy.
    config: StreamConsumerConfig,
    /// The next offset to fetch from: one past everything handed to the caller (the consumer's own
    /// cursor).
    next_offset: u64,
    /// The highest offset the handle has COMMITTED up to (exclusive). Starts where the consumer starts.
    committed: u64,
    /// How many windows have been handed out since the last commit; once it has reached
    /// `commit_every_batches`, the next call commits up to `next_offset` and resets this to `0`.
    batches_since_commit: u32,
    /// The BOUNDED read-ahead slot: `Some(limit)` when a next-window `StreamFetch` has been pipelined and
    /// its response is not yet drained (the `limit` is the frame cap that read must honor); `None` when
    /// no prefetch is outstanding. At most one is ever held, which bounds the read-ahead.
    prefetch: Option<usize>,
    /// A window that has been read but not returned yet: the read-ahead one, when
    /// [`AsyncStreamingConsumer::commit_now`] had to clear the wire (a `StreamCommit` is a request/reply
    /// that cannot run with a prefetch response unread on the FIFO), or the current one, while
    /// [`AsyncStreamingConsumer::next_batch`] can still fail. The next `next_batch` returns this BEFORE
    /// issuing a new fetch, so no record is lost and the at-most-one-window-ahead bound still holds.
    stashed: Option<Fetch>,
}

impl AsyncStreamingConsumer<'_> {
    /// The effective per-window record cap (the configured `max_records`, floored at `1` so the consumer
    /// always makes progress). The actual pull is additionally capped at the negotiated per-consumer
    /// credit inside [`AsyncClient::stream_fetch`].
    fn window_records(&self) -> u32 {
        self.config.max_records.max(1)
    }

    /// The effective commit cadence (the configured `commit_every_batches`, floored at `1`).
    fn commit_cadence(&self) -> u32 {
        self.config.commit_every_batches.max(1)
    }

    /// Fetches the NEXT window of streaming records (Tier-S, #550) and advances the consumer's cursor,
    /// committing the windows returned BEFORE it PERIODICALLY (per
    /// [`StreamConsumerConfig::commit_every_batches`]) and (by default) PREFETCHING the window after it.
    /// Returns the batch's messages and any advisories; an EMPTY batch ([`StreamBatch::is_empty`]) means
    /// the stream has drained to its durable head, and no message has come for [`StreamConsumerConfig::wait`]. The async port of
    /// the sync `StreamingConsumer::next_batch`.
    ///
    /// Call this only once the previous batch has been processed: that is what allows committing it. The
    /// caller does NOT ack messages individually (the handle commits cumulatively by offset). To commit
    /// a batch without asking for the next one, call [`AsyncStreamingConsumer::commit_now`].
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, a server error (the group is not streaming, Tier-S was
    /// not negotiated, or a commit was refused), or a malformed/over-cap response. An interrupted or
    /// cancelled call closes the [`AsyncClient`].
    ///
    /// [`ClientError::Decompress`] means that this client cannot read the next message. Each further call says so again, until
    /// [`AsyncStreamingConsumer::seek`] goes on after it.
    pub async fn next_batch(&mut self) -> Result<StreamBatch, ClientError> {
        let has_waited = self.can_wait();
        let batch = self.next_window().await?;
        if has_waited || self.config.wait.is_zero() || batch != StreamBatch::default() {
            return Ok(batch);
        }
        // This is the end of the stream. All that the caller is done with is committed now, so the next request can wait.
        self.next_window().await
    }

    /// Whether the next request can wait for messages: nothing is on its way, held, or still to be committed. All that would wait,
    /// too.
    fn can_wait(&self) -> bool {
        self.prefetch.is_none() && self.stashed.is_none() && self.next_offset <= self.committed
    }

    /// Reads the next window for [`AsyncStreamingConsumer::next_batch`]. It only waits for messages if
    /// [`AsyncStreamingConsumer::can_wait`].
    async fn next_window(&mut self) -> Result<StreamBatch, ClientError> {
        let commit_due = self.batches_since_commit >= self.commit_cadence();
        let mut window = Fetch::default();
        let mut next_offset = self.next_offset;
        loop {
            // Read this window, in priority order: (1) one that is already held; (2) a pipelined read-ahead
            // response outstanding on the wire; (3) a fresh awaited fetch. All three yield the SAME run from
            // `next_offset`: the read-ahead only moves WHEN the request was written, never WHICH records
            // come back.
            let read = if let Some(held) = self.stashed.take() {
                Ok(held)
            } else if let Some(limit) = self.prefetch.take() {
                self.client.read_stream_fetch_response(limit).await
            } else {
                // Notices that this call has already found do not wait for a message.
                let can_wait = self.can_wait() && next_offset == self.next_offset;
                let wait = if can_wait {
                    self.config.wait
                } else {
                    Duration::ZERO
                };
                let fetch = StreamFetchBody {
                    start_offset: next_offset,
                    max_records: self.window_records(),
                    max_bytes: self.config.max_bytes,
                    expires_ms: within_patience(wait, self.client.patience.read),
                    ..StreamFetchBody::default()
                };
                self.client.stream_fetch_with(fetch).await
            };
            let read = match read {
                Ok(read) => read,
                Err(e) => {
                    // The caller is done with the earlier windows whether or not there is another one.
                    if commit_due && !self.client.is_closed() {
                        let _ = self.commit_now().await;
                    }
                    return Err(e);
                }
            };
            let start = next_offset;
            next_offset = read.next_offset(start);
            window.messages = read.messages;
            window.dead_letters.extend(read.dead_letters);
            window.truncations.extend(read.truncations);
            window.gaps.extend(read.gaps);
            // Notices about lost messages can fill a whole window. The stream goes on behind them, and an
            // empty batch would tell the caller that it ends here.
            if !window.messages.is_empty() || next_offset == start {
                break;
            }
        }
        let drained = window.messages.is_empty();
        let mut notices = Fetch::default();
        if drained {
            notices = window;
        } else {
            // Hold the window until nothing can fail any more, so that an error does not lose it. An empty
            // one is not worth holding: there may be messages by the time of the next call.
            self.stashed = Some(window);
        }

        // Periodic cumulative commit of the windows returned EARLIER. The caller asked for another, so
        // it is done with those; the window just read must not be covered, because a crash while the
        // caller processes it would then lose it. An empty window flushes any pending progress, so that a
        // drained stream durably checkpoints. This runs before the read-ahead is sent: a `StreamCommit`
        // is a request/REPLY round-trip on this single FIFO connection, so it needs a CLEAN wire.
        if drained || commit_due {
            // A refusal can be final, if the stream has lost its last messages. So it is reported once, and
            // the commit is not due again until the next few windows: the next call returns the held one.
            self.batches_since_commit = 0;
            self.commit_now().await?;
        }

        // Bounded read-ahead: with the commit's round-trip settled, pipeline the NEXT window's request so
        // its response arrives while the caller processes this batch. Only when a non-empty window came
        // back, and only ONE is ever outstanding (`self.prefetch` holds at most one slot), which bounds it.
        if self.config.read_ahead && !drained {
            let limit = self
                .client
                .send_stream_fetch(StreamFetchBody {
                    start_offset: next_offset,
                    max_records: self.window_records(),
                    max_bytes: self.config.max_bytes,
                    ..StreamFetchBody::default()
                })
                .await?;
            self.client.owed = Owed::ReadAhead(limit);
            self.prefetch = Some(limit);
        }

        self.next_offset = next_offset;
        if !drained {
            self.batches_since_commit = self.batches_since_commit.saturating_add(1);
        }
        let window = self.stashed.take().unwrap_or(notices);
        Ok(StreamBatch {
            messages: window.messages,
            dead_letters: window.dead_letters,
            truncations: window.truncations,
            gaps: window.gaps,
        })
    }

    /// Commits the cumulative offset NOW, up to the consumer's current cursor (every record handed to the
    /// caller so far, INCLUDING the last batch): the precise-commit hook over the handle's periodic
    /// auto-commit. Call it only once that batch has been processed. Idempotent: a no-op when nothing new
    /// has been returned since the last commit. The async port of the sync
    /// `StreamingConsumer::commit_now`.
    ///
    /// # Errors
    /// Returns [`ClientError::Server`] if the server rejects the commit (the group is not streaming, or
    /// the offset is outside the retained window), or a frame or connection error.
    pub async fn commit_now(&mut self) -> Result<(), ClientError> {
        // A `StreamCommit` is a request/reply round-trip on this single FIFO connection, so it cannot run
        // with a read-ahead response unread (the commit would consume the prefetched
        // delivery). DRAIN any outstanding prefetch into the stash first, clearing the wire WITHOUT losing
        // the records: the next `next_batch` returns the stash. The prefetched window is NOT part of
        // `[committed, next_offset)` (the caller has not been handed it), so committing up to `next_offset`
        // after draining stays correct.
        if let Some(read) = self.take_read_ahead().await? {
            self.stashed = Some(read);
        }
        if self.next_offset <= self.committed {
            return Ok(());
        }
        self.client
            .stream_commit(&self.group, self.next_offset)
            .await?;
        self.committed = self.next_offset;
        self.batches_since_commit = 0;
        Ok(())
    }

    /// Reads the answer that is on its way, if there is one, because the connection is needed for something else. An error that
    /// leaves the connection open does not matter now: the next batch asks again, and returns it.
    async fn take_read_ahead(&mut self) -> Result<Option<Fetch>, ClientError> {
        let Some(limit) = self.prefetch.take() else {
            return Ok(None);
        };
        match self.client.read_stream_fetch_response(limit).await {
            Ok(read) => Ok(Some(read)),
            Err(e) if self.client.is_closed() => Err(e),
            Err(_) => Ok(None),
        }
    }

    /// Goes on at `offset` with the next batch, for example after a message that this client cannot read
    /// ([`ClientError::Decompress`]). The next commit covers all messages before the offset at which the consumer is then, also
    /// those that it has passed over like this. The position of the group never moves back.
    ///
    /// # Errors
    /// Returns a [`ClientError`] if the connection fails.
    pub async fn seek(&mut self, offset: u64) -> Result<(), ClientError> {
        self.take_read_ahead().await?;
        self.stashed = None;
        self.next_offset = offset;
        Ok(())
    }

    /// Drains any outstanding read-ahead response and COMMITS the consumer's cursor (every record handed
    /// to the caller, INCLUDING the last batch), returning the final committed offset (exclusive). Call
    /// this instead of dropping the handle once the last batch has been processed, so that a pending
    /// periodic commit is not lost. If processing failed, drop the handle: the batch is then redelivered.
    /// The async port of the sync `StreamingConsumer::finish`.
    ///
    /// # Errors
    /// Returns a [`ClientError`] on an IO error, or if the server refuses the commit.
    pub async fn finish(mut self) -> Result<u64, ClientError> {
        // `commit_now` drains any outstanding read-ahead response into the stash (leaving the wire framed)
        // and commits up to the consumer's cursor. The stashed window's records are NOT committed (the
        // caller never processed them), so they redeliver on the next run — the at-least-once contract.
        self.commit_now().await?;
        Ok(self.committed)
    }

    /// The offset the handle will fetch from next (the consumer's cursor, exclusive of everything already
    /// delivered). A reconnect would resume from the last COMMITTED offset, not this.
    #[must_use]
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Asks the broker how many messages there are after those that the caller has got. This is 0 at the end of the stream. Messages
    /// that are deleted or damaged count, too, until the consumer has come to them.
    ///
    /// The next batch may already be on its way. Then it has to arrive first, so this is not something to do after each batch.
    ///
    /// # Errors
    /// Returns a [`ClientError`] if the broker cannot tell, or if the connection fails.
    pub async fn lag(&mut self) -> Result<u64, ClientError> {
        if let Some(read) = self.take_read_ahead().await? {
            self.stashed = Some(read);
        }
        let end = self.client.stream_info(&self.stream).await?.head;
        Ok(end.saturating_sub(self.next_offset))
    }

    /// The highest offset committed so far (exclusive): the durable checkpoint a crash would resume from.
    /// Everything in `[committed_offset(), next_offset())` is the at-least-once window that redelivers on
    /// a crash.
    #[must_use]
    pub fn committed_offset(&self) -> u64 {
        self.committed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_core::types::RecordFlags;

    #[test]
    fn the_default_streaming_fetch_window_is_pinned_at_2048() {
        // #1027 PIN (async port): the re-exported sync-client default is the peer-comparable 2048
        // window (the measured ~1M rec/s streaming-drain plateau point, and the broker's default
        // per-consumer credit ceiling); 256 left a tight drain loop round-trip-latency-bound. This
        // FAILS if the re-export drifts from the pinned sizing.
        assert_eq!(DEFAULT_STREAM_FETCH_RECORDS, 2048);
        assert_eq!(
            StreamConsumerConfig::default().max_records,
            DEFAULT_STREAM_FETCH_RECORDS,
            "the config default rides the pinned constant"
        );
    }

    /// Encodes one frame (`[len][tag][body]`) for the scripted server.
    fn frame(ty: FrameType, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_frame(ty, body, &mut out).unwrap();
        out
    }

    /// A one-shot blocking listener that writes `script` up front on the single connection it accepts,
    /// then reads until the async client closes, and returns what it has read. The async client drives request/response
    /// purely off its own buffer, so emitting every reply frame up front is read back in order.
    fn raw_server(script: Vec<u8>) -> (std::net::SocketAddr, std::thread::JoinHandle<Vec<u8>>) {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            sock.write_all(&script).unwrap();
            let mut requests = Vec::new();
            let _ = sock.read_to_end(&mut requests);
            requests
        });
        (addr, handle)
    }

    /// An `Info` body advertising a per-consumer negotiated BYTE budget of `negotiated` (#938).
    fn info_with_credit_bytes(negotiated: u64) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_info(
            &ironbus_proto::message::InfoBody {
                credit: None,
                credit_bytes: Some(ironbus_proto::message::CreditAdvert {
                    negotiated,
                    cap: negotiated,
                }),
                ..ironbus_proto::message::InfoBody::default()
            },
            &mut body,
        );
        frame(FrameType::Info, &body)
    }

    /// As long as a client waits in the next tests. The time in the first two is a simulated one.
    const LIMIT: Duration = Duration::from_secs(10);

    fn patience() -> Patience {
        Patience {
            read: Some(LIMIT),
            write: Some(LIMIT),
            ..Patience::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_gives_up_if_nothing_moves() {
        let (mut near, _far) = tokio::io::duplex(4);
        let patience = patience();
        for number in 1..=2 {
            let start = tokio::time::Instant::now();
            let result = match number {
                1 => patience.read(&mut near, &mut [0; 9]).await.map(drop),
                _ => patience.write_out(&mut near, b"request").await,
            };
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
            let time = start.elapsed();
            assert!((LIMIT..LIMIT * 2).contains(&time), "{number}: {time:?}");
        }
    }

    /// The broker answers a window while it is still on its way.
    #[tokio::test(start_paused = true)]
    async fn a_client_goes_on_waiting_as_long_as_something_moves() {
        const STEPS: usize = 10;
        for is_sending in [true, false] {
            let (near, mut far) = tokio::io::duplex(1);
            let (mut reader, mut writer) = tokio::io::split(near);
            let patience = patience();
            let start = tokio::time::Instant::now();
            // It takes or gives one byte after the other.
            let slow_broker = async {
                for _ in 0..STEPS {
                    tokio::time::sleep(LIMIT * 4 / 5).await;
                    if is_sending {
                        far.read_exact(&mut [0]).await.unwrap();
                    } else {
                        far.write_all(&[0]).await.unwrap();
                    }
                }
            };
            let sending = async {
                let bytes = if is_sending { STEPS } else { 2 };
                patience.write_out(&mut writer, &vec![0; bytes]).await
            };
            let receiving = async {
                let answers = if is_sending { 1 } else { STEPS };
                for _ in 0..answers {
                    patience.read(&mut reader, &mut [0]).await?;
                }
                Ok(())
            };
            let (sent, received, ()) = tokio::join!(sending, receiving, slow_broker);
            let (moving, stuck) = if is_sending {
                (sent, received)
            } else {
                (received, sent)
            };
            moving.unwrap();
            assert_eq!(stuck.unwrap_err().kind(), io::ErrorKind::TimedOut);
            assert!(start.elapsed() > LIMIT * 8, "{:?}", start.elapsed());
        }
    }

    /// The broker can take its time for the answer, but not longer than the client waits for it.
    #[tokio::test]
    async fn a_fetch_does_not_wait_longer_than_the_client() {
        let second = Duration::from_secs(1);
        for (read_timeout, expires, expected) in [
            (Some(second * 30), second * 5, 5_000),
            (Some(second * 30), second * 30, 22_500),
            (Some(second * 30), Duration::ZERO, 0),
            (None, Duration::MAX, u64::MAX),
        ] {
            let end = frame(FrameType::FlowEnd, &0u32.to_le_bytes());
            let (addr, handle) = raw_server([frame(FrameType::Info, b""), end].concat());
            let config = ClientConfig {
                read_timeout,
                ..ClientConfig::default()
            };
            let mut c = AsyncClient::connect_with(addr, &config).await.unwrap();
            c.fetch_batch(1, 0, expires, false).await.unwrap();
            drop(c);
            let sent = decode_all_frames(&handle.join().unwrap());
            let request = ironbus_proto::message::decode_fetch(&sent[1].1).unwrap();
            assert_eq!(
                request.expires_ms, expected,
                "{read_timeout:?}, {expires:?}"
            );
        }
    }

    /// If a request is cancelled while it only waits a moment, it is still subscribed to its replies.
    #[tokio::test]
    async fn a_call_that_is_cancelled_between_two_requests_closes_the_client() {
        let (addr, handle) = raw_server(frame(FrameType::Info, b""));
        let mut c = AsyncClient::connect(addr).await.unwrap();
        c.pause_after(Instant::now()).await;
        assert!(!c.is_closed());
        {
            // A time limit could end together with the pause, because Windows only looks at its timers every 15 ms or so.
            let mut pause = pin!(c.pause_after(Instant::now() + LIMIT));
            let one_poll =
                std::future::poll_fn(|context| Poll::Ready(pause.as_mut().poll(context)));
            assert!(one_poll.await.is_pending());
        }
        assert!(c.is_closed());
        drop(c);
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn write_out_leaves_nothing_behind_in_the_stream() {
        // Like a TLS stream on a full socket, this one accepts bytes that it does not send until a flush.
        let (near, mut far) = tokio::io::duplex(64);
        let mut stream = tokio::io::BufWriter::new(near);
        let sent = Patience::default();
        sent.write_out(&mut stream, b"request").await.unwrap();
        drop(stream);
        let mut arrived = Vec::new();
        far.read_to_end(&mut arrived).await.unwrap();
        assert_eq!(arrived, b"request");
    }

    #[tokio::test]
    async fn a_fetch_has_as_much_room_as_the_client_has_negotiated() {
        // But never less than usually (#938).
        let usually = 256 * 1024 * 1024;
        for (info, room) in [
            (frame(FrameType::Info, b""), usually),
            (info_with_credit_bytes(4096), usually),
            (info_with_credit_bytes(usually as u64 + 1), usually + 1),
        ] {
            let (addr, handle) = raw_server(info);
            let c = AsyncClient::connect(addr).await.unwrap();
            assert_eq!(c.room, room);
            drop(c);
            handle.join().unwrap();
        }
    }

    /// A broker that does not know subjects as a part of a message has them in its batches, because its log has them there. For a
    /// tenant, they are not the names that it uses.
    #[tokio::test]
    async fn only_a_broker_that_knows_subjects_is_believed() {
        let record = ironbus_core::codec::RecordView {
            seq: ironbus_core::types::Seq::new(0),
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: b"1",
        };
        let mut stored = Vec::new();
        ironbus_core::codec::encode_with_subject(&record, b"acme.new", &mut stored).unwrap();
        let header = ironbus_proto::message::DeliverBatchHeader {
            first_offset: 0,
            generation: 0,
            record_count: 1,
        };
        let mut batch = Vec::new();
        ironbus_proto::message::encode_deliver_batch(&header, &stored, &mut batch);
        for (subjects, expected) in [(false, ""), (true, "acme.new")] {
            let mut info = Vec::new();
            let known = ironbus_proto::message::InfoBody {
                subjects,
                ..ironbus_proto::message::InfoBody::default()
            };
            ironbus_proto::message::encode_info(&known, &mut info);
            let script = [
                frame(FrameType::Info, &info),
                frame(FrameType::DeliverBatch, &batch),
                frame(FrameType::FlowEnd, &1u32.to_le_bytes()),
            ];
            let (addr, handle) = raw_server(script.concat());
            let mut c = AsyncClient::connect(addr).await.unwrap();
            assert_eq!(c.tells_subjects(), subjects);
            let messages = c.fetch(1).await.unwrap().messages;
            assert_eq!((messages.len(), &messages[0].subject[..]), (1, expected));
            drop(c);
            handle.join().unwrap();
        }
    }

    /// It would store the message without its subject.
    #[tokio::test]
    async fn a_broker_that_is_too_old_gets_no_message_with_a_stream_and_a_subject() {
        let (addr, handle) = raw_server(info_with_credit_bytes(0));
        let mut c = AsyncClient::connect(addr).await.unwrap();
        assert!(!c.takes_stream_and_subject());
        let message = PubBody {
            flags: 0,
            timestamp_ms: 0,
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: b"1",
        };
        let both = Destination::Exact {
            stream: "orders",
            priority: 0,
            subject: "orders.new",
            after: None,
        };
        let window = [(Destination::Stream("orders"), message), (both, message)];
        let results = c.publish_window(&window).await.map(drop);
        for refused in [results, c.publish(both, &message).await.map(drop)] {
            let is_refused = matches!(refused, Err(ClientError::CapabilityNotNegotiated(_)));
            assert!(is_refused, "{refused:?}");
        }
        assert!(!c.is_closed());
        drop(c);
        let requests = decode_all_frames(&handle.join().unwrap());
        assert!(matches!(requests[..], [(FrameType::Connect, _)]));
    }

    #[tokio::test]
    async fn a_fetch_takes_what_there_is_room_for() {
        // #879: compressed payloads can take far more memory than the answer has bytes.
        use ironbus_core::compress::{compress_payload, CompressConfig};
        let compressed = RecordFlags::COMPRESSED;
        let zeros = compress_payload(&[0; 400], &CompressConfig::default()).unwrap();
        assert!(zeros.compressed);
        // The last one would have room again, but cannot overtake the one in front of it.
        let messages: [(RecordFlags, &[u8]); 5] = [
            (compressed, &zeros.stored),
            (compressed, b"garbled"),
            (compressed, &zeros.stored),
            (compressed, &zeros.stored),
            (RecordFlags::EMPTY, b"x"),
        ];
        let mut one_by_one = Vec::new();
        let mut stored = Vec::new();
        for (offset, (flags, payload)) in (0..).zip(messages) {
            let message = DeliverBody {
                offset,
                generation: 1,
                flags: flags.bits(),
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                payload,
            };
            let mut body = Vec::new();
            ironbus_proto::message::encode_deliver(&message, &mut body).unwrap();
            one_by_one.extend(frame(FrameType::Deliver, &body));
            let record = ironbus_core::codec::RecordView {
                seq: ironbus_core::types::Seq::new(offset),
                timestamp_ms: 0,
                flags,
                key: b"",
                headers: b"",
                payload,
            };
            ironbus_core::codec::encode(&record, &mut stored).unwrap();
        }
        let header = ironbus_proto::message::DeliverBatchHeader {
            first_offset: 0,
            generation: 1,
            record_count: 5,
        };
        let mut body = Vec::new();
        ironbus_proto::message::encode_deliver_batch(&header, &stored, &mut body);
        let batch = frame(FrameType::DeliverBatch, &body);
        let end = frame(FrameType::FlowEnd, &5u32.to_le_bytes());
        for messages in [one_by_one, batch] {
            let script = [frame(FrameType::Info, b""), messages, end.repeat(5)].concat();
            let (addr, handle) = raw_server(script);
            let mut c = AsyncClient::connect(addr).await.unwrap();
            c.room = 1000;
            let fetched = c.fetch(10).await.unwrap();
            let offsets: Vec<_> = fetched.messages.iter().map(|m| m.offset).collect();
            assert_eq!(offsets, [0, 2]);
            assert_eq!(fetched.unreadable[0].message.offset, 1);
            // The broker counts an attempt for each message that it sends. So the client asks for no more than that from now on.
            c.fetch(10).await.unwrap();
            c.fetch(1).await.unwrap();
            c.fetch_batch(10, 0, Duration::ZERO, true).await.unwrap();
            c.stream_fetch(0, 10, 0).await.unwrap();
            drop(c);
            let requests = handle.join().unwrap();
            let mut asked = Vec::new();
            let mut at = 0;
            while let Ok(FrameDecode::Frame {
                type_tag,
                body,
                consumed,
            }) = decode_frame(&requests[at..])
            {
                at += consumed;
                match FrameType::from_u8(type_tag) {
                    Some(FrameType::Flow) => {
                        asked.push(u32::from_le_bytes(body.try_into().unwrap()));
                    }
                    Some(FrameType::Fetch) => {
                        let fetch = ironbus_proto::message::decode_fetch(body);
                        asked.push(fetch.unwrap().max_records);
                    }
                    Some(FrameType::StreamFetch) => {
                        let fetch = ironbus_proto::message::decode_stream_fetch(body);
                        asked.push(fetch.unwrap().max_records);
                    }
                    _ => {}
                }
            }
            assert_eq!(asked, [10, 3, 1, 3, 3]);
        }
    }

    #[tokio::test]
    async fn a_damaged_record_ends_a_fetch_and_the_next_one_starts_with_it() {
        // The broker sends a batch without checking its records (#1074).
        let mut records = Vec::new();
        let mut starts = Vec::new();
        for payload in [&b"zero"[..], b"damaged", b"two"] {
            starts.push(records.len());
            let record = ironbus_core::codec::RecordView {
                seq: ironbus_core::types::Seq::new(0),
                timestamp_ms: 0,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload,
            };
            ironbus_core::codec::encode(&record, &mut records).unwrap();
        }
        let at = records.windows(7).position(|part| part == b"damaged");
        records[at.unwrap()] ^= 1;
        let batch_from = |first: u32| {
            let mut batch = Vec::new();
            let header = ironbus_proto::message::DeliverBatchHeader {
                first_offset: u64::from(first),
                generation: 0,
                record_count: 3 - first,
            };
            let records = &records[starts[first as usize]..];
            ironbus_proto::message::encode_deliver_batch(&header, records, &mut batch);
            frame(FrameType::DeliverBatch, &batch)
        };
        let deliver = |offset, payload| {
            let mut body = Vec::new();
            let message = DeliverBody {
                offset,
                generation: 0,
                flags: 0,
                timestamp_ms: 0,
                key: b"",
                headers: b"",
                payload,
            };
            ironbus_proto::message::encode_deliver(&message, &mut body).unwrap();
            frame(FrameType::Deliver, &body)
        };
        let mut marker = Vec::new();
        let gap = ironbus_proto::message::GapMarkerBody {
            from: 1,
            to: 2,
            bytes_skipped: 51,
            reason: ironbus_proto::message::gap_reason::DAMAGED,
        };
        ironbus_proto::message::encode_gap_marker(&gap, &mut marker);
        let script = [
            frame(FrameType::Info, b""),
            batch_from(0),
            deliver(3, b"three"),
            frame(FrameType::FlowEnd, &4u32.to_le_bytes()),
            // What the broker answers to a fetch from 1 on.
            frame(FrameType::GapMarker, &marker),
            deliver(2, b"two"),
            deliver(3, b"three"),
            frame(FrameType::FlowEnd, &2u32.to_le_bytes()),
            // What it answers if the record has only just gone bad.
            batch_from(1),
            frame(FrameType::FlowEnd, &2u32.to_le_bytes()),
        ]
        .concat();
        let (addr, handle) = raw_server(script);
        let mut client = AsyncClient::connect(addr).await.unwrap();
        let offsets = |fetch: &Fetch| fetch.messages.iter().map(|m| m.offset).collect::<Vec<_>>();
        let first = client.stream_fetch(0, 10, 0).await.unwrap();
        assert_eq!(offsets(&first), [0]);
        assert!(first.gaps.is_empty());
        let second = client.stream_fetch(1, 10, 0).await.unwrap();
        assert_eq!(second.gaps[0].from..second.gaps[0].to, 1..2);
        assert_eq!(second.gaps[0].reason, 4);
        assert_eq!(offsets(&second), [2, 3]);
        // An empty fetch would mean that there is nothing left to read.
        let third = client.stream_fetch(1, 10, 0).await;
        assert!(
            matches!(third, Err(ClientError::BadResponse(_))),
            "{third:?}"
        );
        drop(client);
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn connect_disables_nagle_on_the_client_socket() {
        // #1028 (async port): the connect path sets TCP_NODELAY on the dialed socket, byte-for-byte
        // the sync client's `dial` behavior — the produce/ack and fetch paths are small-frame
        // request-response, where Nagle + the broker's delayed ACK stacks an RTT-scale stall onto
        // every awaited round-trip on a real network. Read the option back via getsockopt on the
        // LIVE connection, so this pins the real socket state, not the call site.
        let (addr, handle) = raw_server(frame(FrameType::Info, b""));
        let c = AsyncClient::connect(addr).await.unwrap();
        assert!(
            c.stream.nodelay().expect("read TCP_NODELAY back"),
            "the connected client socket must have TCP_NODELAY set"
        );
        drop(c);
        handle.join().unwrap();
    }

    /// Like [`raw_server`] but CAPTURES every byte the client sends and returns it from the join
    /// handle, so a test can assert on the handshake bytes the client wrote (e.g. the #884 auth
    /// section in the `Connect` frame). Writes `script` up front, then reads until the client closes.
    fn capturing_raw_server(
        script: Vec<u8>,
    ) -> (std::net::SocketAddr, std::thread::JoinHandle<Vec<u8>>) {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            sock.write_all(&script).unwrap();
            let mut captured = Vec::new();
            let mut chunk = [0u8; 1024];
            while let Ok(n) = sock.read(&mut chunk) {
                if n == 0 {
                    break;
                }
                captured.extend_from_slice(&chunk[..n]);
            }
            captured
        });
        (addr, handle)
    }

    /// Decodes a captured byte stream into its `(FrameType, body)` frames in order.
    fn decode_all_frames(bytes: &[u8]) -> Vec<(FrameType, Vec<u8>)> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < bytes.len() {
            match decode_frame(&bytes[pos..]).unwrap() {
                FrameDecode::Frame {
                    type_tag,
                    body,
                    consumed,
                } => {
                    out.push((FrameType::from_u8(type_tag).unwrap(), body.to_vec()));
                    pos += consumed;
                }
                FrameDecode::Incomplete { .. } => break,
            }
        }
        out
    }

    #[tokio::test]
    async fn connect_with_a_credential_appends_the_auth_section() {
        // #884 (async port): AsyncClient::connect_with presents a configured credential — it appends
        // the auth section the server verifies (append_connect_auth), byte-for-byte the sync client.
        // Fails WITHOUT the fix (connect_with never appended an auth section). The credential's Debug
        // redaction is shared with (and covered by) the sync client's ClientConfig test.
        use ironbus_proto::message::{pack_password_material, parse_connect_auth};

        let secret_user = b"alice";
        let secret_pw = b"correct horse battery staple";
        let material = pack_password_material(secret_user, secret_pw).unwrap();
        let config = ClientConfig {
            credential: Some(AuthCredential {
                mechanism: AuthMechanism::Password,
                material: material.clone(),
            }),
            ..ClientConfig::default()
        };
        // Redaction: the plaintext password must not appear in a Debug of the config, and the
        // redaction marker MUST be present (a positive check, symmetric with the sync client's test).
        let dbg = format!("{config:?}");
        assert!(
            !dbg.contains("correct horse"),
            "the credential material must be redacted in Debug, got: {dbg}"
        );
        assert!(
            dbg.contains("redacted"),
            "the credential Debug must carry the redaction marker, got: {dbg}"
        );

        let (addr, handle) = capturing_raw_server(frame(FrameType::Info, b""));
        let c = AsyncClient::connect_with(addr, &config).await.unwrap();
        drop(c);
        let captured = handle.join().unwrap();
        let frames = decode_all_frames(&captured);
        assert_eq!(frames[0].0, FrameType::Connect);
        let parsed = parse_connect_auth(&frames[0].1)
            .expect("the auth section is well formed")
            .expect("connect_with with a credential appends an auth section");
        assert_eq!(parsed.mechanism, AuthMechanism::Password);
        assert_eq!(parsed.material, material);
    }

    #[tokio::test]
    async fn connect_with_no_credential_appends_no_auth_section() {
        // #884 backward-compat (async port): the default config (credential = None) appends NO auth
        // section, so an unauthenticated async connect is byte-for-byte unchanged.
        use ironbus_proto::message::parse_connect_auth;

        let (addr, handle) = capturing_raw_server(frame(FrameType::Info, b""));
        let c = AsyncClient::connect_with(addr, &ClientConfig::default())
            .await
            .unwrap();
        drop(c);
        let captured = handle.join().unwrap();
        let frames = decode_all_frames(&captured);
        assert_eq!(frames[0].0, FrameType::Connect);
        assert_eq!(parse_connect_auth(&frames[0].1).unwrap(), None);
    }

    /// A connected loopback tokio TCP pair `(client, server)`, both ends owned by the caller so a
    /// test can drive reads and writes deterministically. `connect` completes into the listener
    /// backlog, so the subsequent `accept` returns the peer end.
    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (client, server)
    }

    #[tokio::test]
    async fn read_frame_from_reassembles_a_large_frame_dribbled_in_pieces() {
        // #819 (async port): a frame far larger than the per-read cap is completed by sizing each read
        // from the decoder's `needed` hint (clamped at READ_CAP), so a ~1 MiB frame takes a handful of
        // capped reads. Dribbling it in small pieces from the peer — with the reader stitching between
        // pieces — must reassemble the exact bytes, proving the needed-hint sizing loses no byte.
        let body = vec![0xABu8; 1_000_000]; // >> READ_CAP, forcing several capped reads
        let wire = frame(FrameType::Deliver, &body);

        let (mut client, mut server) = tcp_pair().await;
        let wire_for_writer = wire.clone();
        let writer = tokio::spawn(async move {
            for chunk in wire_for_writer.chunks(7000) {
                server.write_all(chunk).await.unwrap();
                server.flush().await.unwrap();
            }
        });

        let mut buf = Vec::new();
        let (ty, got) = read_frame_from(&mut client, &mut buf, &Patience::default())
            .await
            .unwrap();
        writer.await.unwrap();
        assert_eq!(ty, FrameType::Deliver);
        assert_eq!(
            got, body,
            "the dribbled large frame reassembles byte-for-byte"
        );
        assert!(
            buf.is_empty(),
            "the frame drained cleanly, nothing left over"
        );
    }

    #[tokio::test]
    async fn a_dropped_read_future_mid_frame_leaves_the_buffer_uncorrupted_and_a_retry_completes() {
        // #819 THE cancellation-safety guarantee (async): `buf` grows ONLY by a SYNCHRONOUS
        // `extend_from_slice` AFTER the read future resolves — never pre-grown with placeholder zeros.
        // So when `tokio::time::timeout` fires and DROPS the fill future mid-read, the `extend` never
        // runs and `buf` is left holding EXACTLY the valid bytes received so far, with no zero
        // pollution. A retry on that SAME buffer must then complete the frame with no desync — the
        // failure mode a truncate-on-error patch could never fix, since the drop happens across the
        // await with no error to truncate on.
        let body = vec![0x5Au8; 8000];
        let wire = frame(FrameType::Deliver, &body);
        let split = 100; // an arbitrary partial prefix, mid-frame

        let (mut client, mut server) = tcp_pair().await;

        // Only the first `split` bytes are available; the rest is withheld so the fill future is parked
        // in the socket read when the timeout fires and drops it.
        server.write_all(&wire[..split]).await.unwrap();
        server.flush().await.unwrap();

        let mut buf = Vec::new();
        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(150),
            read_frame_from(&mut client, &mut buf, &Patience::default()),
        )
        .await;
        assert!(
            timed_out.is_err(),
            "the fill future is dropped by the timeout mid-read"
        );
        // THE INVARIANT: the dropped future never ran its `extend`, so `buf` holds exactly the valid
        // bytes — no zero padding across the await.
        assert_eq!(
            buf.len(),
            split,
            "buf.len() equals the valid buffered byte count after the drop"
        );
        assert_eq!(
            buf,
            &wire[..split],
            "the buffered bytes are the exact prefix, not zero pollution"
        );

        // The rest arrives; a fresh read on the same (pollution-free) buffer completes the frame.
        server.write_all(&wire[split..]).await.unwrap();
        server.flush().await.unwrap();
        let (ty, got) = read_frame_from(&mut client, &mut buf, &Patience::default())
            .await
            .unwrap();
        assert_eq!(ty, FrameType::Deliver);
        assert_eq!(
            got, body,
            "the retry reassembles the full frame — no desync"
        );
        assert!(buf.is_empty(), "the completed frame drained cleanly");
    }

    #[tokio::test]
    async fn read_frame_from_batches_small_frames_from_a_single_read() {
        // #819 non-regression (async port): sizing the read from the `needed` hint must NOT lose the
        // small-frame batching — one socket read can pull several tiny frames. Two small frames written
        // together are pulled in one read; the first `read_frame_from` returns frame A while frame B
        // stays BUFFERED (`buf` non-empty), and a second call returns B with no further bytes sent.
        let a = frame(FrameType::Info, b"alpha");
        let b = frame(FrameType::Pong, b"");
        let mut both = a.clone();
        both.extend_from_slice(&b);

        let (mut client, mut server) = tcp_pair().await;
        server.write_all(&both).await.unwrap();
        server.flush().await.unwrap();

        let mut buf = Vec::new();
        let (ty_a, body_a) = read_frame_from(&mut client, &mut buf, &Patience::default())
            .await
            .unwrap();
        assert_eq!(ty_a, FrameType::Info);
        assert_eq!(body_a, b"alpha");
        assert!(
            !buf.is_empty(),
            "frame B was batched into the same read and stays buffered"
        );

        // No more bytes are sent; B decodes purely from the buffer.
        let (ty_b, body_b) = read_frame_from(&mut client, &mut buf, &Patience::default())
            .await
            .unwrap();
        assert_eq!(ty_b, FrameType::Pong);
        assert!(body_b.is_empty());
        assert!(buf.is_empty(), "both frames drained");
    }

    #[tokio::test]
    async fn back_to_back_fetch_responses_stay_framed_across_the_borrowing_drain() {
        // #818 (async port): the delivery fan-in decodes each frame body by BORROWING it out of the
        // client buffer and drains only AFTER every surviving byte is copied into its `Message`. The
        // reordered drain must consume EXACTLY one frame each iteration (and the terminating FlowEnd).
        // Two complete fetch responses are buffered back-to-back (the server writes the whole script up
        // front), so the SECOND response already sits in the client's buffer when the FIRST fetch
        // returns. If any per-frame or FlowEnd drain were off by a byte, the second fetch would misframe.
        use ironbus_proto::message::encode_deliver;
        let mut d0 = Vec::new();
        encode_deliver(
            &DeliverBody {
                offset: 0,
                generation: 7,
                flags: 0,
                timestamp_ms: 11,
                key: b"k0",
                headers: b"h0",
                payload: b"first-a",
            },
            &mut d0,
        )
        .unwrap();
        let mut d1 = Vec::new();
        encode_deliver(
            &DeliverBody {
                offset: 1,
                generation: 7,
                flags: 0,
                timestamp_ms: 12,
                key: b"k1",
                headers: b"",
                payload: b"first-b",
            },
            &mut d1,
        )
        .unwrap();
        let mut d2 = Vec::new();
        encode_deliver(
            &DeliverBody {
                offset: 2,
                generation: 9,
                flags: 0,
                timestamp_ms: 13,
                key: b"",
                headers: b"h2",
                payload: b"second-only",
            },
            &mut d2,
        )
        .unwrap();

        let mut script = frame(FrameType::Info, b"");
        // Response 1: two deliveries + FlowEnd(2).
        script.extend(frame(FrameType::Deliver, &d0));
        script.extend(frame(FrameType::Deliver, &d1));
        script.extend(frame(FrameType::FlowEnd, &2u32.to_le_bytes()));
        // Response 2: one delivery + FlowEnd(1), already buffered behind response 1.
        script.extend(frame(FrameType::Deliver, &d2));
        script.extend(frame(FrameType::FlowEnd, &1u32.to_le_bytes()));
        let (addr, handle) = raw_server(script);

        let mut c = AsyncClient::connect(addr).await.unwrap();
        let first = c.fetch(10).await.unwrap().messages;
        assert_eq!(first.len(), 2, "response 1 yields both buffered deliveries");
        assert_eq!(first[0].offset, 0);
        assert_eq!(first[0].key, b"k0");
        assert_eq!(first[0].headers, b"h0");
        assert_eq!(first[0].payload, b"first-a");
        assert_eq!(first[1].offset, 1);
        assert_eq!(first[1].key, b"k1");
        assert_eq!(first[1].payload, b"first-b");
        // The second response was ALREADY in the buffer when the first fetch returned; that it decodes
        // cleanly proves the reordered borrow-then-drain left the connection exactly framed.
        let second = c.fetch(10).await.unwrap().messages;
        assert_eq!(second.len(), 1, "response 2 survives the reordered drain");
        assert_eq!(second[0].offset, 2);
        assert_eq!(second[0].generation, 9);
        assert_eq!(second[0].headers, b"h2");
        assert_eq!(second[0].payload, b"second-only");
        drop(c);
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn a_fetch_server_err_leaves_the_connection_framed_for_reuse() {
        // #818 regression (async port): `Err` is a CONNECTION-PRESERVING per-Flow terminator — the
        // server keeps the connection open after a fetch `Err` — so the borrow-then-drain fetch loop
        // must DRAIN the terminating `Err` frame before returning, exactly as it drains the sibling
        // `FlowEnd` terminator. Response 1 ends in an `Err`; response 2 (a valid delivery + FlowEnd) is
        // already buffered behind it. If the `Err` frame were left in the buffer, the second fetch would
        // re-read those stale bytes and misframe (re-surfacing the server error instead of decoding
        // response 2). That the second fetch succeeds proves the `Err` was drained and the connection
        // stayed exactly framed for reuse.
        use ironbus_proto::message::encode_deliver;
        let mut d0 = Vec::new();
        encode_deliver(
            &DeliverBody {
                offset: 0,
                generation: 3,
                flags: 0,
                timestamp_ms: 21,
                key: b"k0",
                headers: b"h0",
                payload: b"before-the-err",
            },
            &mut d0,
        )
        .unwrap();
        let mut d1 = Vec::new();
        encode_deliver(
            &DeliverBody {
                offset: 5,
                generation: 4,
                flags: 0,
                timestamp_ms: 22,
                key: b"k1",
                headers: b"h1",
                payload: b"after-the-err",
            },
            &mut d1,
        )
        .unwrap();

        let mut script = frame(FrameType::Info, b"");
        // Response 1: one delivery, then an Err terminator (a per-Flow server error).
        script.extend(frame(FrameType::Deliver, &d0));
        script.extend(frame(FrameType::Err, b"consumer fenced"));
        // Response 2: a valid delivery + FlowEnd(1), already buffered behind the Err.
        script.extend(frame(FrameType::Deliver, &d1));
        script.extend(frame(FrameType::FlowEnd, &1u32.to_le_bytes()));
        let (addr, handle) = raw_server(script);

        let mut c = AsyncClient::connect(addr).await.unwrap();
        // The first fetch surfaces the server Err (and, per the fix, drains that Err frame).
        match c.fetch(10).await.unwrap_err() {
            ClientError::Server(msg) => assert_eq!(msg, "consumer fenced"),
            other => panic!("expected a server error, got {other:?}"),
        }
        // The second response was ALREADY buffered behind the Err when the first fetch returned; that it
        // decodes cleanly proves the Err terminator was drained and left the connection exactly framed.
        let second = c.fetch(10).await.unwrap().messages;
        assert_eq!(
            second.len(),
            1,
            "response 2 survives the Err-terminator drain"
        );
        assert_eq!(second[0].offset, 5);
        assert_eq!(second[0].generation, 4);
        assert_eq!(second[0].key, b"k1");
        assert_eq!(second[0].payload, b"after-the-err");
        drop(c);
        handle.join().unwrap();
    }

    // ===================== EPHEMERAL CONSUMER GROUPS (#771, V2-M1) =====================

    /// The answer of a broker to a connect: whether it knows ephemeral groups, and new groups that start at the end.
    fn info_about_groups(ephemeral_groups: bool, only_new: bool) -> Vec<u8> {
        let mut body = Vec::new();
        ironbus_proto::message::encode_info(
            &ironbus_proto::message::InfoBody {
                streams: true,
                ephemeral_groups,
                only_new,
                ..ironbus_proto::message::InfoBody::default()
            },
            &mut body,
        );
        frame(FrameType::Info, &body)
    }

    /// An older broker would ignore such a wish. It would create a group that stays, or send all old messages.
    #[tokio::test]
    async fn a_broker_is_only_asked_for_what_it_knows() {
        let options = SubscribeOptions::default();
        let ephemeral = SubscribeOptions {
            ephemeral: true,
            ..options
        };
        let only_new = SubscribeOptions {
            only_new: true,
            ..options
        };
        for (wish, knows_ephemeral, knows_only_new, is_sent) in [
            (ephemeral, true, false, true),
            (ephemeral, false, true, false),
            (only_new, false, true, true),
            (only_new, true, false, false),
        ] {
            let mut script = info_about_groups(knows_ephemeral, knows_only_new);
            script.extend_from_slice(&frame(FrameType::Ok, b""));
            let (addr, handle) = raw_server(script);
            let mut c = AsyncClient::connect(addr).await.unwrap();
            let answer = c.subscribe_with("orders", "g", &wish).await;
            if is_sent {
                answer.unwrap();
            } else {
                let is_refused = matches!(answer, Err(ClientError::CapabilityNotNegotiated(_)));
                assert!(is_refused, "{wish:?}: {answer:?}");
            }
            drop(c);
            let requests = decode_all_frames(&handle.join().unwrap());
            assert_eq!(requests.len(), 1 + usize::from(is_sent), "{requests:?}");
        }
    }

    /// An older broker would answer at once, and the consumer would ask again and again.
    #[tokio::test]
    async fn an_older_broker_gets_no_consumer_that_waits() {
        let (addr, handle) = raw_server(info_about_groups(true, true));
        let mut c = AsyncClient::connect(addr).await.unwrap();
        let config = StreamConsumerConfig {
            wait: Duration::from_secs(1),
            ..StreamConsumerConfig::default()
        };
        let refused = c.streaming_consumer_with("orders", "g", &config).await;
        let is_refused = matches!(refused, Err(ClientError::CapabilityNotNegotiated(_)));
        assert!(is_refused, "{refused:?}");
        drop(c);
        let requests = decode_all_frames(&handle.join().unwrap());
        assert_eq!(requests.len(), 1, "only the connect: {requests:?}");
    }
}
