# IronBus edge threat model and security posture

This document enumerates the edge threat model for IronBus and states the
**current** security posture honestly, derived from and cross-checked against the
actual source (`crates/ironbus-server`, `crates/ironbus-proto`,
`crates/ironbus-storage`) and the README. Both the code and the README are
canonical; where they disagree, this document follows the code and says so.

The most important facts come first:

> **By default, a broker has no login and no encryption, and only listens on `127.0.0.1`.** Every
> program on the host that can open a TCP connection to the broker port can publish, read and confirm
> messages.
>
> **A broker that other hosts can reach always needs a login**, and it needs either TLS or the flag
> `--insecure-plaintext-wire`. It refuses to start without them.
>
> **The released binaries have neither TLS nor encryption at rest.** Both need a build with the
> feature of that name (`tls`, `encryption`). Without TLS, everybody on the way can read and change all
> messages, and can read the passwords and tokens that clients send.

The controls come from the security epic (#18). This document separates those that are built, which it
checks against the code, from those that are not, and never claims a control exists if it does not.

For the vulnerability-disclosure process, see [SECURITY.md](../SECURITY.md);
this document does not duplicate it.

---

## Assets (what is protected)

These are the things an attacker would want to read, forge, destroy, or exhaust.

- **The durable log.** The append-only, log-is-WAL record store under the data
  directory: every acknowledged message. Loss or corruption of an acknowledged
  write is the worst outcome IronBus can produce, so durability defects are
  treated as security issues (see SECURITY.md, "What counts as a security
  issue").
- **Consumer cursors.** The per-group committed offset and in-flight lease
  state. Forging or rewinding a cursor causes redelivery or silent skipping of
  records.
- **The dead-letter queue (DLQ).** The durable `dlq/` sink holding poison
  messages (records past `MaxDeliver`), each preserving the original record
  verbatim plus its dead-letter metadata.
- **In-process and on-disk state generally.** Process memory and file
  descriptors on a small edge device are finite; exhausting them is a
  denial-of-service against every other tenant of the box.

---

## Trust boundaries

Each boundary is a place where data crosses from a less-trusted to a
more-trusted domain and must be validated.

- **The TCP wire (`--addr`, default `127.0.0.1:7777`).** Where a client's bytes
  enter the broker. The accept loop, the frame decoder, and the per-connection
  `Session` all sit on this boundary. Whether clients have to log in, and whether the
  connection is encrypted, depends on the settings (see "The bind address" below).
- **The ports between brokers.** The members of a cluster talk to each other on the
  addresses of `--cluster-peer`, and links between clusters (`--federate`,
  `--leaf-hub-serve`) come in on a port of their own. A cluster's ports are only
  authenticated with a shared secret (`--cluster-secret-file`), those for links not at
  all, and neither is encrypted.
- **The data directory on disk.** Where recovery reads bytes the broker itself
  may not have written in this run (a prior process, a power cut that left a torn
  tail, or an attacker with filesystem access). Recovery treats these bytes as
  untrusted: every record is CRC-validated before it is trusted.
- **The health / metrics endpoints (`--health-addr`).** A separate optional HTTP
  listener exposing `GET /healthz`, `GET /readyz`, and `GET /metrics`. The
  metrics surface broker gauges (offsets, lag, in-flight, fsync latency,
  recovery loss). It carries no message payloads, but it is an
  information-disclosure and DoS surface like any unauthenticated endpoint. There is
  none unless this flag is given.

**The bind address.** Before `serve` opens a port, it looks at the resolved address
(`wire_bind_decision`, `crates/ironbus-cli/src/main.rs`; [TRANSPORT.md](TRANSPORT.md),
section 2). On a loopback address, whoever is on the host is trusted. An address that
other hosts can reach, `0.0.0.0` for example, is refused unless

- clients need a login: `--auth-config`, or a certificate with `--tls-client-ca`. There is
  no way around that.
- the connection is encrypted (`--tls-cert` and `--tls-key`), or the operator has said with
  `--insecure-plaintext-wire` that it is not, for example because a proxy or a VPN does it.
  Then every start warns about it.

The other ports have a flag each for an address that other hosts can reach:
`--health-allow-public` for `--health-addr`, and `--insecure-plaintext-peers` for those
between brokers.

---

## Threat table (STRIDE-flavored)

One row per concrete edge threat, with the current detection and mitigation in
the code, and the accepted residual risk. A "not mitigated today" entry names
the tracking issue and is honest that the control is specified but absent.

| # | Threat | Current detection / mitigation (cited) | Residual risk today |
| --- | --- | --- | --- |
| T1 | **Physical device theft** (disk read offline) | A build with the `encryption` feature encrypts the contents of messages in the default stream and in named ones (`--encryption-key-file`, AES-256-GCM or ChaCha20-Poly1305, #780). What it cannot encrypt yet, for example partitions and dead letters, is not available with a key. Off by default, and not in the released binaries. | Without a key, everything on the disk is plaintext. With one, sizes, times and the names of streams and groups can still be read, and a key on the stolen disk defeats it (accepted residual risk, see below). |
| T2 | **Untrusted-LAN passive eavesdrop** | TLS 1.3 in a build with the `tls` feature (`--tls-cert`, `--tls-key`; `crates/ironbus-server/src/tls.rs`). The released binaries have none: on an address that other hosts can reach, they need the flag `--insecure-plaintext-wire`, and warn about it at every start. | Without TLS, everybody on the way can read all messages, and the passwords and tokens of clients. The ports between brokers have no encryption in any build (#766). |
| T3 | **Untrusted-LAN active MITM** (forge / tamper / replay) | TLS 1.3, as for T2. The client libraries always check the broker's certificate, and with `--tls-client-ca` the broker checks theirs. The members of a cluster can sign what they send each other (`--cluster-secret-file`). | Without TLS, everybody on the way can change messages, and send some of their own over a connection that is logged in. Links between clusters are not authenticated at all. |
| T4 | **Unauthenticated client produces / consumes / forges** | **Mitigated for other hosts.** An address that they can reach needs a login (`wire_bind_decision`). With `--auth-config`, `Connect` carries the credential (`parse_connect_auth`), the scopes of the identity are pinned to the connection, and every later request is checked against them; a refusal does not say why (`AuthError::Violation`, #631). With `--tls-client-ca` alone, every certificate of that CA allows everything. A consumer can only confirm messages that its own connection holds (#175). | Without a login, which only loopback addresses allow, every program on the host has full access. |
| T5 | **Stolen bearer token** | **Partially mitigated (#631).** A token only allows what its scopes say. Identities can have several tokens, so a new one can be added before the old one is removed. The broker reads the file when it starts. | Without TLS, a token can be read on its way. Credentials that expire by themselves are out of v1 scope. |
| T6 | **Credential brute force by reconnect** | **Mitigated (#633).** A reconnect-and-retry guessing loop is bounded by the per-source failed-auth lockout: after `--auth-failure-lockout` failures from an IP within a window, that IP's new connections are refused for a cooldown (`crates/ironbus-server/src/preauth.rs`, recorded as `ironbus_connections_rejected_total{reason="locked_out"}`). The per-IP connect rate limit further caps how fast one source can even attempt. Both are clock-injected (monotonic, NTP-step-immune) and active on a non-loopback bind. | The lockout is per-source-IP, so a wide spoofed-source flood can still churn the bounded per-IP table; the global half-open cap bounds total concurrent unauthenticated work regardless. Time-bounded / auto-expiring credentials remain out of v1 scope. |
| T7 | **Pre-authentication handshake / connection flood (DoS)** | **Mitigated.** A hard connection cap bounds concurrent connections: the accept loop refuses a new connection once there are `max_connections` by dropping the stream, and the slot is released even on a panic unwind via a drop guard (`crates/ironbus-server/src/server.rs`, `serve` / `ConnectionSlot`); default 256 (`DEFAULT_MAX_CONNECTIONS`). A slowloris client is bounded by a 30-second read/write timeout (`CONNECTION_TIMEOUT`): it closes a connection that makes no progress before the login, in the middle of a request, or while an answer is written. A client that is connected can be silent for longer, but one that does nothing makes room once another connection was refused. The frame decoder validates the length prefix against `MAX_FRAME_LEN` (16 MiB + 64 KiB) *before any allocation*, so a hostile length cannot force a large reservation (`decode_frame_with_cap` in `crates/ironbus-proto/src/frame.rs`). The health endpoint bounds its request line at 8 KiB and its per-connection time at a 5-second timeout (`crates/ironbus-server/src/health.rs`). **PER-SOURCE limits now exist too (#633):** a per-IP connect rate limit (token bucket, bounded map with least-recently-seen eviction so limiter memory is O(cap)), a global half-open (accepted-not-yet-authed) cap, and the failed-auth lockout. All of them are O(1)-bounded and checked at accept BEFORE a handler spawns or a handshake byte is read, surfaced on `ironbus_connections_rejected_total{reason}` (`crates/ironbus-server/src/preauth.rs`). | The per-IP limiter table is bounded, so a sufficiently wide spoofed-source-IP flood can churn it (an evicted attacker's bucket resets); the global half-open cap still bounds total concurrent unauthenticated work. With auth configured, a flood of *authenticated* valid produces is governed by the backpressure / token-bucket sheds, not this layer. |
| T8 | **Malicious admin-scope misuse** | **Mitigated when auth is configured (#631).** The three independent scopes (publish / subscribe / admin, no implication) are implemented and pinned at `Connect`; an `admin` verb requires the `admin` scope and is never granted by `publish` / `subscribe`. On a no-auth broker every reachable client has full access (see T4). | Whoever has the scope `admin` can declare streams, bind subjects and pause groups of their tenant. Messages, streams and groups can only be deleted in the data directory, while the broker is stopped. |
| T9 | **Supply-chain crate compromise** | Release binaries carry a keyless Sigstore build-provenance attestation and a SHA256 checksum (see SECURITY.md); CI pins every GitHub Actions `uses:` to a full commit SHA; `cargo-deny` (`deny.toml`) gates licenses and advisories. The default build is pure Rust (`scripts/ci/cffi-ban.sh`). | A compromised upstream crate or a malicious transitive dependency. Mitigated by a minimal dependency surface, license/advisory gating, and verifiable provenance, but not eliminated. Accepted residual risk. |

### Wire-level threats, enumerated per the task

The rows below restate the on-the-wire threats with the exact implemented
mitigation (or its honest absence), since these are the ones a reader most needs
when deciding where to deploy the broker.

- **An unauthenticated client on the network (produce / consume / forge).**
  *Mitigated.* A broker that other hosts can reach needs a login, or it does not start.
  See T4.
- **Resource exhaustion via unbounded group names.**
  *Mitigated.* A new named work-group is created only if its name validates and the
  per-engine group cap allows it: `validate_group_name` requires 1 to 120
  graphic-ASCII bytes (no spaces, control bytes, or non-ASCII), and a new group past
  `max_groups` (default 1024, `0` = unlimited) is refused with the typed
  `EngineError::TooManyGroups` *before allocating anything*
  (`crates/ironbus-server/src/engine.rs`). This bounds the per-name and total
  consumer-state memory an attacker can force by naming arbitrary groups over the
  wire (#240).
- **Resource exhaustion via unbounded streams and partitions.**
  *Mitigated.* Every named stream is a log with files of its own, and so is every
  partition or priority lane of a stream. Each of them counts against `max_streams`
  (default 1024, `0` = unlimited), and one stream has at most 4096 of them in any
  case. A declaration, first produce or subject binding past that is refused with
  `EngineError::TooManyStreams` or `EngineError::TooManyPartitions` before anything
  is allocated or created (`crates/ironbus-server/src/engine.rs`, #863).
- **Resource exhaustion via unbounded connections.**
  *Mitigated.* The connection cap (`max_connections`, default 256) refuses
  connections past the cap (`serve` in `server.rs`). See T7.
- **Resource exhaustion via oversized frames.**
  *Mitigated.* `decode_frame_with_cap` rejects a frame whose length prefix exceeds
  the effective cap (`min(max_len, MAX_FRAME_LEN)`, absolute cap 16 MiB + 64 KiB)
  with `FrameError::FrameTooLarge` *before* allocating the body buffer
  (`crates/ironbus-proto/src/frame.rs`). A zero-length prefix is a malformed
  envelope that closes the connection (`EmptyFrame`).
- **Resource exhaustion via in-flight set (one consumer starving peers).**
  *Mitigated.* Per-consumer credit (#65, #552): each connection holds at most
  `consumer_credit` un-acked messages — a window that auto-tunes from a 64 floor
  toward a 2048 ceiling (the default) and is RAM-bounded by the firm
  `consumer_credit_bytes` byte budget — derived from the connection-scoped
  count of what it holds, so a stuck consumer pins only its own slots and cannot consume a
  peer's budget in a competing group
  (`crates/ironbus-server/src/session.rs`, `Session::grant`).
- **Resource exhaustion via disk.**
  *Mitigated (bounded, not unlimited).* The durable-log byte cap
  (`LogConfig::max_total_bytes`, `0` = unlimited default) sheds an over-cap produce
  with the non-fatal `StorageError::AtCapacity` (drop-new), surfaced to the
  producer as a stable `at capacity` reply, the connection staying open
  (`handle_pub` in `session.rs`, #10). The consumer-safe retention reaper deletes
  whole old segments under size / age / count bounds, never one with messages that a
  consumer group has not confirmed yet
  (`crates/ironbus-server/src/engine.rs`, `Log::reap`, #13 / #80). The opt-in
  drop-oldest policy force-reaps the oldest segments, at the byte cap or on a full disk, to
  bound disk under sustained overload (#82). These bound disk growth; they do not authenticate the producer
  driving it.
- **A malicious or corrupt on-disk file.**
  *Mitigated for integrity (fail-closed), not for confidentiality or
  authenticity.* Every record's body is CRC32C-protected (plus an independent
  xxh3-64 over the same byte range for records at or above the 64 KiB threshold,
  #146), and the checkpoint file is CRC32C-protected with two alternating slots so
  a torn write reverts to the prior durable value rather than a torn one
  (`crates/ironbus-storage/src/checkpoint.rs`). Recovery scans the longest valid
  prefix and truncates a torn tail. Crucially, recovery is **bounded-loss
  fail-closed**: if recovery would drop more than the bounded-loss caps allow
  (per-event cap = 64 MiB; global cap = 1% of
  durable bytes, floored at the per-event cap), it returns
  `StorageError::ExcessiveRecoveryLoss` instead of silently accepting unbounded
  loss (`crates/ironbus-storage/src/loss.rs`, `check_recovery`, I3 / #120).
  A CRC is *not* a cryptographic integrity check: an attacker with write access to
  the data directory can craft a record that passes CRC. The CRC defends against
  bit-rot and torn writes, not a malicious file author.
- **A slowloris client.**
  *Mitigated.* The 30-second `CONNECTION_TIMEOUT` read/write timeout closes a
  connection that makes no progress before the login, in the middle of a request,
  or while an answer is written, bounding the slow-client hold on a connection-cap
  slot. A connected client can be silent for longer, but if it does nothing, it
  makes room once another connection was refused (`can_stay`, `server.rs`); the
  health endpoint uses a 5-second timeout
  and an 8 KiB request-line bound (`health.rs`).
- **Eavesdropping / tampering on the wire.**
  *Mitigated only with TLS*, which the released binaries do not have. See T2 and T3.

---

## Secure-defaults catalog

Each default below is something IronBus does today, mapped to the threat row it
addresses. This catalog only contains controls that actually run.

| Default (implemented) | Where | Mitigates |
| --- | --- | --- |
| The port is on `127.0.0.1:7777` by default. An address that other hosts can reach needs a login, and TLS or `--insecure-plaintext-wire` | `DEFAULT_ADDR` / `wire_bind_decision`, `crates/ironbus-cli/src/main.rs` | T2, T3, T4 |
| Connection cap (default 256), slot released on panic | `serve` / `ConnectionSlot`, `server.rs` | T7 (connection flood) |
| Per-source-IP connect rate limit (token bucket, bounded map + LRU eviction), global half-open cap, failed-auth lockout — all O(1)-bounded, clock-injected, pre-handler; `rejected_total{reason}` | `PreAuthGuard`, `preauth.rs`; `serve_inner`, `server.rs` (#633) | T6 (credential brute force), T7 (per-source flood) |
| 30 s without progress end a connection before the login, in the middle of a request, or while an answer is written; connected clients that do nothing make room once a connection was refused | `CONNECTION_TIMEOUT` / `can_stay`, `server.rs` | T7 (slowloris) |
| Frame length validated before allocation, hard 16 MiB + 64 KiB cap | `decode_frame_with_cap`, `frame.rs` | T7 (oversized-frame DoS) |
| Named-group cap (default 1024) + name validation (1 to 120 graphic-ASCII) | `validate_group_name`, `engine.rs`; `GroupLimit`, `engine/tenant_limits.rs` | T7 (group-name memory exhaustion, #240) |
| Named-stream cap (default 1024), in which each partition counts, and at most 4096 partitions per stream | `check_stream_cap` / `check_partition_cap`, `engine.rs` | T7 (memory, file-handle and disk exhaustion, #863) |
| Dedup producer-window cap (default 4096) with LRU eviction + 256-byte `producer_id`/`msg_id` caps | `DedupRegistry::make_room_for`, `dedup.rs`; `Session::handle_pub`, `session.rs` | T7 (distinct-`producer_id` dedup memory exhaustion, #33) |
| Per-consumer credit (message count auto-tunes 64 floor -> 2048 ceiling, RAM-bounded by the firm 8 MiB byte budget) bounds one connection's in-flight set | `Session::grant`, `session.rs` | T7 (one consumer starving peers, #65, #552) |
| Durable-log byte cap + drop-new shed; consumer-safe retention reaper | `Log` byte cap / `Log::reap`, `engine.rs` | T7 (disk exhaustion, #10 / #13) |
| Record body CRC32C (+ xxh3-64 for large records); CRC'd dual-slot checkpoint | `codec` / `checkpoint.rs` | T-file (bit-rot / torn write integrity) |
| Bounded-loss fail-closed recovery (refuse to exceed the loss cap) | `check_recovery`, `loss.rs` | T-file (unbounded silent loss, I3 / #120) |
| Health request line bounded at 8 KiB, 5s per-connection timeout, one response then close | `health.rs` | T7 (health-endpoint slowloris) |
| Release provenance (Sigstore attestation + SHA256), SHA-pinned CI actions, `cargo-deny` gate | SECURITY.md / `deny.toml` / CI | T9 (supply chain) |

---

## Accepted residual risks (recorded explicitly, not buried)

- **At-rest encryption does not defend a co-located key (T1).** If the encryption key
  is stored on or alongside the same disk that is physically stolen, the encryption is
  defeated. This is an accepted residual risk of any device-resident key: a co-located
  key is not a mitigation for device theft.
- **A CRC is not a cryptographic integrity check (T-file).** It detects accidental
  corruption and torn writes, not a malicious file author with write access to the
  data directory. Filesystem access to the data directory is, today, full access
  to the data.
- **Per-source pre-auth limits are bounded, so a wide spoofed-IP flood can churn
  the per-IP table (T6/T7).** The per-IP rate limit + failed-auth lockout now exist
  (#633) and are O(1)-bounded with least-recently-seen eviction; an attacker who
  rotates across more than `MAX_TRACKED_IPS` source IPs can evict and reset another
  source's bucket/lockout, but the GLOBAL connection cap and half-open cap still
  bound total concurrent unauthenticated work regardless.
- **Supply-chain compromise is reduced, not eliminated (T9).** Provenance and a
  minimal dependency surface lower the probability and aid detection; they do not
  make a malicious upstream crate impossible.

---

## Current security posture

**A released binary belongs on a host or in a network that you trust.** For other hosts it
always asks for a login, but it encrypts nothing, neither on the wire nor on the disk.

In a network that you do not trust:

- Encrypt the connections: with a proxy or a VPN in front of the broker, or with a build that
  has the `tls` feature.
- Send what brokers tell each other through a VPN, too. Those ports are never encrypted, and
  whoever reaches the one for links can read or write messages.
- Do not open `--health-addr` to it. That port has no login.

Everywhere:

- Treat the data directory as plaintext. Protect it with filesystem permissions and disk-level
  encryption supplied by the host, or use a build with the `encryption` feature and keep the key
  on another device.
- Without a login, every program on the host can use the broker, also on a loopback address.

The DoS and resource-exhaustion bounds (connection cap, slowloris timeout, frame cap, group cap,
per-consumer credit, disk cap and retention, bounded-loss recovery) make the broker robust against
accidental and some adversarial overload, but they do not substitute for a login or for
encryption.

---

## Security controls: implemented vs still-specified

Each control below maps to its tracking issue.

| Control | Status | Tracking issue |
| --- | --- | --- |
| Connection-scoped authentication; three authorization scopes (publish / subscribe / admin), specified in [AUTHENTICATION.md](AUTHENTICATION.md) | **IMPLEMENTED** (opt-in; pinned at the `Connect` handshake) | #631 |
| Pre-auth DoS defenses (per-source rate limits, half-open caps, failed-auth backoff / lockout) | **IMPLEMENTED** | #633 |
| Secret handling and redaction, the structured security audit-event stream, fail-closed on unsafe secret-file permissions. Specified in [SECRETS.md](SECRETS.md). | **IMPLEMENTED** | #109, #635 |
| TLS 1.3 for the connections of clients, and client certificates. Specified in [TRANSPORT.md](TRANSPORT.md). | **IMPLEMENTED in builds with the `tls` feature**, which the released binaries are not. Not implemented for the ports between brokers | #766 |
| Optional at-rest AEAD encryption, specified in [AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md) | **IMPLEMENTED in builds with the `encryption` feature**, which the released binaries are not, for the default stream and named ones of a single broker, with a key from a file. Missing: everything else that the broker stores, changing the key, and keys from a passphrase or a secure element | #780, #1173 |
| Security epic that ties the above together and the edge threat model this document realizes | Design parent | #18 |

The mapping is intentionally bidirectional: every "not mitigated today" row in
the threat table names the issue that will mitigate it, and every issue here
traces back to the threat rows it closes, so a later security PR can show its
mitigation lands against a specific threat and a reviewer can see at a glance
which threats are still open.
