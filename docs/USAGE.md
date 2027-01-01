<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# IronBus usage guide

This guide covers running the `ironbus` binary as it exists today: a single durable
queue, a producer and consumer over a small length-framed TCP protocol, and loopback
health and metrics endpoints. It documents the implemented subset; the design backlog
lives in the GitHub issues, and the README holds the broader vision.

## Install (a released binary)

The quickest path on an edge device is the fail-closed installer, which downloads the static musl
binary that matches the host's architecture from a GitHub Release and verifies its SHA256 against
the release `SHA256SUMS` BEFORE installing it. It refuses to install on any download error, a
missing or mismatched checksum, or an unsupported platform, and it never `eval`s downloaded
content. It has no skip-verification override.

```sh
# Latest release, auto-detected arch:
curl -fsSL https://raw.githubusercontent.com/ELares/IronBus/main/scripts/install.sh | sh

# Pin a version, pick an install dir, and also verify the Sigstore provenance:
curl -fsSL https://raw.githubusercontent.com/ELares/IronBus/main/scripts/install.sh \
  | sh -s -- --version 2701.101.114 --bin-dir "$HOME/.local/bin" --verify-provenance
```

See [RELEASING.md](../RELEASING.md) for the full installer flags, the release assets
(`ironbus-<triple>`, `SHA256SUMS`, the SBOM, and the build-provenance attestation), and the manual
`sha256sum -c` / `gh attestation verify` verification commands.

## Build (from source)

IronBus is a Rust workspace. Build the `ironbus` binary from source:

```sh
cargo build --release -p ironbus-cli
# the binary lands at target/release/ironbus
```

CI also cross-compiles a static musl binary for `x86_64`, `aarch64`, and `armv7` on
every change (see the `musl build` jobs), so an edge deployment can ship one static
file with no runtime dependencies.

The untrusted-byte parsers (the record-frame decoder, the wire-frame decoder, the cursor
snapshot decoder, and the segment scanner) are continuously fuzzed by a cargo-fuzz harness
under `fuzz/`; a nightly CI job soaks every target under AddressSanitizer. See
[`fuzz/README.md`](../fuzz/README.md) to run a soak locally.

> The broker (`ironbus serve`) is Unix only in v1: its on-disk storage uses positioned
> IO that the Windows path does not yet implement. `pub` and `sub` are cross platform.

## Run a broker

```sh
ironbus serve --data-dir /var/lib/ironbus
```

`serve` opens (creating if absent) the durable log under `--data-dir`, binds the wire
protocol on `--addr` (default `127.0.0.1:7777`, loopback only), and runs until the
process is signalled. A produce is synchronously durable: the offset is returned only
after the record is fsynced, so an abrupt termination never loses an acknowledged
publish. The consumer cursor is a separate, lagging checkpoint (see "Restart and
resume" below), so it is NOT fsynced on every ack.

| Flag | Default | Meaning |
|------|---------|---------|
| `--data-dir <dir>` | required | The directory holding the segmented log and the cursor checkpoint. |
| `--addr <host:port>` | `127.0.0.1:7777` | The wire-protocol listen address. |
| `--max-connections <n>` | `256` | Connection cap; a flood cannot spawn unbounded threads. Must be at least 1. |
| `--checkpoint-interval <n>` | `1024` | At most this many messages may be redelivered after an abrupt crash; the cursor is also flushed on a clean disconnect. A lower value persists the consumer cursor more eagerly at the cost of more checkpoint writes. |
| `--max-deliver <n>` | `5` | Delivery attempts a message gets before it is dead-lettered (parked). Must be at least 1. |
| `--allow-unlimited-deliver` | off | Value-less opt-in that permits `--max-deliver 0` (unlimited delivery, never dead-lettered), with a startup WARN. Without it, an unlimited `--max-deliver` is rejected as a usage error. |
| `--backoff-ms <a,b,c>` | `100,500,2000,10000,30000` | A comma-separated per-attempt nack/redelivery backoff schedule in milliseconds, indexed by attempt and clamped to the last entry, applied when a nack carries no explicit `--delay-ms`. A single `0` disables backoff. |
| `--max-in-flight <n>` | `1024` | The per-group max-ack-pending window: at most this many messages may be leased above the committed cursor at once. Must be at least 1. |
| `--consumer-credit <n>` | `2048` | The per-connection un-acked message credit CEILING (#552): the most messages one connection may EVER hold un-acked. The window AUTO-TUNES from a 64 floor toward this ceiling as the consumer keeps draining (so a fast consumer is not pinned at 64/RTT) and backs off under backpressure. The effective per-fetch credit is the smaller of the current auto-tuned window, the byte budget, and the per-group `--max-in-flight` window. Must be at least 1. |
| `--consumer-credit-bytes <n>` | `8388608` (8 MiB) | The per-connection un-acked byte budget (key plus headers plus payload), the RAM-side companion to `--consumer-credit`; `0` means unlimited. A single message larger than the whole budget is still delivered when nothing is in flight, so it never wedges. |
| `--max-segment-bytes <n>` | `67108864` | The soft per-segment size cap (64 MiB). A quarter of `--max-total-bytes` applies if that is less. Must be at least 4096 (smaller caps proliferate segments). |
| `--max-total-bytes <bytes>` | `0` (unlimited) | The hard durable-log byte cap. At or over it, a produce is rejected (drop-new shed) with an `at capacity` error, unless `--disk-full-policy` is `drop-oldest`. See "Bounding disk use" below. |
| `--min-free-bytes <bytes>` | a twentieth of the disk, at most 64 MiB | How much of the disk stays free. The disk is full for a produce that needs some of it. See "Bounding disk use" below. |
| `--daily-write-budget-bytes <bytes>` | `0` (off) | How much the broker may write to its disk on one day (UTC), for flash storage that wears out. Then it refuses new messages until midnight. See [EDGE_TUNING.md](EDGE_TUNING.md#a-budget-for-each-day-118). |
| `--max-retained-bytes <bytes>` | `0` (off) | Size-based retention: reclaim whole old SEALED segments, once every group has committed past them, while the durable log exceeds this many record bytes. See "Bounding disk use" below. |
| `--max-age-ms <ms>` | `0` (off) | Time-based retention: reclaim a fully-consumed sealed segment once its newest record is older than this many milliseconds. See "Bounding disk use" below. |
| `--max-messages <n>` | `0` (off) | Count-based retention: reclaim oldest fully-consumed sealed segments once the total durable record count exceeds this bound. See "Bounding disk use" below. |
| `--compact` | off | Only keep the last message of each key, and all messages without one, whether or not they were read. For topics where only the current value of each key matters. See [COMPACTION.md](COMPACTION.md). |
| `--max-groups <n>` | `1024` | Cap on the number of live work-groups; a new named group past the cap is rejected (the default group is exempt and never counted). `0` means unlimited. |
| `--disk-full-policy <drop-new\|drop-oldest>` | `drop-new` | What happens to a produce for which its stream has no room, because it is at `--max-total-bytes` or the disk is full: `drop-new` sheds it (preserving older data); `drop-oldest` force-reaps the oldest sealed segments of the stream to make room, then accepts it. See "Bounding disk use" below. |
| `--storage <disk\|memory>` | `disk` | The storage backend. `disk` is the durable on-disk store under `--data-dir`. `memory` (opt-in, Unix-only like all of `serve`) runs the same engine entirely in RAM: no files, no fsync, NO power-loss or restart durability (a clean stop or crash loses every acked message; a restart revives an EMPTY broker). It refuses to boot without the dedicated `--ephemeral-loss-ack` consent flag and an explicit `--max-total-bytes` above 0 (the RAM bound; the cap meters stored, post-compression bytes), and `--data-dir` must be absent. The startup banner states the ephemeral contract and the materialized-config line says `storage=memory`. All streams share `--max-total-bytes`, and dead letters are not stored: see "Memory mode" below. |
| `--key-shared-group <name>` | none | Repeatable: declares a named competing group that runs in `key_shared` ordering, so a record's key routes to one live member and same-key records keep their order while the group drains in parallel across keys. Pass once per group. |
| `--broadcast-group <name>` | none | Repeatable: marks a NAMED group BROADCAST (a group-of-one that sees every record in order), so it accepts the `cumulative-ack` verb. The group must be named: the default/empty group cannot be broadcast (`--broadcast-group ""` is a startup usage error). Mutually exclusive with `key_shared`. Pass once per group. |
| `--visibility-timeout-ms <n>` | `30000` | How long a delivered message stays in flight before it may redeliver. Must be at least 1. The lease hard cap is the larger of 5 minutes and this. |
| `--dedup-max-ids <n>` | `100000` | The count bound on each per-producer effectively-once dedup window: the most `(msg_id, offset)` entries one producer keeps before the oldest is evicted. Dedup is OFF until a producer opts in by sending a `msg_id`; this only sizes the window when it does. Floored to 1. See "Effectively-once dedup" below. |
| `--dedup-window-ms <ms>` | `120000` (2 min) | The time bound on each per-producer dedup window, in milliseconds of monotonic time: an entry older than this is evicted regardless of the count bound. `0` disables the time bound (only the count bound applies). |
| `--dedup-max-producers <n>` | `4096` | The cap on the NUMBER of distinct per-producer dedup windows. The `producer_id` is wire-supplied, so this bounds the TOTAL dedup memory: a fresh `producer_id` over the cap evicts the least-recently-active window (an approximate LRU), so a flood of distinct ids cannot grow RAM without bound. Floored to 1. It also says how many producers with [numbered messages](#numbered-messages-no-duplicates-after-a-crash-opt-in-638) each stream remembers; all streams together remember 4 times as many. |
| `--health-addr <host:port>` | off | If set, also serve the health and metrics HTTP endpoints on this loopback port. |

For the exhaustive flag map (value types, every default cited to its `main.rs` constant, and
the validation rules), see the complete CLI reference in [`CLI.md`](CLI.md).

### Durability across platforms

A produce is acknowledged only after its record clears a true write-barrier to the
storage device, so an acknowledged offset means the bytes will survive a power cut. How
that barrier is issued depends on the platform, and IronBus relies on the standard
library to issue the right one:

| Platform | Durable-sync barrier |
|----------|----------------------|
| Linux (the production target: static musl on ext4 or f2fs) | `fdatasync(2)` / `fsync(2)`, true device write-barriers. |
| macOS and iOS (developer and CI targets) | `fcntl(fd, F_FULLFSYNC)`, which flushes the drive's volatile write cache to permanent storage. A plain `fsync(2)` on Darwin does NOT issue that flush, so the standard library uses `F_FULLFSYNC` for both `sync_data` and `sync_all`, and IronBus relies on exactly that. |
| Windows | Not a v1 broker target; `pub` and `sub` run, but `serve` does not. |

IronBus does not silently downgrade the barrier. If a filesystem cannot honour
`F_FULLFSYNC`, the sync surfaces an error, the log writer freezes (`/readyz` reports
`503`), and the broker stops acknowledging rather than letting an ack outrun a real
flush. Production durability targets Linux musl; macOS is supported for development and
CI, where the `F_FULLFSYNC` barrier still applies.

### Bounding disk use

By default the durable log spills to disk without bound: it grows as fast as producers
publish, and nothing is reclaimed. Four `serve` flags bound that growth. They are off by
default (each defaults to `0`), so an existing `serve` is unchanged until an operator opts
in. The model is spill, then shed, with retention draining behind it:

- The log spills to disk by default (no cap).
- `--max-total-bytes <bytes>` is the hard byte cap (the drop-new shed). When the durable
  log is at or over it, a produce is rejected before any write: nothing is appended, no
  offset advances, and the producer is told promptly with an `at capacity` error rather
  than a silent drop or a hang. The writer stays live, so a later produce succeeds once
  retention frees space. `0` (the default) means unlimited. **Set one of the retention
  bounds below too**, for example `--max-retained-bytes` to the same value. Without any,
  nothing is ever deleted, and a full log refuses every message from then on, even if all
  others have been read. The broker warns about that at the start.
- Retention reclaims space as consumers drain. The three retention bounds are
  `--max-retained-bytes <bytes>` (reclaim while the log exceeds this many durable record
  bytes), `--max-age-ms <ms>` (reclaim a segment whose newest record is older than this
  many milliseconds), and `--max-messages <n>` (reclaim while the total durable record
  count exceeds this bound). Each is `0` = off by default; they compose, so a segment is
  reclaimed if ANY enabled bound trips.
- The broker looks for old messages after each message that is published, and every few
  seconds also without one. With `--max-age-ms`, it starts a new segment in time, so a
  message goes at most about an eighth of that time later than it could.

Retention is consumer-safe: it never deletes a record a consumer still needs. The
reclaim unit is a whole sealed segment, never a partial one and never the active
segment. So that there are some in a full log, a segment takes at most a quarter of
`--max-total-bytes`, even if `--max-segment-bytes` is larger.
A segment is reclaimed oldest first, and only once every TOUCHED consumer group
has committed past it, so the slowest consumer's records are never reaped. A group is
touched once it has ever seen any consumer interaction (a poll, ack, nack, term, or
progress; for a named broadcast group, a cumulative ack) or has a durable
cursor or attempts checkpoint from an earlier run. Pausing a group does not touch it.
A group that has consumers counts, too, also before one of them asks for messages. If they
all leave before that, the group does not count any more.
The structural default group (the unnamed wire group) of a deployment that only consumes
through NAMED groups stays untouched, so it does not hold every retention bound at
offset 0 forever (#424). The moment anything consumes through the default group it gets
the full slow-consumer protection. When somebody consumes through a group for the first time,
the broker writes down at once that there is such a group. So the protection is still there after
a restart or a crash, also if the group has not confirmed anything yet.
A consumer that first arrives after older records were reaped resumes
at the oldest retained record with a one-time truncation notice. An idle-evicted group
(`--group-idle-evict-ms`) keeps its protection: its durable position pins the floor as a ghost
until the group returns or an explicit unsub releases it (#432), so memory reclaim never
silently weakens retention protection (the opt-in drop-oldest force-reap still ignores the
floor, ghost or live). The unsub release is in-memory only: the durable checkpoint is never
deleted, so a restart resumes the renounced group as a live consumer at its old position,
re-pinning the floor until it drains or is unsubscribed again.

The DEFAULT disk-full policy is drop-new: when the byte cap is hit, IronBus sheds the
new produce, it does not delete old acknowledged records. The opt-in
`--disk-full-policy drop-oldest` instead force-reaps the oldest sealed segments of the same
stream to admit the new produce; a consumer whose records were force-reaped sees a one-time
truncation notice and resumes at the oldest record still present. A partition or a priority lane
only makes room in itself. With `--storage-mode shared-wal`, all named streams share one log, and
lose its oldest records together.

The byte cap does not look at the free space of the disk, but `--min-free-bytes` does. By default,
messages leave a twentieth of the disk free, at most 64 MiB. The broker refuses a message that
needs some of that space with the same `at capacity` error, and takes messages again once there
is enough. Consumers can go on meanwhile. It does the same if others fill up the disk
completely. Only on NFS before 4.2, a stream can stop instead, until the broker is restarted. So can
the default stream on Btrfs, ZFS and FUSE, if a quota runs out that the file system does not subtract
from the free space.

With `--disk-full-policy drop-oldest`, the broker makes room on a full disk as at the byte cap. It
stops doing so while that does not help, because another program or a snapshot has the space, and
refuses messages then ([WAL.md](WAL.md#when-the-disk-itself-is-full)). The messages of transactions
are treated like all others.

The relevant metrics on `/metrics` are `ironbus_produce_rejected_total` (produces shed),
`ironbus_segments_reaped_total` (segments reclaimed by retention) and
`ironbus_segments_force_reaped_total` (segments that drop-oldest has deleted).

### Groups that nobody uses any more

Retention keeps the messages that a consumer group has not confirmed, because its consumers may
come back. If they never do, nothing is deleted any more, and the group takes up one of the places
that `--max-groups` allows. An application that makes a new group each time it starts leaves one
behind every time.

- Such an application should use ephemeral groups
  ([CONTRACTS.md](CONTRACTS.md#ephemeral-consumer-groups-771-v2-m1)). They go with their last consumer.
- For all others, the broker cannot know whether somebody comes back. `--group-expiry-ms <ms>` says
  how long it waits: it removes a group that nobody has used for so long, also from the disk. By
  default (`0`), it never does.
- `ironbus group rm` removes a single group while the broker is stopped ([CLI.md](CLI.md)).

A group is in use as long as it has consumers, even if they do nothing, as long as it is paused, and
whenever somebody asks for its messages or settles one. The broker does not know the consumers of
partitions and priority levels, so there a group has to be paused, or read. The groups of
`--broadcast-group` never expire.

If a consumer comes back too late, its group begins anew with the first message that is still there. So
it gets some messages again that it has confirmed, and others may be gone. The time should therefore be
longer than the longest break that a consumer makes, for example a job that runs once a month. The
disk does not say when a group was used last. So the time begins anew when the broker starts, and when
a stream is opened again that was closed because of `--max-open-streams`.

The broker logs each group that it removes, and how far it was ([METRICS.md](METRICS.md)).

### Memory mode (`--storage memory`)

The opt-in ephemeral backend (#443) runs the SAME engine entirely in RAM:

```sh
ironbus serve --storage memory --ephemeral-loss-ack --max-total-bytes 67108864 \
  --max-retained-bytes 67108864
```

The last option lets it delete messages that have been read, before the 64 MiB are full.

**When to use it.** Hot-path fan-out, spill-to-RAM buffering, and test rigs where flash wear
or fsync latency is the binding constraint and the data is reconstructible from a live
source. On the measured edge baseline (#443), an SD card costs 9.0 ms per fsync at about
50 msg/s with roughly 70 KB of physical flash writes per 256 B message; RAM-backed storage
runs about 0.5 ms per publish at 92 msg/s and writes nothing to flash at all. If the device
must survive a reboot with its queue intact, memory mode is the wrong tool; consider the
disk backend on a tmpfs mount instead (see [`EDGE_TUNING.md`](EDGE_TUNING.md), which also
explains when plain tmpfs is the better trade).

**The loss contract.** A clean stop or a crash loses EVERY acknowledged message; an ack
survives a connection drop and an engine hiccup, never a process exit. That is why boot is
fail-closed three ways: the dedicated `--ephemeral-loss-ack` consent is required
(`--async-loss-ack` does NOT cover it; that flag consents to a relaxed fsync schedule on a
DURABLE store, a different contract), `--max-total-bytes` must be set above 0 (the RAM
bound; in RAM an unbounded log OOMs the device instead of filling a disk), and `--data-dir`
must be absent (no on-disk state exists, so a path would only LOOK durable). The startup
banner restates the contract on every boot and the materialized-config line says
`storage=memory`.

**Introspection is live-only.** A memory broker leaves NO data directory, so the offline
verbs (`peek`, `dump`, `scrub`, `repair`, `admin consumer-reset`, `admin dlq-redrive`,
`migrate`) have nothing to inspect after it exits, ever. While it runs, `/healthz`,
`/readyz`, `/metrics`, `/admin` (with `--enable-admin`), and `ironbus top --addr` work
unchanged; plan any debugging or alerting around those.

**Restarts revive an EMPTY broker.** Under a supervisor (the packaged systemd unit's
`Restart=on-failure`, a container orchestrator's restart policy), a crashed memory broker
comes back with offset 0 and no records: consumers resume from a clean slate, not from
where they left off. Pair memory mode with consumers that tolerate replay-from-live (they
re-subscribe and continue from whatever is published next) and with producers that can
re-publish or afford to lose the in-flight window. Within one process lifetime the normal
semantics hold: group cursors, redelivery and `MaxDeliver` behave exactly as on disk.

**All streams share the memory.** On a disk, `--max-total-bytes` is a limit for each stream. In
memory mode, it is one for the messages of all streams, partitions and priority levels together,
and for those of open transactions. When it is reached, the broker refuses messages with the
`at capacity` error.

- With `--max-retained-bytes`, the broker deletes messages that every group of their stream has
  confirmed. If a stream has no group yet, that is true for all of its messages. As on a disk, it
  does so when a stream has more than this. In memory mode, it also does so when less than an eighth
  of the memory is free, and begins with the largest stream then. Set it to the same value as
  `--max-total-bytes` if there is no reason for less.
- With `--max-age-ms` or `--max-messages` alone, it only deletes what they allow, even if the memory
  is full. Without any of the three, it deletes nothing.
- With `--disk-full-policy drop-oldest`, the largest stream loses its oldest messages, whether or not
  they have been read. That can be another stream than the one that needs the room.
- The broker needs some memory besides, so that it can go on when the messages have taken all of
  theirs. That is a twentieth of `--max-total-bytes`, but at least 128 KiB and at most 64 MiB, and
  with `--compact` one segment more.

**Only what this broker needs is stored.** There will be no other one that could read the rest:

- Dead letters can only be read while the broker is stopped, so they are not stored. The broker
  counts them (`ironbus_dead_lettered_total`), and the group goes on. This is also true for the
  targets of `--dead-letter-exchange`.
- The positions of the groups stay in memory as long as the broker runs, so `--group-idle-evict-ms`
  has no effect. `--group-expiry-ms` still removes groups that nobody uses.

What each setting does in memory mode is in [`CLI.md`](CLI.md).

## Produce

```sh
ironbus pub --addr 127.0.0.1:7777 --key orders "hello"
# prints the assigned durable offset, e.g. 0
echo "from stdin" | ironbus pub
ironbus pub --stream orders "hello"        # to a named stream, which is created if it is not there
ironbus pub --subject orders.eu "hello"    # to the stream that this subject belongs to
```

`pub` connects, appends one message, and prints its assigned durable offset. The
payload comes from the argument, or from stdin if the argument is omitted (an empty
input publishes an empty message, which is a valid record). The offset is returned only
after the record is fsynced, so a printed offset means the message is durable, unless the broker has
a relaxed [durability level](DURABILITY.md).

### Effectively-once dedup (opt-in, #33)

A producer can request effectively-once delivery by attaching a `msg_id` to a publish
(via the client library's `produce_dedup`, or `publish_to_dedup` and `publish_subject_dedup`
for a named stream; the `pub` CLI sends no `msg_id`, so it never
dedups, and behavior is unchanged). When a `msg_id` is present the broker keeps a bounded
window of `(msg_id -> offset)` for each producer of a stream and:

- A `msg_id` it has NOT seen within the window is a fresh produce: it is appended and
  acked with the assigned offset (`duplicate = false`).
- A `msg_id` it HAS seen within the window is a BENIGN dedup hit: the broker returns the
  ORIGINAL offset with `duplicate = true` and `rc = 0` (NEVER an error) and appends no
  second copy, so an idempotent retry over a lossy link does not loop or double-store.

The window is bounded by BOTH a count (`--dedup-max-ids`, default 100k) AND a time bound
(`--dedup-window-ms`, default 2 min, on the MONOTONIC clock, so an NTP step never
mis-expires it), whichever is hit first. A republish OUTSIDE the window creates a new
offset and is delivered again, so consumers must stay idempotent regardless. Dedup keys on
`msg_id` ONLY, never the body. A producer may also carry a stable `producer_id` and a
monotonic `epoch`: a HIGHER epoch fences an older zombie session reusing the same
`producer_id`. The window is SESSION-scoped (in-memory) and lost on broker restart; numbered
messages (below) are not.
The `ironbus_dedup_hits_total` and `ironbus_dedup_out_of_window_total` metrics expose the
hit and out-of-window rates.

The TOTAL dedup memory is hard-bounded: the number of distinct producer windows is capped at
`--dedup-max-producers` (default 4096) with least-recently-active LRU eviction (a flood of
distinct, attacker-chosen `producer_id`s cannot grow RAM without bound), and the `producer_id`
and `msg_id` are each capped at 256 bytes (an oversized id is rejected with a typed error, the
connection stays open). The worst-case bound is `max_producers * max_ids * per_entry`; see
[RAM_BUDGET.md](RAM_BUDGET.md) for the arithmetic and the edge-safe knob values.

### Numbered messages: no duplicates after a crash (opt-in, #638)

A producer that also needs this after a restart or a crash of the broker numbers its messages:
`PubDedup::seq` in the Rust clients, `Dedup.Seq` in the Go client. It needs a `producer_id` that
stays the same, and an `epoch`; the `msg_id` does not count then. The first message can have any
number, and each one after it has the next. The broker

- stores the message with the next number (`duplicate = false`),
- answers an earlier number with `duplicate = true` and stores nothing. The offset is that of
  the last message of this producer,
- refuses a number after a gap (`ERR_OUT_OF_ORDER_SEQUENCE`) and says which one is next, or is the
  first one that a power failure can have taken,
- refuses an older epoch (`ERR_PRODUCER_FENCED`). A higher one starts with any number again.

So a producer that gets no answer connects again and sends everything that is not confirmed
again, in the same order and with the same numbers. Then each message is in the log once, also if
the broker was killed in between. If the power has failed while the disk was writing, none is
missing either, but a few of those that are sent again can be there twice: the disk can have a
message, but not the one in front of it, and then the broker stores both again, so that they are in
the right order.

A producer can leave numbers out if it says so: the next message names the number of the one
before it (`Destination::After` for `publish_window` in the Rust clients, `Outgoing.After` for
`ProduceWindowTo` in the Go client). So a program can copy a stream to another broker, and take the
offsets of the messages as their numbers. [`ironbus link`](LINKS.md) does that. Where messages were
deleted, there are no numbers, and the other broker still notices if a message is missing. A
program of your own should also ask for the id of the
stream's history each time it has connected (`stream_history` in the Rust clients, `StreamHistory` in
the Go client). If that is another one, the offsets mean other messages now, for example because the
broker was restored from a backup ([CONTRACTS.md](CONTRACTS.md#which-message-an-offset-means)).

This works on the default stream and on named streams (`publish_to_dedup` and
`publish_subject_dedup` in the Rust client, `ProduceToDedup` and `ProduceSubjectDedup` in the Go
client). A producer counts its messages separately for each stream. In streams with partitions or
priority levels, and in all named streams with `--storage-mode shared-wal`, the broker does not find
the numbers again after a restart yet: a message that is sent again then is stored a second time.
The other limits are in [CONTRACTS.md](CONTRACTS.md#pubbody-wire-body-of-pub).

## Consume

```sh
ironbus sub --addr 127.0.0.1:7777 --max 10 --ack
ironbus sub --stream orders --group workers --ack        # a named stream
ironbus sub --subject 'orders.*' --group europe --ack    # only the messages with such a subject
ironbus sub --stream orders --follow                     # look at a stream, and wait for more
```

The default stream has a group without a name, which `sub` uses if there is no `--group`. Named
streams have none. There, `sub` reads with a group of its own then, which starts with the first
message and is gone when the command ends. So it changes nothing for the other groups.

`sub` fetches up to `--max` messages (default 10) and prints one line per message:

```
#0 gen=0 key=orders payload=hello
  ack committed
fetched 1 message(s)
```

With `--json`, each line is a JSON object ([`sub` output](CLI.md#sub-output)).

The `gen` is the lease fencing token; it must be carried back on the acknowledgement.
Pass `--group <name>` to consume as a named work-group instead of the default cursor
(see "Consumer groups" below).
At most one disposition applies to the whole fetched batch:

| Disposition | Effect |
|-------------|--------|
| (none) | Peek: print only, do not commit. The messages stay leased and redeliver after the visibility timeout (30 seconds, or what `serve --visibility-timeout-ms` says). A peek still claims a lease, so it counts as a delivery attempt: repeatedly peeking without acking eventually parks the message at `MaxDeliver`. |
| `--ack` | Commit each message; it never redelivers. |
| `--nack [--delay-ms <n>]` | Requeue each message for redelivery. With `--delay-ms`, defer by that many milliseconds; without it, the broker applies its escalating backoff schedule (100 ms, 500 ms, 2 s, 10 s, 30 s by attempt). |
| `--term` | Drop each message without dead-lettering (an intentional discard). |

The wire protocol also supports `progress` (extend a lease while a consumer is still
working) and a keepalive `ping`, but those are library-only and not yet surfaced as
`sub` flags.

A consumer has the visibility timeout for each message. After that, another consumer of its group can
get the message. If it needs longer, it asks for more time with `progress`, for up to 5 minutes in all.
On a slow connection, it can take a while until all messages of an answer have arrived. So the broker
adds no more of them once half of the visibility timeout has gone by since the first ones, and the
consumer gets the others with its next request.
While it works, it need not send anything else to keep its connection
([CONTRACTS.md](CONTRACTS.md#how-long-a-client-can-be-silent)).

Acknowledgement is at-least-once: a message is redelivered until it is acked or termed,
and a stale token (the message already redelivered) is fenced, so a late ack cannot
commit an already-reprocessed message. A message that fails past the delivery cap
(`MaxDeliver`, default 5) is parked and surfaced on the metrics endpoint rather than
looping forever.

When the broker parks an offset as poison during a fetch, `sub` prints an in-band
advisory line so the consumer is not left silently never seeing it:

```
dead-letter offset=7 reason=max-deliver
```

The advisory is emitted alongside the deliveries in the same batch (the credit caps the
total of deliveries plus advisories), so a consumer that polls a queue learns exactly
which offsets were dropped past `MaxDeliver`.

A producer can send messages that are compressed already. One that nobody can decompress has a line
of its own, too, and does not count for `--max`:

```
unreadable: #8 gen=0 key=sensor-12: compressed stream is corrupt
```

`--ack` does not commit it, because nobody has read it. It comes again, and is parked in the end.
`--term` drops it.

## Restart and resume

Everything in this section describes the default disk backend. A `--storage memory`
broker (#443) has NO restart-and-resume story by contract: a restart revives an EMPTY
broker (see "Memory mode" above).

The durable log always survives a restart, so a fresh publish after restarting on the
same `--data-dir` continues at the next offset (the message bytes were fsynced at
produce time).

The consumer cursor is a lagging checkpoint, not a per-ack fsync. It becomes durable
when a consumer's connection closes cleanly (the disconnect flushes it) or after
`--checkpoint-interval` acks (default 1024), in whatever order they come. So a clean restart resumes
past acked messages, and a group gets only those again that it has not acked, however many gaps
there are between them. But an ABRUPT crash (a power cut or a kill) can redeliver up to
`--checkpoint-interval` recently-acked messages. This is safe at-least-once (a duplicate,
never a loss), and `--checkpoint-interval` is exactly the knob that trades that redelivery
window against checkpoint write amplification; a lower value (even `1`) persists the
cursor more eagerly.

Signalling the broker to stop is NOT an abrupt stop: `serve` installs a SIGINT/SIGTERM
handler that does a graceful shutdown. It stops accepting connections, flushes every
work-group's committed cursor, and exits 0, so a restart after a clean operator stop does
not redeliver already-acked messages even from a long-lived consumer that was still
connected. The graceful stop flushes the cursor only: there is no in-flight drain, so any
message that was leased but not yet acked when the signal arrived still redelivers after
the restart, which is the correct at-least-once behavior. The everyday `pub`/`sub` flow
also resumes cleanly because each short-lived `sub` connection closes and flushes its
cursor on disconnect.

SIGINT and SIGTERM stop gracefully. SIGHUP does not stop the broker: it
[reads the config file again](CONFIG.md#what-a-reload-does), and changes the limits for
retention, the policy for a full disk and the log level at once. For each other setting that has
changed in the file, it says that it needs a restart.

The per-message delivery-attempt count is ALSO durable, so `MaxDeliver` is a hard
guarantee across an unclean restart, not best-effort. Each group's in-flight
`{offset -> attempt}` map is checkpointed alongside its cursor (the default group to
`attempts.ckpt`, a named group to `attempts-<hex(name)>.ckpt`), on the same
`--checkpoint-interval` cadence and the clean-shutdown flush. A message delivered N-1
times that survives a crash resumes near attempt N (not reset to 1), so a poison record
reaches the dead-letter queue after at least `MaxDeliver` attempts TOTAL across restarts
(at most `MaxDeliver` plus the redeliveries since the last checkpoint). The count is durable
on the checkpoint cadence, so a crash between checkpoints replays only the un-checkpointed
tail, and a poison can no longer redeliver unboundedly across reboots. An edge
device that reboots often can no longer redeliver a poison record past its cap. A clean
ack clears the count, and the map is bounded by `--max-in-flight` per group (see
RAM_BUDGET.md). A torn or missing attempts checkpoint degrades safely to "resume at
attempt 1", the historical behavior, and never blocks startup.

## Consumer groups

The single durable log fans out to many named work-groups. Pass `--group <name>` to
`sub` to consume as that group; an empty (omitted) name keeps the default group, so
existing callers are unchanged.

```sh
# A broadcast consumer: its own group, so it sees every message.
ironbus sub --addr 127.0.0.1:7777 --group analytics --max 10 --ack

# A competing group: several members share one group name, so each message goes to
# exactly one member. Run more than one of these to split the work.
ironbus sub --addr 127.0.0.1:7777 --group workers --max 10 --ack
```

Each group has its own committed cursor and its own in-flight lease set over the shared
log, and every group advances independently: a broadcast group (used by one consumer)
sees every message, while a competing group (shared by several members) hands each
message to exactly one member. Group names are 1 to 120 graphic-ASCII bytes. The broker
refuses a subscription with another name, or if the stream already has `--max-groups` groups.

Per-group cursors are durable: each named group checkpoints to its own
`cursor-<hex(name)>.ckpt` file under `--data-dir` (the default group keeps `cursor.ckpt`),
so a group resumes past its acked messages after a restart instead of redelivering the
whole log from offset 0. The same `--checkpoint-interval` and clean-disconnect flush rules
from "Restart and resume" apply per group.

### Cumulative ack for a broadcast group

A group declared BROADCAST (a group-of-one that sees every record in order) can commit its
cursor up to an offset in ONE move with the `cumulative-ack` verb (ack-all-up-to-offset),
instead of acking each message. Mark the group broadcast at `serve` time, then commit:

```sh
ironbus serve --data-dir /var/lib/ironbus --broadcast-group analytics &
# ... produce and consume on the analytics group ...
# Commit the analytics cursor up to (exclusive) offset 100 in one call:
ironbus cumulative-ack --group analytics --up-to 100
```

`--up-to` is EXCLUSIVE (every offset strictly below it is acked). The broker validates it
against the durable head and the earliest-retained offset and rejects an out-of-range value;
a re-ack at or below the current commit is an idempotent no-op success. This verb is offered
ONLY for a broadcast group: a competing or `key_shared` group is hard-rejected (committing a
shared cursor past peers' still-in-flight messages would silently drop them).

A broadcast group is enforced as a true group-of-one: it accepts AT MOST ONE active
subscriber at a time, so a cumulative ack only ever commits past that single consumer's own
in-flight leases. A second concurrent SUB to a broadcast group is rejected, and marking a
group broadcast is refused if it already carries competing in-flight state. The slot frees on
UNSUB or disconnect, so a replacement consumer can take over.

`--broadcast-group` marks a NAMED group only: the default/empty group cannot be a broadcast
group (`--broadcast-group ""` is a startup usage error). The group-of-one subscriber cap binds
a named group's subscribers, but the default group's consumers reach it on the implicit default
subscription and never SUB a name, so the cap could never bind them; an uncapped broadcast group
would reopen the silent-drop path, so it is refused outright.

## Offline inspection

`peek` and `dump` decode a stopped broker's data directory with no server running, so you
can inspect what is durably stored without starting (or interfering with) the broker. They
read only up to the durable high-water mark and never mutate the directory.

```sh
# A bounded window of records (default 10), optionally from an offset.
ironbus peek --data-dir /var/lib/ironbus --from-offset 0 --limit 10

# Every record, one per line (NDJSON with --json).
ironbus dump --data-dir /var/lib/ironbus --json
```

Each record line carries the offset, the timestamp, the payload byte length, the key byte
length, the CRC status (always `ok`, since the reader only yields records that passed their
checksum), and the REAL stored codec (`none` for a raw-stored record; `lz4`, with a
`decoded=true` marker, for a record the wired write path compressed, #430):

```
offset=0 ts_ms=100 bytes=5 key_bytes=6 crc=ok codec=none
```

| Verb | Flags | Shows |
|------|-------|-------|
| `peek` | `--data-dir <dir>` (required), `--from-offset <n>`, `--limit <n>`, `--json` | A bounded window of records (default 10), from `--from-offset`. |
| `dump` | `--data-dir <dir>` (required), `--limit <n>`, `--json` | Every record, one per line (NDJSON with `--json`). |

Both mark, never hide, damaged records and a torn or corrupt tail: a trailing note (a
`{"loss":...}` object in `--json` mode) reports the offsets or the byte span and the reason, so
the holes are shown rather than silently skipped. The exit code is `3` then, except for a torn
tail alone. A clean directory prints no note. Both bound memory to one segment
at a time. The offline verbs are Unix only in v1, like `serve`.

The offline verbs only apply to the disk backend: a `--storage memory` broker (#443) keeps
no data directory, so there is nothing to peek, dump, scrub, or repair after it exits; its
only introspection is the live surface while it runs (see "Memory mode" above and the
offline-verb notes in [`CLI.md`](CLI.md)).

## Health and metrics

Start the broker with `--health-addr` to expose three loopback HTTP endpoints:

```sh
ironbus serve --data-dir /var/lib/ironbus --health-addr 127.0.0.1:9090
```

| Endpoint | Meaning |
|----------|---------|
| `GET /healthz` | Liveness: `200 ok` whenever the process is up. |
| `GET /readyz` | Readiness: `200 ready`, or `503` if the durable log writer has frozen. It goes on with `but` if a stream is missing, for example because its files are damaged, or if the disk has no space for more messages. |
| `GET /metrics` | Prometheus text exposition format. |

`/metrics` exposes the headline gauges and counters:

```
ironbus_group_consumer_lag{group=...}               messages that a consumer group has not confirmed yet (the headline lag signal)
ironbus_group_consumer_lag{group=...,stream=...}    the same for a group of a named stream
ironbus_flushed_offset        the end of the default stream
ironbus_in_flight             leased but not yet acked, in all streams
ironbus_writer_healthy        1 live, 0 frozen
ironbus_recovery_truncated_bytes  bytes lost in all logs, as found since the start (includes unfinished writes)
ironbus_last_dead_lettered_offset offset of the most recent dead-letter (-1 if none)
ironbus_fsync_duration_seconds histogram of how long it takes to sync a file with new messages
ironbus_produced_total        messages stored, in all streams
ironbus_delivered_total       deliveries handed out (a redelivery counts again)
ironbus_redelivered_total     deliveries that were a redelivery
ironbus_dead_lettered_total   messages parked past MaxDeliver (the drop signal)
ironbus_acks_total            commits via ack (a term commits through the same path)
ironbus_produce_rejected_total produces shed by the durable-log byte cap (see "Bounding disk use")
ironbus_segments_reaped_total segments reclaimed by consumer-safe retention
ironbus_segments_force_reaped_total segments force-reaped by the disk-full drop-oldest policy
ironbus_truncations_total      below-earliest truncations served to a consumer (the skip signal)
ironbus_truncated_records_total records skipped by those truncations
ironbus_damage_skips_total     times a group was moved past messages damaged on disk
ironbus_damage_skipped_records_total messages in those skips
ironbus_dedup_hits_total       benign opt-in dedup hits (a msg_id retry returned the original offset, no second copy)
ironbus_dedup_out_of_window_total dedup ids that aged out of the window (size the window if non-zero)
```

Every resilience event the broker sheds, drops, skips, dead-letters, truncates,
force-reaps, or loses on recovery increments a stable-named counter, so no
resilience event is ever silent. The full per-counter catalog, the
shed-vs-drop-vs-skip-vs-dead-letter taxonomy, and the frozen-taxonomy contract
are in [METRICS.md](METRICS.md).

For a ready-made **Grafana dashboard**, **Prometheus alert rules**, a scrape config,
and a row-by-row guide to what to watch (and what should stay flat zero), see
[MONITORING.md](MONITORING.md) and [`packaging/grafana/`](../packaging/grafana/).

## A complete example

```sh
# Terminal 1: run a broker with health endpoints.
ironbus serve --data-dir /tmp/ironbus-demo --addr 127.0.0.1:7777 --health-addr 127.0.0.1:9090

# Terminal 2: produce, consume, and observe.
ironbus pub --addr 127.0.0.1:7777 "first"     # prints 0
ironbus pub --addr 127.0.0.1:7777 "second"    # prints 1
ironbus sub --addr 127.0.0.1:7777 --max 10 --ack
curl -s http://127.0.0.1:9090/metrics | grep ironbus_group_consumer_lag
```

## Semantics contract and conformance vectors

IronBus pins its observable queue behavior as a STABLE contract so a client can rely on it and a
second implementation can be checked against it. Two pieces make it concrete.

STABLE error/signal codes. Every observable rejection or signal has a frozen, normative code (e.g.
`ERR_CUMULATIVE_ACK_NOT_ALLOWED` for a cumulative ack on a competing group, `ERR_ACK_NOT_OWNED` for
an ack on a lease you do not own, `OFFSET_TRIMMED` for a read below the retention horizon,
`ERR_PRODUCER_FENCED` for a stale producer epoch, `DUPLICATE` for a benign dedup hit). The full
table is in [CONTRACTS.md](CONTRACTS.md). The codes never change spelling, so you can branch on them.

The conformance vector suite (`crates/ironbus-server/tests/vectors/semantics.json`). This is a
language-agnostic, checked-in data file of input-sequence to observable-output cases covering
ordering, at-least-once redelivery, dedup hit and eviction, ack rejection with the named codes, key
routing, broadcast cursors, and trim. It is the executable spec: a Rust harness runs every vector
against the real engine and asserts the outputs match exactly, driven by an injected logical clock
(no real sleeps), so the suite is deterministic. The same vectors can drive an external client
harness over the wire to certify another implementation. See [CONTRACTS.md](CONTRACTS.md) for the
vector schema and the harness contract.

## Exit codes

Every verb follows one fixed scheme, so a script can branch on the code without parsing
output:

| Code | Meaning |
|------|---------|
| `0` | Clean. |
| `1` | Usage error (bad or missing arguments). |
| `2` | Not found: an offline verb's `--data-dir` does not exist (`peek` / `dump`). |
| `4` | Corrupt: an offline verb found the data directory structurally corrupt, distinct from a clean torn tail it can read past (`peek` / `dump`). |
| `5` | Broker unreachable. |
| `70` | Internal error (including an unsupported platform). |
