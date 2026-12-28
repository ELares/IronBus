# The WAL under load and the on-disk file lifecycle

This document describes how IronBus absorbs a sustained high write rate and how the
on-disk files are created, sealed, and retired. It is derived from and cross-checked
against the source (the README and the code are both canonical; where they differ the
code wins, and those divergences are flagged below).

It describes the behavior, not the bytes. For the exact on-disk record,
segment, checkpoint, and DLQ byte layouts see [CONTRACTS.md](CONTRACTS.md); for the
shared invariants (I1 to I8) and the canonical glossary see
[INVARIANTS.md](INVARIANTS.md). The two frozen storage decisions this builds on are
[ADR 0001 (the active segment is the WAL)](adr/0001-log-is-wal.md) and
[ADR 0002 (v1 never recycles a segment id)](adr/0002-segments-never-recycled-in-v1.md).

The code is in `crates/ironbus-storage/src/{log,segment,checkpoint,dlq,loss,naming}.rs`, the framing
of the records in `crates/ironbus-core/src/{format,codec}.rs`, and what the broker does with it in
`crates/ironbus-server/src/engine.rs`.

---

## The model: the active segment is the WAL

IronBus has no separate write-ahead log. The active log segment *is* the WAL
(ADR 0001). The log is a chain of segment files in one data directory; exactly one of
them, the highest-numbered, is the *active* segment that receives appends. Its
predecessors are *sealed*: each carries a footer and is never written again.

A publish is one append to the active segment:
`Log::append` (`log.rs`) frames the record through the codec, writes it at the active
segment's write position, and assigns the next monotonic offset and sequence number.
The record becomes durable only when `Log::sync` calls `fdatasync` on the active
segment file (`SegmentWriter::sync` -> `RandomAccessFile::sync_data`). The engine's
`Engine::produce` (`engine.rs`) does exactly this: append, then `log.sync()`, and only
then return the offset, so a producer's ack is post-fsync (invariant I2,
ack-implies-durable, in INVARIANTS.md). There is one append path and one durability
barrier, not two structures to reconcile on recovery. What exactly the broker promises,
the tests for it, and the levels that promise less are in [DURABILITY.md](DURABILITY.md).

Why one path: the only durable artifact is the log, so recovery is replay of the log
itself, not a WAL-versus-store reconciliation. The cost (and benefit) is that the
framing, checksum, and recovery path have to be exactly right, which is the work the
record format and crash-recovery pin down.

### Single-writer, via the append actor

The storage `Log` is single-writer by contract: one owner appends (invariant I8). In
the server that single logical writer is a dedicated APPEND ACTOR thread that owns the
`Engine` (`actor.rs`, #177). Connection handlers fan in over a bounded `sync_channel`
and send commands; they never lock the engine and never hold a lock across an
`fdatasync`. The actor GROUP-COMMITS a drained batch of produces with one `fdatasync`
covering the batch, then acks the whole batch (so a `PubAck` still follows the covering
sync, invariant I2). A produce parked in the actor's fsync no longer head-of-line-blocks
every connection: pings (and anything needing no engine state) are answered by the
handler without touching the actor. The earlier `Mutex<Engine>` design held the lock
across the fsync, which froze every connection on a stalled disk; that is removed.

---

## File classes and their lifecycle

These are the kinds of on-disk file in a data directory. Recovery discovers segments
by listing the directory and parsing names; there is no manifest (`naming.rs`: "the
directory of self-describing files is the authority, no manifest required").

### 1. The active `.log` segment

- Name: `seg-<16-hex-id>.log` (`naming::segment_file_name`), e.g.
  `seg-0000000000000000.log`. The id is fixed-width lowercase hex so lexicographic
  order equals numeric order.
- Layout: a 64-byte header, then a contiguous run of record frames. No footer yet.
- Created: on a fresh log (`Log::open` creates segment id 0), or on every roll
  (`Log::start_segment` creates the next id). Creation writes and `fdatasync`s the
  header, then `fdatasync`s the parent directory, so a freshly created segment survives
  a power loss right after creation.
- Lifecycle: it is the WAL. It is **never deleted**. The reaper loops only while a
  second slot exists, which structurally keeps the active (last) slot off the table
  (`Log::reap`, `Log::reap_oldest_forced`). This is the "active segment is provably
  never deletable" property from #135, and it holds in code.

### 2. Sealed `.log` segments (header + records + footer)

- Same name pattern; the difference is on-disk content: a sealed segment ends in a
  32-byte footer (`SegmentFooter`: segment id, last sequence, record count).
- Created: a segment is sealed during a roll (`Log::roll` -> `SegmentWriter::seal`):
  the footer is written and the file gets a full `fsync` (`sync_all`). The seal of the
  old segment completes *before* the new active segment becomes discoverable, so a
  crash in between is recovered by rolling forward.
- Read trust: a footer is trusted as a seal only when it is consistent with the body
  (the record region decodes cleanly up to exactly the footer, and the footer's
  `record_count` and `last_seq` match the recovered records). A footer that disagrees,
  or 32 trailing bytes that merely look like a footer, is not trusted and the segment
  is recovered as unsealed. A body-consistent footer naming a *different* segment id is
  a hard error (`SegmentReader::scan` / `scan_recovery`).
- Reaped: only sealed segments are ever deleted, and only as whole files (see
  [Retention](#retention-deleting-whole-sealed-segments)).

### 3. The cursor checkpoints (`cursor.ckpt`, `cursor-<hex>.ckpt`)

- `cursor.ckpt` holds the durable default work-group's committed cursor.
  `cursor-<hex>.ckpt` holds a named work-group's cursor, where `<hex>` is the
  lowercase-hex-encoded group name (`engine.rs`: `group_checkpoint_name`). The default
  uses `cursor.` (a dot), the named form uses `cursor-` (a dash), so the two never
  collide.
- Format: a fixed two-slot, CRC32C-protected, alternating-write file
  (`checkpoint.rs`). Each write goes to the slot the sequence number selects and is
  `fsync`'d; on recovery the higher-sequence slot whose CRC validates wins, so a torn
  mid-write slot is ignored and the previous value survives. The checkpoint may regress
  to an earlier value after a crash (which only redelivers already-processed messages,
  at-least-once safe) but never advances to a torn or invented one.
- Created: `cursor.ckpt` is created (and the directory fsynced) on `Engine::open` if
  absent. A named group's file is created lazily on its first checkpoint write.
- Deleted: only with their group. `ironbus group rm` removes a group, and with
  `--group-expiry-ms`, which is off by default, the broker removes those that nobody uses
  any more. The file of the default group always stays.
- Elsewhere: a named stream, a partition and a priority level have the files of their own
  groups in their own directories.

### 4. The resilience-counters checkpoint (`counters.ckpt`)

- `counters.ckpt` holds a durable snapshot of the resilience [counters](METRICS.md)
  (#98), so a restart resumes the operational history (produced, dead-lettered,
  reaped, truncated, etc.) instead of zeroing it.
- Format: the SAME fixed two-slot, CRC32C-protected, alternating-write file as the
  cursor checkpoints (`checkpoint.rs`), only with a slightly larger per-slot payload to
  hold the fixed set of `u64`s plus a version byte. The payload is `Counters::encode_snapshot`:
  a 1-byte version then the counters little-endian, decoded tolerantly so a short or
  trailing-padded payload never panics.
- Written: NOT on every counter increment (an fsync per produce/ack would kill
  throughput). It is snapshotted on the cursor-checkpoint cadence (`maybe_checkpoint`)
  and on the graceful-shutdown flush (`checkpoint_all_groups`). So the resumed counters
  are a monotonic **lower bound**: a crash loses at most the increments since the last
  snapshot, which observability tolerates.
- Recovery / safety: strictly an observability aid, NEVER correctness state. A torn or
  missing `counters.ckpt` recovers as all-zeros and never blocks `Engine::open` or
  affects the durable log, cursors, or DLQ. A counters write failure on the cadence is
  swallowed (lost history, never lost correctness); the explicit shutdown flush surfaces
  it but runs after the cursor flushes.
- Created: on `Engine::open` if absent (and the directory fsynced), exactly like the
  cursor checkpoint.
- Reaped: never deleted; a tiny fixed-size file overwritten in place.

### 5. The `dlq/` subdirectory (a second segmented log)

- The dead-letter sink (`dlq.rs`) is a *second* `Log` rooted at the `dlq/`
  subdirectory, so a poison record uses the exact same framed, CRC32C'd, recoverable
  segment format and is read by the same `SegmentReader` / `OfflineReader`. Inside
  `dlq/` you find the same `seg-<hex>.log` files (active and sealed).
- Created: lazily, on the first dead-letter (a message that exceeded `MaxDeliver`), or
  eagerly by `Engine::open` if the subdirectory already exists (so it is known which
  messages of which group are in it before the first poison can redeliver, and none is
  copied twice). A broker that never dead-letters never creates `dlq/`.
- Reaped: the DLQ log is opened with **no total-byte cap** (poison records are durable
  evidence and must not be shed). It is not on the produce-path retention loop, so in
  the shipped code the DLQ is not auto-reaped.

### 6. The `layout.meta` data-dir layout marker (#562)

- A small, durable, CRC32C-protected file at the data-dir root (`layout.rs`) that
  declares the on-disk **directory layout version** — where streams, cursors, and the
  DLQ live — *distinct* from the per-segment/record `FORMAT_VERSION`, which versions the
  frame ENCODING. The two version axes are orthogonal: one names the shape of the
  directory, the other the shape of a frame.
- Format: the same two-slot, CRC32C'd, alternating-write `Checkpoint` file the cursors
  use (`checkpoint.rs`). Its payload is a 4-byte magic (`IBDD`) plus a little-endian
  `u32` layout version. A torn slot fails its CRC and is ignored, exactly like a torn
  cursor.
- **Layout version 1** is today's layout. The log of the default stream `""` is in the
  data directory itself, with its files from above. All others are in
  [folders of their own](#the-folders).
- Created/checked: `Log::open` reads the marker before any recovery. **Absent** (a
  pre-marker data dir from before #562) is treated as layout v1 and the marker is
  written — a safe, idempotent upgrade, because an existing single-log deployment is
  byte-for-byte layout v1 (no segment, cursor, or DLQ byte changes). A **present v1**
  marker opens unchanged. A **present, fully-valid marker declaring a FUTURE version**
  fails closed with `StorageError::IncompatibleLayoutVersion` — a newer layout is never
  silently reinterpreted by an older binary, the same refuse-and-report discipline as an
  unknown `FORMAT_VERSION`. A **torn or corrupt** marker recovers as absent and is
  re-upgraded to v1, bounded to a single marker rewrite, so a bad marker never bricks an
  otherwise-valid data dir and never fabricates a future version.

### 7. The `cold-manifest.ckpt` tiered-storage manifest (#643, opt-in)

- Present ONLY when tiered storage (offload of cold SEALED segments to an object store) is
  enabled AND at least one segment has been offloaded; a broker that never offloads has a
  byte-for-byte unchanged data dir. It is a per-log file at the log's root.
- Format: the same two-slot, CRC32C'd, alternating-write `Checkpoint` file
  (`checkpoint.rs`, `ColdManifestCheckpoint`). Its payload is a 4-byte magic (`IBCM`), a
  `u8` version, a `u32` entry count, and fixed 53-byte entries — one per offloaded segment,
  carrying its id/base-offset/base-seq/record-count/max-timestamp/byte-length/CRC32C. See
  [CONTRACTS.md](CONTRACTS.md) ("Cold-segment manifest snapshot").
- Purpose: it records which SEALED segments are now REMOTE (offloaded), so a read can
  transparently fetch one back and recovery can splice the offloaded (oldest) prefix into the
  chain as PRESENT rather than tripping `SegmentChainBroken` on the absent files. It is the
  COMMIT POINT of an offload: **upload the object → fsync the manifest REMOTE → THEN delete
  the local file**, so a local segment is never unlinked before both its remote copy and its
  manifest entry are durable. On a reap of a remote segment the manifest entry is removed
  (fsync) first, then the object is deleted (no orphaned-object leak, no dangling pointer).
- Recovery is MANIFEST-AWARE: `Log::open` reads this manifest FIRST and PURGES any
  restore-on-access cache file for a REMOTE id (a `seg-<id>.log` a prior run re-materialized on a
  cold read is a process-lifetime, re-fetchable copy — never a chain anchor), so a partial or
  torn restore can never create a phantom gap before the splice.
- Load-bearing (like `reap.ckpt`/`bindings.ckpt`): a CRC-valid-but-undecodable manifest fails
  the open closed (`StorageError::ColdManifestCorrupt`); a torn slot regresses to the prior
  durable manifest.

### 8. The saved producers (`producers-0.ckpt`, `producers-1.ckpt`, #638, opt-in)

- Present ONLY if a producer has numbered its messages for the stream, or if a transaction was
  committed to it. They are next to the segments of the stream: in the data directory for the
  default stream, and in `streams/<hex(name)>/` for a named one. Streams with partitions or
  priority levels, and named streams in the shared WAL, do not have them.
- Purpose: they have the last number of each producer, so that the broker recognises a message
  that is sent again. They only shorten the start: each numbered message has its number with it
  in the log, so what is newer than the last save is read from there, also after a crash.
- Format: see [CONTRACTS.md](CONTRACTS.md) ("Saved producers"). It is NOT the two-slot file of
  the cursors: a save has no fixed length, so there are two files that take turns.
- Written: with the first numbered message, when the broker stops or closes the stream, when the finished segments
  behind the last save have at least four times its size, and before a segment is deleted that
  the last save does not cover. If that is not possible, the segment is deleted all the same,
  and the broker says so in its log.
- Reaped: never deleted, overwritten in place. Older versions had `producer-seq.ckpt` instead,
  which goes away with the next save.

Besides these there are the delivery counts of the groups (`attempts.ckpt`,
`attempts-<hex>.ckpt`), the subject bindings (`bindings.ckpt`), how far dead letters were put
back (`<target>-redrive.ckpt`), and a sparse time index for each finished segment
(`seg-<id>.tindex`), which can be built again from the segment. [CONTRACTS.md](CONTRACTS.md)
describes them.

### The folders

The broker makes a folder when it needs it for the first time. `<hex(name)>` is the name of the
stream in hexadecimal digits.

| Folder | What is in it |
| --- | --- |
| `streams/<hex(name)>/` | The log of a named stream, and what its groups have confirmed. With `--storage-mode shared-wal`, only the latter |
| `pstreams/<hex(name)>/p-<number>/` | The same for each partition of a stream |
| `prstreams/<hex(name)>/p-<number>/` | The same for each priority level |
| `shared-wal/` | The one log for all named streams with `--storage-mode shared-wal` |
| `dlq/` | Dead letters, next to the log that they come from. With `--dead-letter-exchange`, other names are possible |
| `txn/` | Transactions that are open, and the results of the last ones |
| `quarantine/` | Copies of what was damaged ([RECOVERY.md](RECOVERY.md), section 3.2) |
| `dicts/` | Dictionaries for the compression with zstd |
| `metaraft/`, `replicas/` | For a cluster |
| `geo/`, `leaf/`, `leaf-hub/`, `federation/` | Copies of streams from and for other brokers |

---

## Behavior under a high write rate

Under load three things keep the append path cheap and the file set bounded.

### Segment roll cadence

The active segment has a soft size cap, `LogConfig::max_segment_bytes` (default
64 MiB). `Log::append` rolls *before* appending when the active segment's write
position has reached the cap and it holds at least one record. The check is
at-or-over and before the write, so a segment may overshoot the cap by at most the last
record, and an empty segment is never rolled (an oversized record larger than the cap
still gets written, to its own segment). Rolling seals the old segment and starts a
fresh, higher-id one. Under sustained writes this produces a steady stream of fixed-size
sealed segments, each bounded by the cap.

`LogConfig::new` rejects a `max_segment_bytes` below a floor
(`MIN_MAX_SEGMENT_BYTES`, large enough to hold the header, the footer, and at least
two minimum records), so a too-small cap cannot silently fragment the log into
one-record segments.

### O(1) append accounting (the running totals)

The log keeps running totals so the per-append work does not grow with the number of
segments:

- `sealed_record_bytes`: the total durable record bytes across every *sealed*
  predecessor, advanced by the sealed segment's record region on each roll.
- `total_record_count`: the total durable record count across every segment, advanced
  on each append and decremented by a reaped segment's count on a reap.
- Each in-memory `SegmentSlot` carries the sealed segment's `record_count` and
  `max_timestamp_ms`, frozen from the writer's running totals at seal time (and
  recomputed identically at recovery).

So `durable_record_bytes()` (sealed total plus the active segment's live bytes) and
`durable_record_count()` are O(1) reads, and the byte-cap check, the count-retention
check, and the age-retention check never rescan the segment set. `max_timestamp_ms`
tracks the *maximum* (not the last) record timestamp, because producer timestamps are
not monotonic and the age reaper must know when *every* record in a segment has aged
out.

### Overflow: shed (drop-new) or drop-oldest, never spill-into-a-second-log

There is an optional hard cap on total durable record bytes,
`LogConfig::max_total_bytes` (default 0 = unlimited). When it is set and the log is at
or over it, `Log::append` rejects the produce with the non-fatal
`StorageError::AtCapacity` and writes nothing: no offset or sequence advances, and the
writer stays live (a later produce succeeds once retention frees space). A record on an
empty log is always written, so an oversized first record is not wedged out.

Only finished segments can be deleted, so the cap also limits their size. A segment is
finished at `max_segment_bytes` or at a quarter of `max_total_bytes`, whichever is less, but
not below 4 KiB. If a log at its cap still has more than a quarter of it in the active
segment (one large record is enough), `Log::housekeep` finishes that one, too.

Retention normally runs after a commit, and a full log gets no more commits. So on
`AtCapacity` the engine first runs the consumer-safe reaper and tries again, in every kind
of stream. If that is not enough, its disk-full policy decides
(`EngineConfig::disk_full_policy`, `engine.rs`):

- `DropNew` (the default): the rejection is final. The producer is told promptly via
  `AtCapacity`, the `produce_rejected` counter increments, and nothing is written. This
  is the "shed" half of the spill-then-shed policy. Durable topics use it (newest data
  is shed, older accepted data preserved).
- `DropOldest` (opt-in): `Log::drop_oldest` deletes the *oldest sealed* segment of the
  same log ignoring consumer-safety, until the append succeeds. No other log loses
  anything. The default stream, each named stream, each partition and each priority lane
  have a log of their own; streams in the shared log lose its oldest messages, whichever
  stream they belong to. If no sealed segment is left, because the active one could not be
  finished, it falls back to the drop-new rejection. A consumer
  whose records were force-reaped out from under it gets a one-time truncation signal
  on its next poll (see [recovery and truncation](#crash-mid-write-and-truncation)).
  Telemetry topics use it (freshest data matters most).

### When the disk itself is full

The cap does not look at the free space of the disk. But a log reserves the space for each
message before it accepts it ([PREALLOCATION.md](PREALLOCATION.md)). If there is none, or the
quota of the user is used up, it refuses this message with `StorageError::DiskFull`. It keeps
what it has, and goes on as soon as there is space again, without a restart. The producer is
told `at capacity`, as at the cap, and `produce_rejected` counts it. Consumers go on. A broker
that is started on a full disk behaves the same.

Before a message is refused, the engine makes room in its log as it does at the cap, with
retention and then, under `DropOldest`, by deleting the oldest segments. But another program or
a snapshot can have the space, and then this frees nothing. So that not all messages go for
nothing, `DropOldest` deletes none of them, and the message is refused,

- if all messages of the log together are smaller than what is missing,
- if the oldest segment of the log is in the cold store, and not on this disk,
- while it waits for the space of the last messages that it has deleted, from whichever
  stream, because less than half of that is free yet. That begins once it has been so for two
  segments in a row. After a minute the engine deletes another one, and each time that has not
  helped either, it waits twice as long. If a snapshot keeps everything, a busy broker thus
  deletes two segments at once, and one after 1, 3, 7, 15 and 31 minutes, and so on.

A file system can take a moment to free the space of a deleted file. Btrfs does it only every
30 seconds, unless somebody asks for it. So on Linux the engine asks (`syncfs`), and gives the
file system up to 100 ms before it refuses the message. ZFS cannot be asked like that, and can
take a few seconds.

If a log has only one segment, it has to start another one before it can delete that. If the disk
does not even have the space for this, the message is refused.

`DropOldest` counts for messages from producers. It deletes nothing to make room for a dead
letter, a message that is only prepared in a transaction, or the copies on a cluster node.

A log does not wait until the disk is completely full. `LogConfig::min_free_bytes` stay free, by
default a twentieth of the disk, but at most 64 MiB. So other programs can go on, and so can
the rest of the broker, which may use that space: positions of consumers, dead letters, the
metadata of a cluster, and compaction. ZFS counts what is written only every 5 seconds, so less can
stay free there while much is written. If others use that space up as well, or if the minimum is
`0`, the following applies:

- If the next segment cannot be started for want of space, every write tries that again.
- A consumer group whose position has been saved once can save it on a full disk, too, unless
  the file system is Btrfs or ZFS: they need new space even to overwrite something. The first
  time needs a new file everywhere. If a broker cannot save a position when it is stopped, it
  exits with `70`, and after the restart the group gets again what it has confirmed.
- On some file systems, only the write finds out that the disk is full. UBIFS and NFS before 4.2
  cannot reserve space, ZFS does not hold it, and Btrfs needs more to write a block again
  ([PREALLOCATION.md](PREALLOCATION.md)). There, a log writes each message before it accepts it when
  less than 4 GiB of the disk is free, even if it commits several together. So it can still refuse
  the message, and cuts off what the failed write has left in the file. Otherwise the next start could
  take that for a message that was accepted. If a quota runs out there that the file system does not
  subtract from the free space, the log of the default stream can still stop.
- Where no space can be reserved, the logs know nothing of each other's messages. They ask for the
  free space again after each MiB, so together they can use a little of what should stay free.
- NFS before 4.2 can accept data and fail to sync it, because the disk is full. Then the log stops
  until the broker is restarted, as after every failed sync, because nobody knows what is on the
  disk ([RECOVERY.md](RECOVERY.md) section 8.6).

### Back-pressure in v1

There is no producer stall in v1. `block` (stall the producer until space frees) is out
of scope; the `DiskFullPolicy` enum is `#[non_exhaustive]` so a later `block` variant
is not a breaking change, but it does not exist today. Back-pressure surfaces as the
explicit `AtCapacity` rejection (drop-new) or as forced reclamation plus a truncation
signal (drop-oldest), never as an unbounded queue or a hidden latency spike. The
consumer side has its own credit window (`max_in_flight` per group, `consumer_credit`
per connection), which bounds in-flight delivery but is not the write-path back-pressure
this document covers.

All this is about a full log. A publisher that is faster than the disk waits. Its connection
reads nothing more from it until there is room for its message in the queue to the thread that
writes the log ([RAM_BUDGET.md](RAM_BUDGET.md), section 2).

---

## Retention: deleting whole sealed segments

Retention is the cleanup pipeline: it frees disk by deleting whole old sealed segments,
never the active one and never part of a segment.

`Log::reap` (driven by `Engine::reap_for_retention` after each successful, durable
produce, and every few seconds also without one) deletes the oldest sealed segments under
three composable bounds
(`RetentionBounds`), each independently disabled with 0 and all 0 by default
(retention off):

- `max_bytes`: delete while the log's total durable record bytes exceed this.
- `max_age_ms`: delete a sealed segment whose *maximum* record timestamp is older than
  `now - max_age_ms`, i.e. every record in it has aged out. `now` comes from the engine
  clock seam, so the deterministic simulation drives it, never the host wall clock.
  With this bound, the active segment is finished once an eighth of `max_age_ms` (at least
  a second) has passed since it was started. Otherwise a stream with few messages would keep
  them until 64 MiB have come together. So a message is deleted at most about an eighth of
  `max_age_ms` later than it could be.
- `max_messages`: delete while the total durable record count exceeds this.

A sealed segment is eligible when *any enabled* bound says it should go, but eligibility
never overrides consumer safety. The reaper deletes a segment only if every record in it
is below the protect floor, which is what the slowest group has confirmed
(`Engine::first_needed`), so messages that a group still needs are never reaped. This also
counts for a group that has no consumer at the moment. A group that nobody has ever used, such
as the default one at first, needs nothing.

Crash-safety and accounting (the same for `reap`, `reap_to_size`, and
`reap_oldest_forced`): a segment file is only unlinked once the removal of the one before
it is durable, and a pass ends by making the last one durable. So a crash always leaves a
contiguous chain, whose non-zero start recovery accepts. The running byte/count totals are
decremented by exactly that segment's record region and count, so after any reap they
still equal a fresh reopen's recomputed values. Because ADR 0002 forbids recycling, a
reaped segment leaves a hole at the bottom of the id space; the id is gone for good.

Reaping comes after the commit, when the messages are durable, so a failure of it affects
neither them nor the producers. `Log::housekeep`, which the engine calls after each commit
to reap and to compact, returns the failure as part of its result. The broker logs it,
counts it in `ironbus_housekeeping_failures_total`, and goes on where it stopped after 10
seconds at the earliest.

### The disk-full drop-oldest primitive

`Log::reap_oldest_forced` is the `DropOldest` reclamation primitive: it force-reaps the
single oldest sealed segment *ignoring* consumer-safety, returning `None` when only the
active segment remains. It can delete records below a slow group's cursor; the engine is
responsible for surfacing the resulting truncation to that group.

`Log::drop_oldest` decides first whether that can make room for a given record, and finishes
the active segment if it is in the way. `SharedWal::drop_oldest` does the same for the shared
log, and writes the checkpoint first that keeps the positions of its streams.

### Optional key-based compaction (#337): the opposite of the reaper

The reaper deletes whole segments, by age, size or number, and never looks inside them.
Compaction looks inside: with `serve --compact`, which is off by default, the broker only keeps
the last message of each key, and all messages without one. It writes what is left of some
finished segments into a new one, with `version` 2, and then deletes the old ones. Each message
keeps its offset and its sequence number. So the offsets of the log get gaps, but none is ever
used twice (I5).

The new segment counts as soon as its folder has been synced, and a crash at any step leaves
either the old ones or the new one. There is no manifest: each compacted segment says which
offsets it stands for, and a start finds out from the files which ones count. The active segment
is never compacted, and retention always comes first.

The rules and all steps are in [COMPACTION.md](COMPACTION.md), the bytes in
[CONTRACTS.md](CONTRACTS.md), and what a start does in [RECOVERY.md](RECOVERY.md).

---

## Crash mid-write and truncation

### Torn-tail truncation on recovery

`Log::open` recovers the highest segment. If it is unsealed, recovery scans it
(`scan_recovery`, one record at a time so peak memory is one record)
and truncates a torn or unsynced tail back to the last record
(`set_len` to `valid_end`, then `sync_all`). Damaged records before that are given up one
by one, and then the segment is sealed instead
([RECOVERY.md section 1.3](RECOVERY.md)). The dropped span is recorded as
`recovered_truncated_bytes` and as a structured `LossReport` event carrying the byte
span and a reason. If the highest segment is sealed (a crash after sealing but before the
next segment was created), recovery rolls forward and creates the next segment.

This is invariant I1 (durable prefix) and I4 (recovery is a pure function of the durable
bytes), pinned in INVARIANTS.md. Only synced records survive a power loss; an unsynced
tail is dropped.

### Bounded loss caps

Recovery fails closed rather than accept unbounded silent loss (#120, I3).
`LossReport::check_recovery` allows at most 64 MiB for a single loss, and for all of them
together 1% of the durable bytes, or 64 MiB if that is more. A torn tail does not count.
Exceeding either is `StorageError::ExcessiveRecoveryLoss`, a recovery failure. See
[RECOVERY.md section 1.4](RECOVERY.md).

### The truncation signal to a lagging consumer

When `DropOldest` force-reaps a prefix out from under a group, the group's committed
cursor can fall below the oldest retained offset. On the next poll the engine detects
`committed < earliest`, resets the cursor up to `earliest_retained` (dropping the now
meaningless acked-ahead set and in-flight leases), and returns `Poll::Truncated` once,
so the caller emits an in-band truncation advisory and the consumer learns it lost the
span `[old_cursor, earliest_retained)` rather than silently skipping it. The same gap
never re-truncates.

---

## The checkpoint cadence

The committed cursor is checkpointed on an interval, not per ack, to bound crash
redelivery while keeping the checkpoint write rate far below one per ack (edge flash
endurance). `Engine::maybe_checkpoint` writes the cursor when it has advanced at least
`checkpoint_interval` offsets since the last checkpoint (a value of 0 is treated as 1,
checkpoint on every advance). A clean disconnect also flushes the cursor
(`checkpoint_cursor`), which additionally captures any acked-ahead set even when the
watermark did not advance. The checkpoint is an optimization: it may lag the true
committed cursor (a crash then redelivers a few already-processed messages) but never
records an offset that was not committed.

---

## The knobs

All of these are `ironbus serve` flags (`crates/ironbus-cli/src/main.rs`), mapped onto
`EngineConfig` / `LogConfig`.

| Flag | Field | Default | What it does |
| --- | --- | --- | --- |
| `--max-segment-bytes` | `LogConfig::max_segment_bytes` | 64 MiB | Soft roll cap on the active segment. A quarter of `--max-total-bytes` applies if that is less. Rejected below `MIN_MAX_SEGMENT_BYTES`. |
| `--max-total-bytes` | `LogConfig::max_total_bytes` | 0 (unlimited) | Hard cap on total durable record bytes. At/over it, a produce is shed with `AtCapacity`. |
| `--min-free-bytes` | `LogConfig::min_free_bytes` | a twentieth of the disk, at most 64 MiB | How much of the disk stays free. A produce that needs some of it is refused with `DiskFull`. |
| `--tindex-stride-records` | `LogConfig::tindex_stride_records` | 1024 | Seek-by-time `.tindex` density (#772): one sparse timestamp anchor per this many records. A memory/latency trade over the seek accelerator; never affects correctness, durability, or the segment bytes. |
| `--max-retained-bytes` | `EngineConfig::max_retained_bytes` | 0 (off) | Size retention bound: reap fully-consumed sealed segments while over this. |
| `--max-age-ms` | `EngineConfig::max_age_ms` | 0 (off) | Age retention bound (ms): reap a sealed segment once all its records are older than this. |
| `--max-messages` | `EngineConfig::max_messages` | 0 (off) | Count retention bound: reap while total record count exceeds this. |
| `--checkpoint-interval` | `EngineConfig::checkpoint_interval` | 1024 | Checkpoint the cursor after it advances this many offsets. |
| `--disk-full-policy` | `EngineConfig::disk_full_policy` | `drop-new` | What happens to a produce at the byte cap or on a full disk: `drop-new` (shed) or `drop-oldest` (force-reap the oldest sealed segments, then accept). |

The profile `edge-tiny` has segments of 8 MiB (`EDGE_SEGMENT_BYTES` in `core/src/format.rs`).

---

## What there is not

- **No file with an index of the offsets.** The index is in memory (`SegmentIndex`, #537). The broker
  builds it from the records when it reads a segment for the first time.
- **No file that says which segments count.** That is what the names and the headers of the files are
  for. The active segment is the one with the highest id. Only segments in the cold store are in a
  list ([section 7](#7-the-cold-manifestckpt-tiered-storage-manifest-643-opt-in)).
- **No id is used twice.** So no segment needs a number for its generation
  ([ADR 0002](adr/0002-segments-never-recycled-in-v1.md)).
- **No limit for the age of the active segment**, unless there is a retention by age
  ([above](#retention-deleting-whole-sealed-segments)). Else only its size ends it.
- **No setting by which retention deletes what a group still needs.** Only
  `--disk-full-policy drop-oldest` does that, and the group is told.
- **No cleaning of the dead letters.** They are there so that somebody looks at them. `ironbus dlq purge`
  deletes them.
- **No state for damaged segments.** The broker gives up the damaged messages one by one, and goes on
  with the others ([RECOVERY.md](RECOVERY.md), section 3).

---

## Where the verification lives

- Roll, seal, recovery, torn-tail, retention, force-reap, and accounting:
  `crates/ironbus-storage/src/log.rs` and `segment.rs` unit tests, and
  `crates/ironbus-storage/tests/crash_recovery.rs`.
- Checkpoint crash-safety (two-slot, torn-slot fallback, single-byte-corruption
  property): `crates/ironbus-storage/src/checkpoint.rs`.
- DLQ exactly-once move and idempotency: `crates/ironbus-storage/src/dlq.rs`.
- Produce/reap/truncation wiring: `crates/ironbus-server/src/engine.rs`.
- The bounded-loss schema and caps: `crates/ironbus-storage/src/loss.rs`.
