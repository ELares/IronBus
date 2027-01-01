# IronBus invariants and glossary

The shared invariants every IronBus subsystem must hold, plus a glossary of the
load-bearing terms. This is the canonical, cross-subsystem reference that issue
[#131](https://github.com/ELares/IronBus/issues/131) freezes: one numbered
invariants list and one glossary that every other issue cites, so a term like
"offset", "durable", "committed cursor", or "torn tail" means the same thing in
every subsystem.

This document is derived from and cross-checked against the actual code and the
top-level `README.md`, both of which are canonical. Where the issue text and the
implementation diverge, the CODE wins and the divergence is flagged inline. For
the exact on-disk and on-wire byte layouts (field offsets, frame sizes,
checksums), see the byte-layout contracts doc, which is the companion to this
one; this doc states the invariants and defines the vocabulary, and does not
duplicate the field tables.

A note on numbering. This document uses two distinct, separately-numbered
invariant lists, and they are NOT the same set:

- The **shared invariants I1 to I8** below are the cross-subsystem statements
  from issue #131. They are the contract every subsystem is written against.
- The **resilience invariant checkers I1 to I4** are a SEPARATE, smaller,
  independently-numbered set implemented as pure functions in
  `crates/ironbus-storage/src/invariants.rs`. They check recovery output (the
  recovered records, the durable ack history, and the loss report). Their I1 to
  I4 do not line up one-to-one with the I1 to I8 here; the mapping is given in
  the "Resilience invariant checkers" section. This mismatch is a real divergence
  from the issue, which assumed #21's checkers would reference the exact I1 to I8
  statements; today they do not.

---

## Shared invariants (I1 to I8)

Each invariant has a precise statement, why it holds (the mechanism), and where
it is enforced or tested. An invariant that is specified but not yet enforced in
code is in the "Specified, enforcement pending" section, not here.

### I1: durable prefix

**Statement.** At every write boundary, recovery yields a contiguous prefix of
the accepted-offset sequence: offsets `0, 1, ... n-1` with matching per-segment
sequences, no reordering, and no hole below the durable head. Recovery never
reads past a torn or partially written tail. A record that the disk has damaged
later is missing, but keeps its offset.

**Why it holds.** Each segment is scanned one record at a time, validating each
frame (magic, version, header CRC32C, body CRC32C) and the sequence run. The
newest segment ends where writing stopped: a frame that was not written to its end
is cut off rather than half-read, and nothing behind it counts. Across the chain,
each segment's `base_offset` and `base_seq` must
continue from its predecessor, and every non-final segment must be sealed, so the
recovered run is a single contiguous sequence. A record that was written to its end
and fails a checksum is damaged. In the newest segment, recovery gives it up, and goes
on behind it if it is certain where the next record starts; if not, the log ends there
([RECOVERY.md section 3.1](RECOVERY.md)). In any other segment, recovery fails, or
gives the record up if the operator allows it. A record that is given up keeps its
offset, and a consumer that gets to it is told that it is lost (I3).

What recovery has accepted is also durable before anybody gets it, so that the next power
loss cannot make the prefix shorter. After a power loss that is so anyway. But if only the
broker was killed, the newest records may still be in the page cache alone, so the start
syncs the newest segment. All others were synced before the next one was created.

**Where.** Per-segment scan: `SegmentReader::scan_recovery` and
`scan_body_streaming` in `crates/ironbus-storage/src/segment.rs`, which stop at the
first frame that is not intact, and `SegmentReader::scan_newest` in
`crates/ironbus-storage/src/damage.rs`, which tells an unfinished one from a damaged
one. Chain validation and the
roll-forward of a crash that left the highest segment sealed:
`Log::scan_recover_chain` and `Log::recover` in
`crates/ironbus-storage/src/log.rs` (`SegmentChainBroken`,
`UnsealedPredecessor`). The sync at the start: `Log::finish_newest`, with the test
`what_a_start_has_read_is_durable`. The prefix property is asserted by
`check_longest_valid_prefix` (the checker labeled I2) in
`crates/ironbus-storage/src/invariants.rs`, with negative fixtures
`i2_negative_fixture_a_gap_in_offsets` and
`i2_negative_fixture_a_broken_sequence`, and by the crash-recovery and
determinism sweeps in `crates/ironbus-storage/tests/`. If there is damage, those
use `check_only_damage_is_missing` instead.

### I2: ack implies durable (conditioned on `durability_level=sync`)

**Statement.** Under the DEFAULT durability level `sync`, no ack is observable for
a record that is not covered by a returned `fdatasync` on the active segment. The
active segment IS the write-ahead log; there is no separate WAL file.

This invariant is CONDITIONED on `durability_level=sync` (the default, #341,
#379). The relaxed levels (`interval`, `async`, `none`) are a STRICTLY OPT-IN
exception: they ack BEFORE the covering `fdatasync` and so WAIVE I2 by design, each
carrying its own weaker, documented guarantee instead (see below and
[DURABILITY.md](DURABILITY.md) section 3). An operator who changes nothing runs
`sync`, so I2 holds for every default broker and zero acknowledged data is lost on
a power cut.

**Why it holds (under `sync`).** The append path reserves the next offset and
sequence, writes the framed record, then returns the offset; the record becomes
durable only after `Log::sync`, which calls the file's `sync_data` (`fdatasync`).
Under `sync` the engine's `commit_batch` issues that covering `fdatasync` BEFORE
the append actor releases the ack, so the producer-visible ack follows the
covering fsync. A failed fsync is treated as fatal: it freezes the writer
read-only (the active segment is dropped) and surfaces `WriterFrozen` rather than
acking, so a record is never acked on a failed durability barrier (under every
level: even a relaxed level surfaces the fatal `WriterFrozen` rather than acking a
record the writer can no longer own). Under `sync`, consumers do not get such a record
either, on any kind of stream: the visible end of a log moves only once the fsync has
returned.

**The relaxed levels' weaker guarantee (I2 waived, by opt-in).** Under
`interval` the ack follows the page-cache `write()` and a background window forces
the `fdatasync` every `flush_interval_ms` / `flush_max_bytes`, so the worst-case
acknowledged loss on a power cut is BOUNDED by the smaller of those two triggers
(at most one flush window). Under `async` the fsync is opportunistic (a roll's
seal or a clean shutdown), so the loss is unbounded until the next such barrier;
`none` removes the periodic window entirely (the largest window). The active level
and its loss exposure are observable (`ironbus_durability_power_loss_unsafe`,
`ironbus_durability_unsynced_bytes`, `ironbus_durability_level_info`, and the
materialized-config line), and the unbounded-loss levels refuse to boot without an
explicit data-loss acknowledgement. The engine `commit_batch` advances the visible
head via `Log::flush_no_sync` (page-cache, no fsync) for a relaxed deferred batch,
and `Engine::force_sync` (on a clean shutdown) plus a segment roll's seal are the
real barriers.

**Where.** `Log::append` and `Log::sync` in
`crates/ironbus-storage/src/log.rs` (the freeze-on-failed-fsync is in `sync`).
The append-then-sync-then-ack ordering is in `Engine::produce` in
`crates/ironbus-server/src/engine.rs`. The durability model itself is in the
`RandomAccessFile` seam (`sync_data` versus `sync_all`) in
`crates/ironbus-storage/src/io.rs`; the `InMemoryFile` model reverts a
data-only-synced truncation on a simulated power loss
(`fix/inmem-fdatasync-metadata`), and the crash classes are exercised by the
seeded fault-recovery sweeps in `crates/ironbus-storage/tests/` (including the
seeded fault scheduler and the same-seed determinism gate in
`tests/seeded_faults.rs`, where one `u64` seed drives the whole crash workload and a
failing case replays from the printed seed, #384). The README
states it directly: "durable on one node by calling `fdatasync` before it
acknowledges a write". The opt-in ack-on-buffer modes named in the issue (the
`interval` / `async` / `none` durability levels) ARE now implemented (#341, #379)
as a strictly opt-in exception to I2: they are off by default, the unbounded-loss
ones are gated behind an explicit data-loss acknowledgement, and they carry their
own documented bound instead of I2. See [DURABILITY.md](DURABILITY.md) section 3.

### I3: bounded, reported loss

**Statement.** A corruption skip loses at most one bounded region per event, the
loss is always reported (never silent, never partial within a record), and it is
capped: at most 64 MiB per event, and at most 1% of durable bytes per recovery, or
64 MiB if that is more. A log that exceeds either cap is not opened.

**Why it holds.** Every dropped byte span is recorded as a structured
`LossEvent` (segment id, start and end byte offsets, bytes skipped, a
lower-bound record-loss estimate, and a `ReasonCode`) in a versioned
`LossReport`. Recovery checks it with `LossReport::check_recovery`, before it changes a
segment file. A violation returns `StorageError::ExcessiveRecoveryLoss`, which fails the
open rather than accepting unbounded silent loss. All events together may lose at least
as much as one, because otherwise a small log could not lose a single message. A torn
tail does not count, however long it is: it was never synced, so I2 says nothing about it.
The loss is never partial within a record because of the
record CRC32C: a frame either passes its checksums whole or is given up. That costs
the damaged records only, wherever they are. The exception is a place in the newest
segment behind which nothing is certain: then everything from there to the end of that
segment is one loss event. If the damage is in a finished segment, the broker refuses to
start, or starts without the named stream that the segment belongs to, unless
`serve --damaged-segments accept` allows it to give the records up. The
caps are always the same (see [RECOVERY.md sections 3.1 and 3.6](RECOVERY.md)).

A record can also go bad later, while the broker runs. That is noticed when the
record is read. The broker logs where the damage is, counts it
(`ironbus_damage_skips_total`), and tells every consumer that it moves past the
damaged messages. An intact message is only skipped, and reported in the same way,
if the damage around it hides where it starts (see
[RECOVERY.md section 3.5](RECOVERY.md)).

**Where.** The schema, the caps, and `check_recovery`:
`crates/ironbus-storage/src/loss.rs` (`LossEvent`, `LossReport`, `ReasonCode`,
`CapViolation`, `PER_EVENT_BYTE_CAP`, `GLOBAL_LOSS_CAP_NUMERATOR` over
`GLOBAL_LOSS_CAP_DENOMINATOR`). The enforcement at recovery (push the event,
check the caps, fail closed): `Log::settle_losses` in
`crates/ironbus-storage/src/log.rs`. The reusable assertion:
`check_bounded_loss` (the checker labeled I3) in
`crates/ironbus-storage/src/invariants.rs`. Tests:
`a_recovery_may_lose_one_event_or_one_percent` and
`a_torn_tail_does_not_count_towards_the_caps` in `loss.rs`, and
`recovery_fails_closed_when_loss_exceeds_the_per_event_cap` in `log.rs`. The README
records the same caps. Damage that is found while reading or at the start:
`crates/ironbus-storage/src/damage.rs`, with the tests
`damaged_reads.rs` in
`crates/ironbus-storage/tests` and `damaged_messages.rs` in
`crates/ironbus-server/tests` and `crates/ironbus-cli/tests`.

### I4: recovery is a pure function of the durable bytes

**Statement.** Recovering twice from the same durable image produces identical
records. Recovery consults no wall clock, no ambient state, and no order other
than the on-disk byte order.

**Why it holds.** The scan is a deterministic walk over the segment files in
ascending id order, validating frames and the sequence run; it reconstructs the
running maximum timestamp from the records themselves (not the host clock) for
the age-retention reaper. There is no randomness and no host-time read in the
recovery path.

**Where.** `Log::recover` and `scan_body_streaming` in
`crates/ironbus-storage/src/{log,segment}.rs`. The purity assertion:
`check_pure_recovery` (the checker labeled I4) in
`crates/ironbus-storage/src/invariants.rs`, with negative fixtures
`i4_negative_fixture_diverging_payloads` and
`i4_negative_fixture_different_lengths`. The streaming scan is pinned to agree
with the buffered scan (`scan_recovery` versus `scan`) and the determinism
sweeps in `crates/ironbus-storage/tests/determinism.rs` re-run recovery from an
identical image.

> Note. The issue's I4 is "checkpoint-lower-bound" (a checkpoint names only a
> `(durable_seq, durable_offset)` already fsync'd, and recovery treats it as a
> floor and re-validates forward). That property is real and implemented (see
> I5b below and the checkpoint clamp in the engine), but the code's checker
> numbered I4 is "pure recovery", a different statement. This is one of the
> numbering divergences flagged at the top.

### I5: offset is monotonic across recovery

**Statement.** The offset counter never regresses and never reuses a value across
a crash, a recycle, or a restart. The same holds for the per-segment sequence.

**Why it holds.** Offsets and sequences are minted by reserving the NEXT value
before the write returns, so a record is never durably written under an id the
log cannot advance past. On recovery, the next offset and next sequence are
recomputed as the sum of every segment's `base + record_count`, so they continue
from the recovered head, never below it. Damaged records count too, so their offsets
are not given out again. Only what recovery cuts off at the end of the newest segment
has no offsets any more: an unfinished record, which nobody was told about, or a
damaged end of which nobody knows how many records it had
([RECOVERY.md section 1.3](RECOVERY.md)). And with a relaxed durability level, a power
loss takes away the newest records although they were confirmed
([DURABILITY.md section 3](DURABILITY.md)). Others get these offsets then, so what is
still saved about the lost ones is corrected at the start (I5b), and clients that keep offsets
themselves can see that they mean other messages now
([CONTRACTS.md](CONTRACTS.md#which-message-an-offset-means)). The id newtypes are exhaustion-loud:
`Offset::checked_next` and `Seq::checked_next` return `None` (a hard failure)
rather than wrapping, and the offset space treats `u64::MAX` as exhausted rather
than reusing 0.

**Why it holds under COMPACTION (#337).** Compaction ([COMPACTION.md](COMPACTION.md)) writes the
messages that stay to a new segment, and each of them keeps its offset and its sequence number.
So it removes offsets, which leaves gaps, but it never adds, moves or reuses one. The new segment
gets an id above all others of the log, and the next active one a higher one again
(`Log::next_fresh_segment_id`). A start computes `next_offset` and `next_seq` from the ranges that
the compacted segments say they stand for, and not from how many messages these have, so neither
ever goes back. `compaction_crash.rs` and `compaction.rs` check the offsets after a crash at every
step.

**Where.** `Offset` and `Seq` in `crates/ironbus-core/src/types.rs`
(`checked_next`, and the doc contract that `None` is a loud failure).
`Log::append` reserves before writing; `Log::recover` and
`scan_recover_chain` recompute `next_offset` and `next_seq` from the chain, in
`crates/ironbus-storage/src/log.rs`. `AckCursor::ack` refuses to overflow the
range end at `u64::MAX` (`acking_the_max_offset_never_overflows_or_collapses_committed`
in `crates/ironbus-core/src/cursor.rs`). For compaction: `compaction::pass::copy` and
`SegmentWriter::append_at` keep the offsets, `Log::next_fresh_segment_id` finds the id, and
`compaction::sort_out` decides which segments count (all in `crates/ironbus-storage/src/`). What clients
see: `history.rs` there, and `no_offset_means_another_message_under_the_same_id` in
`crates/ironbus-server/src/engine/tests/history.rs`.

#### I5b: checkpoint lower bound (committed cursor)

**Statement.** A committed-cursor checkpoint names only an offset that was
already acked, never one that was not committed; it may lag the true cursor (a
crash then redelivers a few already-processed messages, which at-least-once
permits) but never leads it. If the log has lost its end, the checkpoint can be beyond
it. Then the start limits it to the end of the log, on the disk as well, before another
record can get one of these offsets.

**Why it holds.** The cursor's `committed` watermark only advances over a
contiguous acked prefix (see "committed cursor" in the glossary), so a
checkpoint of it can never name an unacked offset. On open, the recovered
committed offset is limited to `min(recovered, flushed)` (the durable log head), and so
are the acked-ahead ranges. If that has changed anything, the checkpoint is written again
at once. Otherwise a crash before the next regular write would bring the old position
back, and the group would skip the records that have got these offsets in the meantime.
If it cannot be written, the start goes on, and the next opportunity to save the group is
used even if nothing else has changed. The delivery counts are corrected in the same way,
and so is everything when a stream is opened again that `--max-open-streams` has closed.
And a message counts as already dead-lettered only if the copy in the sink is one of the
same message, not only of one with the same offset. The persisted acked-ahead snapshot is
CRC32C-validated, and a corrupt or torn snapshot falls back to the one before it, or to its
short form, rather than restoring a broken cursor.

**Where.** `AckCursor` (the `committed` watermark, `ahead` ranges,
`resume_with_ahead`, `encode_snapshot` / `decode_snapshot` with the trailing
CRC32C) in `crates/ironbus-core/src/cursor.rs`. The limit on recovery:
`resume_cursor` and `resume_attempts` in `crates/ironbus-server/src/engine.rs`, and
`WorkGroup::must_save` if it could not be written; for dead letters
`DlqSink::already_dead_lettered` in `crates/ironbus-storage/src/dlq.rs`. The checkpoint
durability (two-slot, CRC'd): `crates/ironbus-storage/src/checkpoint.rs`.
Tests: `a_group_gets_the_messages_that_come_in_the_place_of_lost_ones` and those after
it in `engine.rs`, the snapshot round-trip and single-bit-flip proptests in `cursor.rs`,
the checkpoint corruption proptests in `crates/ironbus-storage/tests/`.

### I6: ordering never consults the wall clock

**Statement.** Offset and per-segment sequence alone order and (when dedup is
enabled) deduplicate records. No wall-clock read affects ordering. Wall-clock
timestamps are data, used only for retention age, lag age, and the time index,
never for ordering.

**Why it holds.** The append actor assigns a strictly monotonic offset per
accepted record; the record's `timestamp_ms` is a stored field, not an ordering
key. Recovery reconstructs order from on-disk offset and sequence, never from the
timestamp (it takes the MAX timestamp across the prefix precisely because
producer timestamps are not monotonic). The clock seam separates the two time
sources: a monotonic clock for durations (lease deadlines, sojourn) and a wall
clock for record timestamps, and only the former drives any decision, never
ordering.

**Where.** The monotonic-versus-wall split: `Clock` in
`crates/ironbus-core/src/clock.rs` (the doc states the wall clock "can jump or
move backwards", the monotonic clock "never moves backwards within a run"). The
order-from-offset assignment: `Log::append` in
`crates/ironbus-storage/src/log.rs` and the `Offset` doc in
`crates/ironbus-core/src/types.rs`. Recovery's MAX-timestamp reconstruction (not
last, not an ordering use): `scan_body_streaming` in
`crates/ironbus-storage/src/segment.rs`. The opt-in per-producer dedup window
(#33) is keyed by `msg_id` only, never the body, and its TIME bound reads the
MONOTONIC clock (not the wall clock), so an NTP step can never mis-expire the
window: `DedupRegistry` in `crates/ironbus-core/src/dedup.rs` (pure, IO-free, the
caller supplies monotonic `now`), wired on the produce path via
`Engine::append_no_sync_dedup` in `crates/ironbus-server/src/engine.rs`. The
in-memory window is session-scoped and lost on restart. A producer that numbers its
messages (#638) is recognised after a restart and after a crash, too: its number is in
the log with each message (`crates/ironbus-core/src/producer_mark.rs`), so a start finds
the last one there (`Producers` in `crates/ironbus-storage/src/producers.rs`). A number only
counts as a duplicate if its message is in the log or was there. If a power failure or damage
has taken messages in front of the last one of a producer, those are stored when they come
again (`a_repeated_message_is_stored_if_the_power_failure_has_taken_it`).

### I8: single writer

**Statement.** Exactly one logical writer mints offsets and owns the active
segment file descriptor at a time.

**Why it holds.** One thread, the append actor, owns the `Engine` with all its logs.
The connections have threads of their own, and send it what it should do through a
queue. So nothing else ever writes to a log. Two other threads help it, but give no
message its offset: one calls `fdatasync` for a file that the actor has written, and
one writes what compaction leaves of finished segments into new files. The
`SegmentWriter` is the single owner of the active segment's file handle; readers open
their own handles and never write.

**Where.** The actor in `crates/ironbus-server/src/actor.rs`, and its helper in
`crates/ironbus-server/src/flusher.rs`; the single-writer comment in
`crates/ironbus-server/src/engine.rs`; the single-owner `SegmentWriter` and the
single-writer note in `crates/ironbus-storage/src/{segment,log}.rs`; the
`Offset` doc ("assigned by the single append actor") in
`crates/ironbus-core/src/types.rs`.

> Note (I7, integrity before transform). The issue's I7 is "CRC32C over the
> outermost on-disk bytes is verified before decrypt and before decompress". This
> holds: `codec::decode` and `codec::decode_sealed` verify the header CRC32C, then
> the body CRC32C, then the optional xxh3-64 before they return a record, and only
> what they return is decrypted or decompressed. So damage of the disk is found
> without the key, and is never taken for a wrong one.

---

## In a cluster

The broker of a [cluster](CLUSTER.md) is an ordinary one, so all of the above holds
for it, too. Only its disk is different. The broker runs on one of the nodes, and a
change that it makes in a file is first an entry in a list. The nodes agree on this list
with Raft, and each of them makes the changes in its own files, in the order of the list.
For the invariants this means:

- **A broker starts on files that some first part of the list has made** (I1, I4). They
  look as if a single broker had crashed at this moment, so the start does the same as
  always. Only one thing is simpler: after a power failure, a change can be missing that
  is older than one that is there. Here it cannot.
- **What is confirmed is on the disks of more than half of the nodes** (I2). A sync of
  the broker returns when so many nodes have stored all entries before it. And only a
  node that has all these entries can become the leader, so they are in the files of
  every later broker.
- **The files of a node only count together with its list** (I4). It does not sync them
  after each change, so a crash can leave a mixture. But the list knows from where on,
  and a start makes all changes after that again. `ironbus backup` does the same, only
  in memory.
- **There is still only one writer** (I8). When another node takes over, the old broker
  may not know it yet. But an entry counts only if more than half of the nodes take
  it from the node that leads in this term, and those that have chosen another one do
  not. So the old broker can no longer change or confirm anything.
- **What a broker gives up is lost in the whole cluster** (I3). It reports the loss as
  always. But that it has given something up is a change of its files like any other, so
  the other nodes do the same, even if theirs are intact. So a broker does not start on
  files that are damaged in any way as long as another node can lead
  (`Filesystem::must_be_whole`, `Node::files_are_damaged`), and it ends when it finds
  damage later (`Filesystem::found_damage`). Then its node looks for all damage in its
  files (`LogCheck`), and gets the good bytes from another one. Each node also does that
  from time to time. The other one must have all changes that this node has
  (`Needs::last_change`), and only gives bytes of which it has just seen that they are good
  (`good_bytes`). They only take the place of what was found (`Applier::repair`). Some
  damage is not found that way, see [CLUSTER.md](CLUSTER.md#what-there-is-not). No node
  gives anything up while one of them is still at it (`Node::files_were_checked`). Only if
  that has not helped, the last one that is left does what a single broker does.
- **A node with damaged files replaces them, but keeps its list** (I2). The others count on
  the entries in it (`Node::take_offer`). While it has no files, there is still a node with
  some in every majority, so that the cluster can go on without the one that sends them
  (`Node::have_enough_files`).

**Where.** `ReplicatedFs`, the disk of the broker, and `Applier`, which makes the changes
in the files of a node, in `crates/ironbus-storage/src/replicated/`. `Node`, which decides
when a broker runs on a node, in `crates/ironbus-server/src/replicated/node.rs`, and the
list on the disk in `raft_log.rs` next to it. Tests:
`nothing_that_was_confirmed_gets_lost` in `replicated/node/tests.rs` (clusters in one
thread, with messages that get lost or come twice, crashes and power failures at any
moment, and disks that damage something), `another_node_goes_on_with_everything` in
`src/engine/tests/replicated.rs` (an engine with every kind of stream, and another one that
starts after each entry of its list),
`a_broker_with_damaged_files_does_not_go_on_without_something` and
`a_broker_that_finds_damage_later_does_not_go_on_without_something` next to it (damage in
every file, before the start and after it), and
`nothing_that_was_confirmed_is_lost_when_brokers_crash` in
`crates/ironbus-cli/tests/cluster.rs` (three brokers as programs of their own).

---

## Other always-on invariants

These are not in the issue's numbered list but are load-bearing and enforced in
code, so a subsystem author must hold them too.

- **Bounded resources, no unbounded queues.** In-flight work is a sliding window
  of at most `max_in_flight` offsets above the committed cursor (the
  max-ack-pending bound), and per connection at most `consumer_credit` un-acked
  messages; the effective bound is the min of the two. The lease table size is
  bounded by max-in-flight; the acked-ahead set is bounded by the same window.
  The number of live work-groups is capped by `max_groups`. The publishes that
  wait for the append actor take at most 16 MiB together. The durable log can
  be capped by `max_total_bytes` (the drop-new shed) and reclaimed by retention.
  Where: `EngineConfig`, `Engine::produce` and `append_making_room` in
  `crates/ironbus-server/src/engine.rs`; `QueueRoom` in
  `crates/ironbus-server/src/queue_room.rs`; the window of a group in
  `crates/ironbus-server/src/engine/poll.rs`; the credit
  accounting via `LeaseTable::held_by` in `crates/ironbus-core/src/lease.rs`;
  the byte cap in `Log::append` / `LogConfig` in
  `crates/ironbus-storage/src/log.rs`.

- **Recovery truncates a torn tail and never replays stale recycled bytes.** A
  CRC-valid frame carrying an out-of-order sequence is a recycled or mixed-up
  file and is a HARD error (`RecoveredSequenceMismatch` / the `SequenceGap`
  reason), not a torn tail: recovery does not accept it as data. Where:
  `scan_body_streaming` and the sequence-continuity check in
  `crates/ironbus-storage/src/segment.rs`;
  `scan_recovery_reports_a_recycled_frame_with_a_bad_seq`.

- **At-least-once leases with a hard cap, fenced against double-ack.** A
  delivered message is in-flight for a visibility timeout (default 30s); only an
  explicit ack removes it; an unacked lease redelivers; `progress` extends the
  deadline by one window but never past a hard cap (default 5 minutes) measured
  from the attempt start, so a stuck consumer cannot hold a message forever. Each
  grant stamps a strictly increasing generation token; a late ack from a holder
  whose lease was already redelivered is fenced (a no-op), so a redelivery never
  double-acks. Where: `LeaseTable` in `crates/ironbus-core/src/lease.rs`
  (`claim`, `ack`, `extend`, `nack`, the generation fencing, the hard-cap clamp);
  proptest `only_the_latest_token_ever_acks`, and
  `extend_defers_redelivery_but_never_past_the_hard_cap`.

- **Exactly-once DLQ move keyed by (group, source message).** A poison
  message (over `max_deliver`) ends up in EXACTLY ONE durable place: appended and
  fsync'd to the DLQ sink, THEN the source cursor is committed past it. A crash in
  the window leaves the source uncommitted (it redelivers and re-poisons) while
  the DLQ record is already durable. On reopen, the sink reads from its own records
  (no sidecar) which messages of which group it has, and does not append them again.
  It compares the offset, the time and the checksum of a message: after a power loss
  with a relaxed durability level, another message can have the offset of one that was
  lost. This is the same for every kind of stream, and each partition and each priority
  level has a sink of its own. Where: `Engine::bury` (the append-fsync-then-commit
  ordering) in `crates/ironbus-server/src/engine/poll.rs` and
  `Engine::keep_dead_letter` in `crates/ironbus-server/src/engine/dead_letters.rs`;
  the sink and the check (`DlqSink::already_dead_lettered`)
  in `crates/ironbus-storage/src/dlq.rs`; the IO-free disposition decision in
  `crates/ironbus-core/src/delivery.rs`. Tested by a fault-injected crash mid-move
  yielding exactly one DLQ entry with no duplicate on a second crash.

  > Divergence to flag. The issue names the reconciliation key
  > `(group, source_offset, attempt)`. The `attempt` is stored in the DLQ record, but
  > the check does not look at it: a message is dead-lettered once per group, at
  > whatever attempt that was.

---

## Resilience invariant checkers (the code's I1 to I4)

`crates/ironbus-storage/src/invariants.rs` implements four pure checkers over
recovery output. They are a SEPARATE, independently-numbered set from the shared
I1 to I8 above. Each is a pure function returning the first
`InvariantViolation` or `Ok(())`, and each has a known-bad negative fixture in
its tests so a checker that always passes is itself caught.

| Code checker | Statement | Maps to shared invariant |
| --- | --- | --- |
| I1 `check_no_acked_loss` | every acked-durable offset is present in the recovered log | I2 (ack implies durable) |
| I2 `check_longest_valid_prefix` | recovered records are a contiguous prefix `0..n` with matching sequences. `check_only_damage_is_missing` is the same for a log with damage: only the records that recovery reports are missing | I1 (durable prefix) |
| I3 `check_bounded_loss` | the loss report is within the per-event and global caps | I3 (bounded, reported loss) |
| I4 `check_pure_recovery` | two recoveries from the same durable image are identical | I4 (pure recovery) |

The cross-cutting takeaway: the checker numbers and the issue's I1 to I8 numbers
are not the same scheme. The issue assumed #21's checkers would reference the
exact I1 to I8 statements; they do not yet. Aligning them (or renaming one set)
is open work tracked under the invariant-checker harness, #120.

---

## Specified, enforcement pending

These are named in the issue or the README but are not enforced in code today.
Listed so a contributor does not mistake a spec for a guarantee.

- **The numbers of producers in streams with partitions or priority levels, and in the
  shared WAL (part of I6).** There, the broker only knows them until it stops (#638).
  In all other streams they are in the log with their messages.

- **The full invariant-checker harness and corpus wiring.** The pure checkers
  exist (`invariants.rs`), but the harness that runs I1 to I8 against the corpus
  fixtures and the deterministic simulation as one suite, and that aligns the
  checker numbering with the shared I1 to I8, is not complete. Tracking:
  invariants and checkers #120, verification #21.

- **Loom / concurrency model checking.** `tools/loom-tests` has models of the
  handoffs between threads, and the nightly workflow runs them. Most of them are
  replicas of the code. Only the room for publishes that wait (`QueueRoom`) runs
  there as it is. The single-writer property (I8) is held structurally: one
  thread owns the engine. Tracking: #122.

- **Versioned loss-report wire schema `ironbus.loss-report.v1`.** The structured
  `LossReport` exists with `SCHEMA_VERSION = 1` and stable `ReasonCode` numeric
  codes (`crates/ironbus-storage/src/loss.rs`), and it derives `serde`. The
  issue asks for it to be frozen under the name `ironbus.loss-report.v1` with one
  versioned definition all consumers cite; the in-code schema is the source of
  truth, but the named, externally-versioned artifact is not separately frozen
  yet. Tracking: corruption skip #8, observability #16, verification #21.

---

## Glossary

Crisp, consistent definitions of the terms a contributor must share. Each is
defined as the code uses it.

- **offset.** A monotonically increasing `u64` position in the durable log,
  assigned by the single append actor, `+1` per accepted record, never reset and
  never reused within a queue's lifetime; offset 0 is the first record.
  Authoritative for ordering. `crates/ironbus-core/src/types.rs` (`Offset`).

- **sequence (seq).** A per-record `u64` that is unique and monotonic WITHIN a
  single segment. A record's sequence must fall in
  `[base_seq, base_seq + record_count)` for its segment; a value outside that
  range marks the record stale or torn during recovery.
  `crates/ironbus-core/src/types.rs` (`Seq`).

- **segment.** One file in the log: a 64-byte header, a contiguous run of record
  frames, and (once sealed) a 32-byte footer. Default roll size 64 MiB (8 MiB on
  the edge profile). A record never spans two segments.
  `crates/ironbus-storage/src/segment.rs`, sizes in
  `crates/ironbus-core/src/format.rs`.

- **active vs sealed segment.** The ACTIVE segment is the single one currently
  appended to; it IS the write-ahead log. A SEALED segment is finalized with a
  durable footer and never appended to again; sealing fsyncs every record in it.
  Exactly one segment is active at a time. `crates/ironbus-storage/src/log.rs`
  (`roll`, `start_segment`).

- **the WAL (log-is-WAL).** There is no separate write-ahead log file. The active
  log segment IS the WAL: a publish is one framed, checksummed, record-aligned
  append to the active segment, and that append is the durable record. The offset
  index is derived and rebuilt on startup. README "How it works"; ADR
  `docs/adr/0001-log-is-wal.md`.

- **cursor / committed offset.** A work-group's committed offset (watermark): the
  next offset to deliver, below which EVERY offset is acked. It advances only over
  a contiguous acked prefix. Out-of-order acks at or above it are held in a sparse
  acked-ahead set until the gap below them fills, then the watermark jumps over
  the now-contiguous run. `AckCursor` in `crates/ironbus-core/src/cursor.rs`.

- **lease / visibility timeout / fence token.** A delivered message is leased
  (in-flight) for a visibility timeout (default 30s); only an explicit ack
  removes it, and an unacked lease redelivers after the timeout. Each grant
  carries a fence (generation) token; ack and extend carry the token they were
  issued under, and an operation whose generation no longer matches the current
  lease is fenced (a no-op), which makes cross-member reclaim race-free and
  prevents a double-ack. A hard cap (default 5 minutes from the attempt start)
  bounds how long `progress` can extend a single attempt.
  `LeaseTable` / `LeaseToken` in `crates/ironbus-core/src/lease.rs`.

- **work-group (competing) vs broadcast.** A work-group is a set of consumers
  that SHARE one committed cursor and one in-flight lease set over the log, so
  they compete to drain the work (each message goes to one live member). A
  broadcast subscriber is its own group, so it sees every message. Groups are
  independent: each named group has its own cursor and lease generation space.
  `WorkGroup` in `crates/ironbus-server/src/engine.rs`, and
  `Engine::poll_in_stream` in `crates/ironbus-server/src/engine/poll.rs`.

- **default group.** The unnamed group `""`, which always exists. Its durable
  cursor is `cursor.ckpt`; it is the floor for retention (its committed offset
  participates in the min-committed protect floor). `DEFAULT_GROUP` in
  `crates/ironbus-server/src/engine.rs`.

- **credit (per-consumer in-flight) and the in-flight window.** Two bounds on
  un-acked work. The in-flight WINDOW is per-GROUP: at most `max_in_flight`
  offsets above the committed cursor (the max-ack-pending bound). CREDIT is
  per-CONSUMER (per-connection): at most `consumer_credit` un-acked messages a
  single connection may hold. The message-count window auto-tunes from a 64 floor
  toward a 2048 ceiling (`DEFAULT_CREDIT_CEILING`, the default) as the consumer
  keeps draining, halving under backpressure and RAM-bounded by the firm
  `consumer_credit_bytes` budget; an explicit `--consumer-credit <= 64` pins the
  historical fixed window. A Flow delivers
  `min(requested, ceiling - already_held, group window)`, so the effective bound
  is the min of the two. `EngineConfig` (`max_in_flight`, `consumer_credit`) in
  `crates/ironbus-server/src/engine.rs`.

- **DLQ / poison / max-deliver.** A message delivered more than `max_deliver`
  times (default 5) is POISON: it is routed to the dead-letter queue (DLQ), a
  second segmented log under `dlq/`, and committed past in its source group rather
  than redelivered forever. The disposition decision is
  `Disposition::DeadLetter`. `crates/ironbus-core/src/delivery.rs`,
  `crates/ironbus-storage/src/dlq.rs`, `Engine::bury`.

- **truncation signal.** A one-time `Poll::Truncated` a group receives when its
  committed cursor has fallen below the oldest retained record (its data was
  force-reaped by the drop-oldest policy). The cursor resets UP to
  earliest-retained and the truncation surfaces exactly once; a later poll no
  longer re-truncates the same gap. What the group knows about later messages
  stays. `WorkGroup::move_up_to` in
  `crates/ironbus-server/src/engine/poll.rs`. The session maps this one
  outcome to the wire `Truncated` frame for a legacy consumer, or to the richer
  consumer-visible `GapMarker` frame (the explicit skipped span `[from, to)` plus
  a reason) for a consumer that negotiated gap-marker support (#346); either way
  the skip is surfaced once and never silent. The marker does NOT change the
  offset lifecycle below: the skipped offsets stay permanently absent (never
  reissued or reused), so I5 (offset monotonic, never-reuse) is unaffected; the
  marker only makes the existing sparse-offset gap EXPLICIT to the consumer.

- **earliest_retained / earliest offset.** The lowest offset still on disk. It
  rises above 0 only once retention or the drop-oldest policy has reaped a prefix.
  A consumer below it is reset with one truncation event.
  `Log::earliest_offset` / `Engine::earliest_retained_offset`.

- **the IO / clock seams.** Two trait boundaries that make the engine
  deterministic and testable. The IO seam is `RandomAccessFile` /
  `Filesystem` (positional reads and writes, `sync_data` versus `sync_all`,
  `set_len`), so storage runs over a real file or an in-memory fault-injecting
  model. The clock seam is `Clock` (a wall clock for record timestamps, a
  monotonic clock for durations); engine logic never reads `SystemTime::now` or
  `Instant::now` directly. `crates/ironbus-storage/src/io.rs`,
  `crates/ironbus-storage/src/fs.rs`, `crates/ironbus-core/src/clock.rs`.

- **MSRV.** Minimum Supported Rust Version: 1.78 (pinned at the workspace root
  and gated by a CI job). It may rise only in a minor release, with the new floor
  always at least 6 months old. `Cargo.toml` (`rust-version = "1.78"`),
  `.github/workflows/ci.yml` (the `msrv` job), README "Key decisions".

- **frozen-tag discipline.** Two related freezes. The on-disk and on-wire formats
  are FROZEN at v1: the format version, the record and segment magics, the field
  offsets, the frame sizes, and the wire frame tags do not change, and dedicated
  tests pin them (`frozen_sizes`, `frozen_values`, the frozen-tag wire test).
  Separately, a RELEASE is cut by pushing a signed version tag, and re-running a
  release for an already-published tag fails closed.
  `crates/ironbus-core/src/format.rs`, `crates/ironbus-proto/`, `RELEASING.md`.

- **durable.** Bytes covering the record have returned from `fdatasync`
  (`sync_data`) on the active segment. There is no separate WAL; the append plus
  its covering fsync is the durable record. See I2.

- **ack.** A producer-visible signal returned only after the record is durable
  (the default level); it carries the assigned offset. See I2.

- **torn tail.** The bytes after the last durable record at the end of the active
  segment, left by a crash or an interrupted write. Recovery truncates them to
  reach the last intact record and reports the dropped span as a `TornTail`
  `LossEvent`. See I1 and I3.

- **loss report / loss event / reason code.** The versioned, structured record of
  everything recovery dropped: a `LossReport` (schema version 1) of `LossEvent`s,
  each a byte span with a `ReasonCode` (`TornTail`, `CorruptRecordHeader`,
  `CorruptRecordBody`, `CorruptSegmentHeader`, `SequenceGap`, each with a frozen
  numeric code). The metrics endpoint and the offline inspector read the same
  shape. `crates/ironbus-storage/src/loss.rs`. See I3.

---

## Where this is enforced, at a glance

| Concern | Crate / file |
| --- | --- |
| Offset, seq, flags, exhaustion-loud ids | `ironbus-core/src/types.rs` |
| Frozen on-disk format constants and offsets | `ironbus-core/src/format.rs` |
| Record frame codec, CRC-before-xxh3, resync | `ironbus-core/src/codec.rs` |
| Committed cursor, acked-ahead, snapshot codec | `ironbus-core/src/cursor.rs` |
| Leases, visibility timeout, fence tokens, hard cap | `ironbus-core/src/lease.rs` |
| Max-deliver / poison disposition, ack vocabulary | `ironbus-core/src/delivery.rs` |
| Clock seam (wall vs monotonic) | `ironbus-core/src/clock.rs` |
| Single durable log, append, sync, recovery, caps | `ironbus-storage/src/log.rs` |
| Per-segment scan, torn-tail and sequence-gap stops | `ironbus-storage/src/segment.rs` |
| Loss report schema, caps, `check_recovery` | `ironbus-storage/src/loss.rs` |
| Resilience checkers I1 to I4 (pure) | `ironbus-storage/src/invariants.rs` |
| Durable checkpoint (two-slot, CRC'd) | `ironbus-storage/src/checkpoint.rs` |
| DLQ sink and exactly-once move | `ironbus-storage/src/dlq.rs` |
| IO seam, fdatasync vs fsync model | `ironbus-storage/src/{io,fs,fault}.rs` |
| Engine: cursor commit, DLQ move, credit, group cap | `ironbus-server/src/engine.rs` |
| The one thread that owns the engine | `ironbus-server/src/actor.rs` |
| The files of a cluster, and who may change them | `ironbus-storage/src/replicated/`, `ironbus-server/src/replicated/` |
