# The durability contract and the levels model

This document says what the broker promises when it confirms a message, how it keeps that
promise, which tests check it, and what the levels are that promise less.

The invariants (I1 to I8) and the terms are explained in [INVARIANTS.md](INVARIANTS.md), the files
on the disk in [WAL.md](WAL.md), their bytes in [CONTRACTS.md](CONTRACTS.md), and the report about
losses in [the `ironbus.loss-report.v1` schema](schemas/loss-report.v1.md).

## In short

> **A confirmed message is on the disk, by default.** With the level `sync`, the broker confirms a
> message only after the `fdatasync` that covers it has returned without an error. So a power loss
> never takes a confirmed message (invariant I2).

- An operator can choose a level that promises less, for more speed: `interval`, `async` or `none`
  ([section 3](#3-the-relaxed-durability-levels-implemented-strictly-opt-in)). `async` and `none` also
  need `--async-loss-ack`, because nothing limits what they can lose.
- The level counts for the default stream. Messages to all other streams are synced before the broker
  confirms them, whatever the level is.
- The broker writes what several producers send at the same time with one `fdatasync` (group commit,
  #177). If the messages are for several streams, each of their logs needs one, and these run at the
  same time if the disk is slow (#1193).
- If an `fdatasync` takes 0.2 ms or more, the next one waits a moment for more messages, but at most
  for half of the time that an `fdatasync` takes, or 1 ms. It waits for the producers that have just
  got their answers, because most of them send the next message at once, and stops when that would cost
  more time than it saves. If several messages are there and nobody is expected back, it waits as long
  as more of them keep coming. That makes syncing cheaper, and changes nothing about the promise: each
  message is confirmed after the `fdatasync` that covers it.
- Two threads do this, one for the default stream and one for all others. So the broker goes on with
  other requests while the disk is busy.
- One producer can have many messages under way, too, whichever streams they are for: it need not wait
  for the answer to one before it sends the next. The answers come in the order of the messages, so one
  can be a little late because the message before it, for another stream, is not durable yet.

---

## 1. The v1 durability contract (ack-implies-durable, I2)

### The statement

No ack is observable for a record that is not already covered by a returned
`fdatasync` on the active segment. The active segment IS the write-ahead log
(ADR 0001); there is no separate WAL file, so "covered by a returned `fdatasync`"
is the whole durability condition. On a power loss, recovery keeps every
acked record and truncates the unsynced, never-acked tail where it is torn; an
acknowledged record is never in that truncated tail, so ACKNOWLEDGED loss on
power loss is ZERO.

This is invariant I2 in [INVARIANTS.md](INVARIANTS.md); this document does not
restate the invariant, it specifies the contract it grounds and maps the
falsification.

### The mechanism (where the guarantee comes from)

Three pieces compose into the contract:

- **Append, then sync, then ack.** `Engine::produce`
  (`crates/ironbus-server/src/engine.rs`) appends the framed, CRC32C'd record to
  the active segment, calls `Log::sync` (which calls `RandomAccessFile::sync_data`,
  i.e. `fdatasync`), and only THEN returns the offset that becomes the producer's
  ack. The append path reserves the next offset and sequence before the write
  returns, so a record is never durably written under an id the log cannot
  advance past (I5).

- **The append actor group-commits, but still acks after the sync.** In the
  server the single logical writer is a dedicated APPEND ACTOR thread
  (`crates/ironbus-server/src/actor.rs`, #177) that owns the `Engine`. It drains a
  batch of queued produces, issues ONE `fdatasync` covering the whole batch
  (`append_no_sync` then `commit_batch`), and only then acks every record in the
  batch. A `PubAck` therefore still follows its covering sync; the batch boundary
  is where the cost is amortized, not where the guarantee is dropped.

- **A failed fsync is fatal, never a silent success.** If the covering
  `fdatasync` returns an error, `Log::sync` (`crates/ironbus-storage/src/log.rs`)
  freezes the writer read-only (the active segment is dropped) and surfaces
  `WriterFrozen` instead of acking. This is the fsyncgate lesson: a storage stack
  that loses an fsync error and then reports success on a retry would ack a record
  that is not durable. IronBus refuses the false success and stops writing. Linux
  also reports a failure only to one of two syncs that run at the same time. So
  each sync of a segment waits for the one before it, and fails if that one has
  failed.

### The proof (the tests that falsify it)

| Property | Test | Where |
| --- | --- | --- |
| The ack never precedes the covering fsync (the I2 ordering property). With the sync gate held closed the actor parks in `commit_batch`, the produce reply is provably NOT ready (`try_recv` errors), and the reply arrives only after the gate opens and the sync returns. | `an_ack_is_sent_only_after_the_covering_fsync_completes_i2` | `crates/ironbus-server/src/actor.rs` |
| Group commit is real: a drained burst of N concurrent produces is made durable by exactly ONE `fdatasync`, not N, while still landing the contiguous offsets `1..=n` in a single total order. | `a_batch_of_concurrent_produces_issues_one_fdatasync_not_n` | `crates/ironbus-server/src/actor.rs` |
| No sync hides that the one before it has failed, although two threads sync the same segment. | `a_new_segment_does_not_hide_that_a_sync_has_failed`, `t7_a_new_segment_waits_for_the_sync_that_runs` | `crates/ironbus-storage/src/log.rs`, `crates/ironbus-server/src/actor.rs` |
| Messages for several streams that wait at the same time need one `fdatasync` for each log, and nobody gets an answer before that. If one of these fails, only the producers of this log hear it. | `messages_that_wait_together_share_their_syncs`, `a_failure_only_concerns_its_log` | `crates/ironbus-server/src/actor/named/tests.rs` |
| No acknowledged record is lost across a power loss: every synced (acked) prefix recovers exactly, monotone and intact; the unsynced tail does not survive and was never acked. Swept at EVERY op boundary, with and without segment rolling, and over a holed (reordered / partial) unsynced tail. | `power_loss_at_every_boundary_no_roll`, `power_loss_at_every_boundary_with_rolling`, `power_cut_with_a_holed_unsynced_tail_loses_no_acked_record`, `power_loss_recovers_the_durable_prefix` | `crates/ironbus-storage/tests/crash_recovery.rs` |

The "ack never precedes the condition" property the #50 acceptance asks for is
exactly the `..._i2` actor test above. The condition is the covering
`fdatasync`; the test holds the fsync open and proves the ack cannot arrive while
it is held.

---

## 2. The fsyncgate and crash-after-create gates

These are the two crash classes #50 names specifically, both already covered.

### fsyncgate: no false success, and the writer freezes

The fsyncgate failure mode is a storage layer that observes an `fdatasync` EIO,
drops it, and then reports success when the caller retries, acking a record that
never reached stable storage. IronBus injects exactly that fault and asserts the
opposite outcome:

- `fatal_fsync_freeze_loses_no_acked_record`
  (`crates/ironbus-storage/tests/crash_recovery.rs`): with the previously-acked
  prefix already synced, an unsynced tail is appended and the next `fdatasync` is
  made to fail. `Log::sync` returns `WriterFrozen`, the writer is no longer
  writable, and the durable mark never advanced past the acked prefix. The
  accompanying power loss then recovers EXACTLY the acked prefix: no false
  success, no lost acked record, no resumed writing on a failed barrier.
- `fatal_fsync_freeze_during_a_roll_loses_no_acked_record` (same file): the same
  freeze, but the faulting sync is the seal's `sync_all` inside a segment ROLL,
  not an explicit `Log::sync`. The acked prefix written before the roll still
  survives.
- The fsync-EIO crash class is swept across many workloads and freeze points by
  the property test `a_sync_fault_at_any_point_loses_no_acked_record` (same
  file), which also asserts the armed fsync genuinely froze the writer so the
  property is never vacuous, and by the seeded multi-fault sweep
  `recovery_under_an_arbitrary_seeded_fault_holds_the_invariants`.

### crash-after-create: a freshly created segment survives via the parent-dir fsync

A new segment's directory entry is only durable once the PARENT DIRECTORY is
fsynced; a crash after the inode is created but before the dir entry is durable
could otherwise lose the whole segment. IronBus fsyncs the directory at creation:
`Log::start_segment` (`crates/ironbus-storage/src/log.rs`) writes and syncs the
header, then calls `Filesystem::sync_dir`, so "a freshly created segment survives
a power loss right after creation" (WAL.md). The roll-forward case (a crash that
sealed the highest segment but never created its successor) is exercised by
`recovery_fails_closed_when_a_fault_strikes_the_roll_forward`
(`crates/ironbus-storage/tests/crash_recovery.rs`): the clean path genuinely
rolls forward and creates the next segment (anti-vacuity), and each write-side
fault on that create-write-sync path fails recovery CLOSED with a typed error
rather than vanishing a segment or recovering a silent partial.

### group commit: syncs-per-record < 1 under concurrent load

`a_batch_of_concurrent_produces_issues_one_fdatasync_not_n` already proves the
syncs-per-record ratio drops below 1 under a concurrent burst: N produces, one
sync. The engine-level observation that the fsync-duration histogram records one
observation per `commit_batch` (so the N-produces-one-sync amortization above
contributes a single fsync sample, not one sample per message) is in
`produce_records_one_fsync_observation_each` and the `commit_batch` accounting in
`crates/ironbus-server/src/engine.rs`.

---

## 3. The relaxed durability levels (IMPLEMENTED, strictly opt-in)

These levels are for operators who accept the loss that is stated here. The default
is the level `sync` in section 1. A level counts for the default stream only.
It is wired through `EngineConfig::durability_level`; `commit_batch` issues
the covering `fdatasync` under `sync`, forces one on the `interval` window, and
defers it under `async`/`none` (advancing the visible head via
`Log::flush_no_sync`). A segment roll's seal and a clean-shutdown flush
(`Engine::force_sync`, called by `checkpoint_all_groups`) are the relaxed levels'
opportunistic / final barriers.

### The level model

| Level | What it does | When the ack fires | Worst-case ACKNOWLEDGED loss on power loss | Power-loss safe? | Status |
| --- | --- | --- | --- | --- | --- |
| `sync` (the default) | ack only after the covering `fdatasync` returns; the group-commit batcher amortizes the sync but never acks before it | AFTER the covering `fdatasync` returns `Ok` | ZERO (a torn unsynced tail is truncated and was never acked) | yes | IMPLEMENTED |
| `interval` | ack once the record is in the OS page cache; a background window issues an `fdatasync` every `flush_interval_ms` of monotonic time, or after `flush_max_bytes` of unsynced record bytes, whichever first | AFTER the `write()` to the page cache, BEFORE the windowed `fdatasync` | BOUNDED: at most the records acked since the last completed `fdatasync`, bounded by the SMALLER of the time window and the byte budget | NO (acked-but-unsynced records in the open window are lost on a power cut) | IMPLEMENTED |
| `async` | ack once the record is in the page cache; an `fdatasync` happens only OPPORTUNISTICALLY (on a segment roll's seal, on a clean shutdown) | AFTER the `write()` to the page cache; the `fdatasync` is asynchronous to the ack | UNBOUNDED until the next `fdatasync`: every record acked since the last sync, with no IronBus time or byte ceiling (bounded only by the OS dirty-writeback window) | NO | IMPLEMENTED, gated behind an explicit data-loss acknowledgement |
| `none` | the same as `async` | as with `async` | as with `async` | NO | IMPLEMENTED, gated behind an explicit data-loss acknowledgement |

The precise ack timing and bound, per level:

- **`sync`**: the ack is released only AFTER `Log::sync` (the covering
  `fdatasync`) returns `Ok`, so the record is durable when the producer sees the
  `PubAck`. Worst-case loss is ZERO: on a power cut recovery only truncates
  the unsynced tail, which was never acked.
- **`interval`**: the ack is released after the record's bytes are in the OS page
  cache (the visible head advances via `Log::flush_no_sync`), which happens
  BEFORE the windowed `fdatasync`. A background window forces a covering
  `fdatasync` every `flush_interval_ms` of MONOTONIC time (via the clock seam, so
  an NTP step never mis-fires it, I6) OR once `flush_max_bytes` of unsynced record
  bytes accumulate, whichever comes first. The EXACT worst-case loss bound is the
  records acked since the last completed `fdatasync`, which is bounded by the
  SMALLER of those two triggers: a crash loses AT MOST one flush window's worth of
  acked records, never more.
- **`async`**: the ack is released after the page-cache `write()`; no periodic
  `fdatasync` is forced. The fsync is asynchronous to the ack and happens only
  when a segment rolls (the seal fsyncs the sealed segment) or at clean shutdown.
  Worst-case loss is UNBOUNDED until the next of those events: every record acked
  since the last sync, with no IronBus-imposed time or byte ceiling (only the OS
  dirty-writeback window eventually flushes the page cache).
- **`none`**: does the same as `async`. It is another name for it.

A consumer gets a message as soon as it is visible, so with a relaxed level it can also
confirm one that a power loss takes away. New messages get the offsets of the lost ones
then. So the start corrects what is saved about those: a position is set back to the end of
the log, delivery counts are removed, and a new message is dead-lettered even if a lost one
with the same offset was. The group gets the new messages, and the log has a warning with
its old position and the new end. The broker does not know a position that a consumer keeps
itself. Such a consumer should ask for the end of the stream when it connects, and go on
from there if its own position is beyond it. Once enough new messages have come, it cannot
notice any more that it has missed some.

### The opt-in contract

Because `interval`, `async`, and `none` weaken I2, they are gated, not free flags:

- **Off by default, always.** The default is `sync`. An operator gets a relaxed
  level only by setting `--durability-level` (or `IRONBUS_DURABILITY_LEVEL`)
  explicitly; there is no implicit downgrade. A broker run with no durability flag
  is the historical power-loss-safe broker.
- **An explicit loss acknowledgement for `async`/`none`.** The unbounded-loss
  levels refuse to BOOT unless `--async-loss-ack` (the explicit
  `i-accept-acknowledged-data-loss`-style acknowledgement) is set: a fail-closed
  usage error (exit 1) before any listener opens. `interval`'s loss is bounded by
  the operator-chosen window, so it is opt-in but NOT gated behind this flag;
  however, an `interval` with BOTH triggers at `0` is refused (it would silently
  degrade to the unbounded `async` behavior without the acknowledgement).
- **The broker LOUDLY announces a waived I2.** When any relaxed level is active
  the broker logs a startup WARN that I2 is WAIVED, that the broker is NOT
  power-loss safe, and the worst-case acknowledged loss for the active level, on
  every boot. The default `sync` logs no such warning.
- **The loss is part of the contract, and reported.** A relaxed level's bound is a
  number the operator is choosing. An ack under a relaxed level is a weaker
  promise and is documented as such, never presented as the durable ack.

### The #14 configuration keys (implemented)

These follow the existing `serve` flag and `DEFAULT_*` constant conventions (see
[CLI.md](CLI.md)) and are wired under [#14](https://github.com/ELares/IronBus/issues/14).

| key | flag | scope | default | bounds | meaning |
| --- | --- | --- | --- | --- | --- |
| `durability_level` | `--durability-level` | global | `sync` | `sync` \| `interval` \| `async` \| `none` | the level; `sync` is the power-loss-safe default |
| `flush_interval_ms` | `--flush-interval-ms` | global | `1000` | `>= 0` | `interval`: max MONOTONIC ms an acked record may be unsynced (`0` disables the time trigger) |
| `flush_max_bytes` | `--flush-max-bytes` | global | `1048576` | `>= 0` | `interval`: max unsynced record bytes before a forced `fdatasync` (`0` disables the byte trigger) |
| `async_loss_ack` | `--async-loss-ack` | global | `false` | bool | must be `true` to select `async` / `none` (the explicit data-loss acknowledgement) |
| `wal_fsync_headroom_bytes` | `--wal-fsync-headroom-bytes` | global | `0` = OFF | bytes (`0` = unbounded) | the fsync-headroom admission credit (#378): caps the un-fsynced backlog. Under `sync` it throttles the group-commit backlog (a RAM guard); under a relaxed level it CAPS THE LOSS WINDOW in bytes by shedding new produces once the backlog fills |

The fsync-headroom credit (`wal_fsync_headroom_bytes`, #378) is the admission-time
companion to the `interval` byte trigger: where `flush_max_bytes` periodically FLUSHES
the unsynced tail, the headroom THROTTLES OR SHEDS NEW produces once the unsynced
backlog reaches the bound, so under a relaxed level the worst-case acknowledged loss is
held within the configured headroom even without a periodic flush. It reuses the same
`unsynced_bytes()` frontier this section tracks and is decided before the append, so it
never drops an accepted record. Off by default (the un-fsynced frontier is then bounded
only by the level's own barriers). See
[BACKPRESSURE.md, Part C](BACKPRESSURE.md#part-c-fsync-headroom-admission-credits-378).

The crash harness drives each level through crash-at-every-step and asserts the
row's stated loss bound: zero for `sync`, bounded-by-the-window for `interval`,
and the declared window for `async`/`none` (the engine durability tests in
`crates/ironbus-server/src/engine.rs`, e.g.
`async_loses_the_unsynced_tail_on_a_power_cut_but_sync_loses_nothing_same_harness`
and `interval_acks_within_the_window_and_a_crash_loses_at_most_the_window`).

---

## 4. What has not been measured

How much faster the relaxed levels are on the SD cards and eMMC of small ARM devices, and how much
is then at risk, has not been measured yet. It takes a real device, because an emulated power loss
does not show what the controller of a card does. [SLO.md](SLO.md) has the targets, and
`crates/ironbus-bench/` the tool for it (#19, #111).

---

## 5. The durable per-message delivery count (#547): MaxDeliver -> DLQ across crashes

Poison-message containment is durable state, not a best-effort in-memory
counter. NATS's redelivery count is volatile (lost on every server restart) and
its default `MaxDeliver=-1` is unlimited, so a poison message there can
redeliver forever across restarts. IronBus persists each in-flight message's
delivery count (`attempts.ckpt` / `attempts-<hex>.ckpt` /
`streams/<hex>/attempts-<hex>.ckpt`, #358/#60/#681) and RESUMES it on open, so
`MaxDeliver -> DLQ` (default 5, unlimited only by explicit opt-in) fires even
across crashes. The honest contract, exactly:

- **What survives a clean restart (SIGTERM drain or clean disconnect):** every
  group's attempt counts as of the final flush — the drain checkpoints every
  group, and a clean disconnect flushes a group with anything in flight. No lag.
- **What survives kill -9:** every count as of the last completed
  attempt-snapshot write. Writers fire on the cursor-interval tick, the
  clean-disconnect flush, the graceful-shutdown drain, hot-set eviction, AND —
  because a poison retry loop never advances the cursor, so none of those are
  guaranteed to fire — the #547 REDELIVERY-DRIVEN trigger: any engine pass that
  granted at least `attempts_flush_redeliveries` redeliveries (attempt >= 2;
  default threshold 1, `0` disables, a larger value amortizes further) ends with
  one snapshot write, amortized over the pass. The durable lag is therefore
  bounded in DELIVERIES, not wall-clock or cursor distance: at most the current
  pass's redelivery grants, plus a message's very first attempt (attempt 1
  deliberately never schedules a flush — that would be a per-delivery fsync on
  the hot path).
- **The guarantee:** a poison message NEVER redelivers unboundedly across
  restarts. The recovered count never regresses below the durable floor (every
  snapshot writer persists live leases UNION carried counts, the #565 rule, so a
  flush in any partially-recovered state can only raise a count), and the count
  resumes and reaches `MaxDeliver`; the worst case is lag-extra observed
  deliveries — `MaxDeliver + 1` total for a kill -9 that lands before the first
  redelivery ever becomes durable, more only under a raised amortization
  threshold or a disabled trigger (then bounded by the legacy interval /
  disconnect cadence within each run). Late by the lag, but it always fires.
- **With very many messages in delivery:** a group's file has room for 2,729
  counts. A group can only have more messages in delivery at once with a
  `--max-in-flight` above the default of 1,024, as in the profile `throughput`.
  Then those are saved that have been delivered most often, and the others count
  from 1 again after a restart.

Proven by: `engine::tests::a_redelivery_schedules_a_durable_attempts_flush_*`
(the trigger, no cursor advance, exactly `MaxDeliver` total across the kill),
`an_unclean_kill_before_any_redelivery_costs_at_most_one_extra_delivery` and
`a_threshold_of_zero_disables_the_trigger_and_the_dlq_fires_late_but_fires`
(the lag bounds), `a_partial_reclaim_flush_never_regresses_a_still_carried_sibling_count`
(the never-regress rule), the named-group / named-stream legs, and the
end-to-end `effectively_once.rs` scenario 5
(`max_deliver_dead_letters_after_a_kill_minus_nine_mid_retry_never_redelivers_forever`),
which drives the real binary through nack, kill -9, restart, and the offline
DLQ dump.

---

## Cross-references

- [INVARIANTS.md](INVARIANTS.md): invariant I2 (ack-implies-durable) and the
  canonical glossary terms `durable`, `ack`, `torn tail`.
- [WAL.md](WAL.md): the active-segment-is-the-WAL model, the append-actor /
  group-commit (#177), the parent-directory fsync on segment creation, and the
  torn-tail truncation on recovery.
- [SLO.md](SLO.md): the durability-mode rows (`group-commit fdatasync`, `async`
  page-cache `not power-loss safe`, `sync-per-message`) and the ratification
  process for the device curve.
- [EDGE_TUNING.md](EDGE_TUNING.md): the levels on small devices.
- [The `ironbus.loss-report.v1` schema](schemas/loss-report.v1.md): the
  structured, versioned report every truncated or skipped span is recorded in.
- Issues: [#50](https://github.com/ELares/IronBus/issues/50) (this harness),
  [#6](https://github.com/ELares/IronBus/issues/6) (durability parent),
  [#177](https://github.com/ELares/IronBus/issues/177) (append actor + group
  commit), [#55](https://github.com/ELares/IronBus/issues/55) (the in-flight
  block-layer fault seam), [#14](https://github.com/ELares/IronBus/issues/14)
  (config keys), [#19](https://github.com/ELares/IronBus/issues/19) (SLO and the
  device curve).
