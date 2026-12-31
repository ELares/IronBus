# Metrics and the resilience-observability contract

This is the normative catalog of the metrics IronBus renders on `GET /metrics`
(Prometheus text exposition format), and the **resilience-observability
contract** (#96): every event the resilience machinery sheds, drops, skips,
dead-letters, truncates, force-reaps, or loses on recovery increments a
**stable-named, documented counter**, so no resilience event is ever silent and
the taxonomy can never silently drift.

The contract has three parts:

1. A **frozen taxonomy**: the complete set of resilience counter names is pinned
   by a test (`the_resilience_counter_taxonomy_is_frozen` in
   `crates/ironbus-server/src/health.rs`), modeled on the frozen wire-tag tests.
   Adding, removing, or renaming a resilience counter is therefore a deliberate,
   test-gated edit, not an accident.
2. Each counter is incremented **at the exact event site**, and a test drives the
   event and asserts the increment.
3. Each counter is **documented here** with its name, the event that increments
   it, and its resilience meaning (shed vs drop vs skip vs dead-letter vs
   truncation).

The endpoint shares `/metrics`'s loopback / trusted-network trust model (the
#105 / #107 threat model, see [THREAT_MODEL.md](THREAT_MODEL.md)); it carries no
secret material and no mutating action.

## Resilience counters (the frozen taxonomy)

Every name below is an `ironbus_*_total` counter. The set is frozen: the test
asserts `/metrics` renders **exactly** this set (plus the gauges and the fsync
histogram below). A second, broader golden test
(`the_metric_name_and_type_contract_is_frozen`, #99) pins the **complete**
`(metric name, Prometheus type)` set across counters, gauges, and histograms, so
any rename, type change, or unit change (a unit lives in the name suffix, so a
unit change is a name change) fails CI until this contract and this doc are
bumped deliberately (#22). The metric and label names are a stability contract: a
dashboard or the `ironbus admin` CLI must never be broken by an unannounced
rename. Counters are monotonic statistics (they only increase). They
are **durable across a restart** (#98): the broker snapshots them to a CRC'd
`counters.ckpt` on the cursor-checkpoint cadence and on the graceful-shutdown
flush, and seeds them from that snapshot at startup, so a restart no longer
zeroes the operational history. Because the snapshot is on a cadence (not an
fsync per increment), a crash loses at most the increments since the last
snapshot: the resumed value is a monotonic **lower bound**. The counters are
strictly an observability aid, so a torn or missing `counters.ckpt` recovers as
all-zeros and never blocks startup or touches the durable log, cursors, or DLQ
(recovery-loss gauges are independently repopulated from the last recovery's
loss report).

The **recovery-loss family** is more exact: `ironbus_records_skipped`,
`ironbus_bytes_skipped`, and what recovery contributes to `ironbus_last_skip_offset`
(#307). A log reports a loss only once, when it is opened: then an unfinished write is cut
off, and a finished segment notes how many of its records are damaged. So the broker adds
the losses of all logs to these values, and saves them before it takes any requests. Only a
crash during the start itself can still lose them. If that save fails, the next one
on the usual cadence has them. Each start that raises one of these values increments
`ironbus_counter_checkpoint_repair_total` once.

Everything else retains the **snapshot-only lower bound** from #306: the operational
counters (produced, delivered, acks, dead-lettered, reaped, ...), the
**consumer-truncation** counters `ironbus_truncations_total` /
`ironbus_truncated_records_total`, the **damage** counters
`ironbus_damage_skips_total` / `ironbus_damage_skipped_records_total`, and what
truncations and damage contribute to `ironbus_last_skip_offset`. For all of those a
`kill -9` can still lose the increments since the last cadence snapshot.

| Counter | Event that increments it | Resilience meaning |
|---------|--------------------------|--------------------|
| `ironbus_produced_total` | A message is appended by `produce`. | Throughput baseline (the denominator for shed/drop rates). |
| `ironbus_produced_bytes_total` | Logical message bytes (key + headers + payload) appended by `produce`. | Throughput / flash-wear baseline. |
| `ironbus_produce_rejected_total` | A `produce` to any stream, or a `TxnPrepare` for one, is rejected because its durable log is at or over its byte cap (`max_total_bytes`) or the disk is full, and deleting old messages is not allowed or does not help, or because the daily write budget is used up. Nothing is written and no offset advances. | **Shed** (drop-new backpressure): the broker refuses the *new* write to protect the disk. The producer is told; nothing already durable is lost. |
| `ironbus_delivered_total` | A delivery is handed out by `poll` (a redelivery counts again). | Delivery baseline. |
| `ironbus_redelivered_total` | A delivery whose lease had expired and the message was redelivered. | **Redelivery**: at-least-once retry, not loss. The signal that consumers are not acking in time. |
| `ironbus_dead_lettered_total` | A message is dead-lettered: it exceeds `MaxDeliver`, or (with a dead-letter exchange configured) a TTL-expired/rejected message is routed to it. The message is committed past and moved to the dead-letter sink, recording the reason. Each partition and each priority level has a sink of its own. | **Dead-letter**: a poison/expired/rejected message is removed from the main flow into the (default or configured) dead-letter sink rather than looping forever or vanishing. |
| `ironbus_expired_total` | A message's per-message/per-stream TTL has passed when a consumer reaches it, so it is skipped on read (never delivered) and committed past — its bytes reclaimed by the segment retention reap. Counts only the **reclaimed** (not dead-lettered) expiries; a TTL expiry routed to a dead-letter exchange increments `dead_lettered` instead. | **Expire-and-reclaim**: a perishable message ages out without delivery. Bounded (no per-message timer; piggybacks the reap) and **accounted** (every expiry is in exactly one of `expired` or `dead_lettered`, never a silent drop). |
| `ironbus_dlq_records_total` | A record is durably written to the dead-letter sink. | DLQ depth (survives restart): the durable complement of `dead_lettered`. Always `0` with `--storage memory`, which does not store dead letters. |
| `ironbus_acks_total` | A commit via `ack` (a `term` commits through the same path). | Commit baseline. |
| `ironbus_segments_reaped_total` | A whole old **sealed** segment is reclaimed by **consumer-safe** retention (the size, age, or count bound). | **Reclaim, loss-free**: only fully-consumed segments are freed. Space reclamation, never consumer-visible loss. |
| `ironbus_segments_force_reaped_total` | A whole old sealed segment is **force-reaped** by the disk-full **drop-oldest** policy to make room for a `produce` to any stream at its byte cap or on a full disk, ignoring consumer safety. | **Drop-oldest**: the data-loss-bearing reclamation. May delete records a slow consumer has not consumed; that consumer then sees a one-time truncation. |
| `ironbus_truncations_total` | A consumer's cursor had fallen **below the oldest retained record** (its data was force-reaped out from under it) and `poll` surfaces a one-time `Poll::Truncated`, resetting the cursor up to `earliest_retained`. One event per surfaced truncation (the same gap never re-counts). | **Skip**: a live consumer loses the span `[old_cursor, earliest_retained)`. Counted the moment it is surfaced so the skip is never silent. The consumer-side complement of `segments_force_reaped`. |
| `ironbus_truncated_records_total` | The sum of the skipped record span over every `Poll::Truncated`. | The **record count** lost to truncations (the span of `ironbus_truncations_total`). A **consumer-truncation** quantity, so it keeps #306's snapshot-only lower bound (#307). |
| `ironbus_damage_skips_total` | The next messages for a consumer group are **damaged on disk** (their records fail their checksums), so the group is moved past them and its consumer is told. A streaming consumer that reads the same place again is told, and counted, again. | **Skip**: these messages are lost. The broker's log says where (see [Logs](#logs)). |
| `ironbus_damage_skipped_records_total` | The sum of the skipped record span over every such skip. | The **record count** behind `ironbus_damage_skips_total`. Several groups that pass the same damage each count it. |
| `ironbus_counter_checkpoint_repair_total` | A start of the broker has found losses in a log, and has added them to `ironbus_records_skipped` and `ironbus_bytes_skipped` or raised `ironbus_last_skip_offset` (#307). | **Recovery after a crash**: how many starts have found that something was lost, which includes an unfinished write that a crash has cut off. Zero after clean stops. |
| `ironbus_consumer_labels_dropped_total` | A new consumer is refused a distinct `ironbus_consumer_lag_records{consumer}` series because the **1024-series cardinality cap** was reached; its lag is folded into `{consumer="__overflow__"}` instead (#97). | **Cardinality shed**: the registry refuses an unbounded number of distinct consumer labels (which would OOM the very node metrics protect), but the dropped label and its lag are never silent. An operator's cardinality-pressure signal. |
| `ironbus_dedup_hits_total` | An opt-in dedup `produce` carried a `msg_id` already seen within the producer's bounded window, so the broker returned the **original** offset (`PubAckDuplicate`, `duplicate = true`, `rc = 0`) and appended **no** second copy (#33). | **Dedup hit (benign)**: the effectively-once window absorbed a producer's retry rather than double-storing it. A non-zero rate means idempotent retries are being deduplicated, never an error. |
| `ironbus_dedup_out_of_window_total` | A `msg_id` aged out of a producer's window by the **time** bound (its dedup protection lapsed), so a later republish of that id would create a new offset rather than dedup (#33). | **Out-of-window**: the "is the dedup window too small for the retry interval" signal an operator watches to size `--dedup-max-ids` / `--dedup-window-ms`. |
| `ironbus_producer_out_of_order_total` | An **idempotent-producer** `produce` carried a monotonic `sequence` that skipped past the next-expected (`seq > last-accepted + 1`, a gap), so the broker **rejected** it (the Kafka `OutOfOrderSequence` rule) and appended nothing (V2-M8, #638). | **Out-of-order rejection**: a silent reorder is refused so a later retry of a skipped seq can never double-append, keeping the effectively-once guarantee intact. A non-zero rate means a producer's sequence stream has a genuine gap (a lost in-flight publish, a client bug, or messages that a power loss took away under a relaxed durability level). A [link](LINKS.md) adds one for each stream when it connects, because it asks for the next number in this way. A sequenced retry *hit* shares `ironbus_dedup_hits_total` (the same observable as a `msg_id` dedup hit); the **durable** per-producer high-water that survives a restart, a crash and a long offline gap carries no separate gauge. |
| `ironbus_transactions_timed_out_total` | Nobody has ended a **transaction** within `--txn-timeout-ms` (15 minutes), so the broker has rolled it back (#640, [RECOVERY.md section 9.4](RECOVERY.md)). | **Rolled back**: nobody gets its message. If the producer of the transaction still wants to commit it, it gets an error. |
| `ironbus_codel_shed_total` | A NEW `produce` is shed by the **CoDel** time-in-queue (sojourn) control: the standing produce-admission latency stayed above `--codel-target-ms` for a full `--codel-interval-ms` window (#68). | **Load shed** (latency backpressure): the broker refuses the *new* write to protect tail latency. Decided BEFORE the append, so it NEVER drops an already-accepted record (I2 holds). The producer is told via a typed "shed under load" reply. Zero unless CoDel is enabled. |
| `ironbus_codel_backstop_shed_total` | A NEW `produce` is refused because the durable log is at its byte cap (`max_total_bytes`), or because the daily write budget is used up, whatever CoDel says (#68). | **Shed**: the log is full. `ironbus_produce_rejected_total` counts the same refusals. It is here next to `ironbus_codel_shed_total` so that one can see which limit it was. |
| `ironbus_codel_interval_resets_total` | CoDel detected a **suspend gap** (the monotonic clock jumped past a multiple of `--codel-interval-ms` with no intervening activity) and RESET its window, discarding the across-gap sojourns (#68). | **Suspend-safe**: a sleeping edge device that resumed did NOT misfire a burst of false sheds. A non-zero rate is benign (it means the suspend reset worked), not a loss. |
| `ironbus_retry_shed_total{side="broker"}` | A REDELIVERY is THROTTLED broker-side by the **retry budget** that all clients share (the Google SRE accept-based adaptive throttle): the broker's recent accept rate fell, so the redelivery is DEFERRED (its lease deadline pushed out by the attempt's backoff), spacing the storm out (#69, #402). The `side` label is `broker` (the broker-side re-check; a future client library mirrors it as `client`). | **Anti-amplification, NO data loss**: a redelivery storm is rate-limited, but the throttle DEFERS (never drops): every at-least-once message still eventually redelivers until `MaxDeliver` routes it to the DLQ. Zero unless the retry budget is enabled. |
| `ironbus_fire_and_forget_shed_total` | A fire-and-forget (QoS-0) message is DROPPED by the **token bucket** of this tier because either bucket (message or byte) was empty (#69, #11). The producer set the `PUB_FLAG_FIRE_AND_FORGET` PUB flag and did not wait for a `PubAck`. | **Uncontrolled-tier cap**: the QoS-0 path is bounded to its configured rate so it cannot bypass the consumer-credit brake or starve credited traffic; the QoS-0 producer accepts the drop by contract. It sheds fire-and-forget messages and NOTHING ELSE (the at-least-once path is untouched). Zero unless the bucket is enabled. |
| `ironbus_egress_shed_total` | The **AIMD** egress limiter throttled a Flow batch below what the consumer wanted because it was falling behind (a would-block at the egress grant with a near-full in-flight set, or a nack), so the effective per-consumer egress credit was multiplicatively decreased (#69, #402). | **Egress backpressure**: a consumer falling behind has its effective egress credit halved (within the negotiated #292 cap) rather than the broker piling on, then it recovers additively as the consumer acks promptly. Zero unless the AIMD is enabled (`--egress-limit` non-zero). |
| `ironbus_wal_fsync_headroom_shed_total` | A NEW `produce` is shed by the **fsync-headroom** admission credit (#378): the un-fsynced (buffered-but-not-durable) backlog was at the configured `--wal-fsync-headroom-bytes` and a group-commit drain could not free it (only reachable under a relaxed durability level that defers the fsync). | **Un-fsynced backlog bound** (a memory / loss-window guard): the broker refuses the *new* write to keep the un-fsynced frontier within the headroom. Decided BEFORE the append, so it NEVER drops an already-accepted record (I2 holds). Under the default `sync` level the headroom THROTTLES (drain-then-admit) instead of shedding, so this stays `0` there; a rising value is a relaxed-level broker capping its loss window. |
| `ironbus_torn_tail_repairs_total` | A torn/unsynced tail is truncated to the longest valid prefix at recovery (#575). One increment per `TornTail` loss event a recovery run dropped, across **every log the open recovers** (#1130): the root log, each named per-stream log, the shared WAL, and every partition sub-log. | **Power-loss repair, NOT data loss**: the common brownout case, the tail bytes were never fully written. The unlabeled half of the recovery-EVENT family; the marquee NATS-can't recovery signal (NATS's truncate-and-drop recovery is silent). |

### Recovery-event counters (the marquee NATS-can't series)

The recovery-EVENT counters (#575) count corruption recovery as it happens, so an
operator can **alert on recovery actually firing**. They are the flagship
"IronBus can, NATS can't" differentiator: NATS has **no corruption-recovery metric
at all** — its truncate-and-drop recovery is silent and unbounded (#7549/#7556), so
its only signal is a missing message an operator discovers downstream.

Each start of the broker counts as one run. Its `outcome` is the **worst** loss in any of
the logs that it has opened (#1130): those of the default stream, of each named stream, of
the shared WAL, of the partitions, of the dead letters, and of the transactions. They are
one aggregate family, not a per-stream label, to keep the cardinality fixed. A log reports
only what is new, so nothing is counted twice. A start that has found something saves the
counters at once. A named stream that is opened again while the broker runs, because it was
closed to stay within `--max-open-streams`, adds its losses too, but no run.

| Counter | Event that increments it | Resilience meaning |
|---------|--------------------------|--------------------|
| `ironbus_recovery_runs_total{outcome="clean"}` | A recovery run completed with **no loss event** (the clean-shutdown / no-corruption case). | Baseline: how often the broker opened cleanly. The denominator for a "fraction of opens that needed a repair" alert. |
| `ironbus_recovery_runs_total{outcome="torn_tail_truncated"}` | A recovery run's only loss was a **torn/unsynced tail** truncated to the longest valid prefix (no data loss). | **Power-loss repair**: the common brownout case. A non-zero rate is expected on an edge fleet, never alarming. |
| `ironbus_recovery_runs_total{outcome="quarantined"}` | A recovery run dropped at least one **data-loss corruption span**, copied to the `quarantine/` forensic store first. | **Corruption recovered, bounded + reported**: the I3-capped, quarantine-preserving recovery NATS cannot do. The alert signal that real bytes were lost (and forensically preserved). |
| `ironbus_recovery_runs_total{outcome="data_loss"}` | A recovery observed real data loss with **no quarantine capture** — today, the shared WAL's demux scan found **undecodable-tag records** (#1130): durable records whose stream tag was absent/invalid, delivered to NO stream, with nothing quarantined (the record stays on disk; see `ironbus_shared_wal_undecodable_records`). Also fires for a future capture failure (e.g. the quarantine store over its cap). | **Uncaptured loss, the worst bucket**: the alert signal that loss happened AND forensics were not preserved. The loss is still bounded + reported (the gauge carries the count). |
| `ironbus_corruption_repairs_total{artifact="segment"}` | A **damaged span in a log** was given up when the broker opened the log (#1130): that of the default stream, of a named stream, of the shared WAL, of a partition, or of the transactions. Its bytes were copied to `quarantine/` first. What the offline `ironbus repair` gives up is not counted here, only in its own output. | **Segment corruption repaired**: the headline corruption signal. NATS has **no** corruption-repair metric. |
| `ironbus_corruption_repairs_total{artifact="cursor"}` | Reserved, always `0`: a damaged position of a consumer group counts in `ironbus_checkpoint_damaged_total{artifact="cursor"}`. | Reserved, frozen up front. |
| `ironbus_corruption_repairs_total{artifact="dlq"}` | The same in a log of dead letters. | **Dead letters lost**: copies of messages that nobody could process. |
| `ironbus_checkpoint_damaged_total{artifact}` | A dual-slot checkpoint opened with **both** slots carrying a nonzero sequence yet **both** failing their CRC, which is impossible from any crash (each write touches one slot, so a crash tears at most one), so provable **external** damage (bit rot / a lost extent), NOT the never-written `None` the pre-#1142 open collapsed it into (#1142). For `cursor`, a payload that is intact but that this version cannot read counts too. `producer_seq` is about `producers-0.ckpt` and `producers-1.ckpt`, which have one save each instead of two slots: it counts if both are damaged, or were written by a later version. `shared_wal_reap` counts in the same way for `reap-0.ckpt` and `reap-1.ckpt`, but if a later version has written them, the broker does not start. One increment per damaged open, by on-disk `artifact` (`cursor`, `attempts`, `counters`, `producer_seq`, `shared_wal_reap`, `bindings`, `cold_manifest`, `written`). For `written`, the count of the daily write budget begins again. The broker warns and recovers as **empty**. The load-bearing checkpoints (`bindings`, `shared_wal_reap`, `cold_manifest`) keep their own downstream fail-closed guards (a loud NoStream; the physical-earliest cross-check; the manifest fail-closes an undecodable payload), so empty-recovery is never a silent correctness loss. | **External-damage detection, observable + non-fatal**: turns a formerly SILENT empty-recovery into a LOUD, alertable data-availability event without making it a broker-won't-start regression. NATS has no analogue. |
| `ironbus_cold_offload_errors_total{reason}` | A best-effort tiered-storage (#643) offload FAILED on the retention tick, by `reason` (`cold_store` = a `put`/`get` transport error or no backend configured; `other` = the manifest at its slot cap, a local IO error, etc.). Offload runs AFTER a produce's commit, so a cold-store outage must never fail the produce: the broker `warn!`s, increments this counter, and CONTINUES — the segment stays local and the next tick retries. | **Degraded-tiering detection, non-fatal**: a non-zero value means cold data is not being tiered out (a backend outage or a full manifest), without ever taking writes down. NATS has no tiered-storage analogue. |
| `ironbus_housekeeping_failures_total{step}` | Something that the broker does beside storing and delivering messages FAILED, by `step`: `retention` (deleting old segments), `compaction`, `idle_groups` (dropping idle consumer groups from memory, for which their positions are written to disk, or removing expired ones from the disk), `positions` (writing the position of a consumer group), `transactions` (deleting what nobody needs any more from `txn/`, #640), or `dead_letters` (copying a message to the dead letters). The broker logs a warning and goes on, and no message is lost. It tries again after 10 seconds, in the log that is affected, and a position with the next confirmation. A message that cannot be copied to the dead letters stays with its group, which goes on with the messages after it, and it is tried again when its visibility timeout is over. If compaction fails again, it waits twice as long each time, up to about ten minutes. Counted since the broker started. | **Clean-up that lags behind**: a single failure is harmless. If it goes on, old messages keep their disk space, groups get messages again after a crash, or messages that nobody can process fill the window of their group, and `error` in the log says what is wrong. |

`ironbus_recovery_runs_total`, `ironbus_corruption_repairs_total`,
`ironbus_checkpoint_damaged_total`, `ironbus_cold_offload_errors_total`, and
`ironbus_housekeeping_failures_total` are **labeled**
`_total` counters, so (exactly like
`ironbus_retry_shed_total{side}`) their sample lines are excluded from the
unlabeled-`_total` frozen **resilience-counter** set by construction and are pinned
only in the `(name, type)` **metric-types** contract. `ironbus_torn_tail_repairs_total`
is unlabeled, so it is in **both** frozen sets. The `outcome` label is the fixed
four-value enum (`clean`, `torn_tail_truncated`, `quarantined`, `data_loss`) and
`artifact` the fixed three-value enum (`segment`, `cursor`, `dlq`); no offset,
group, message-id, or subject is ever a label, so the cardinality is bounded. See
[RECOVERY.md](RECOVERY.md) §8 for the operator runbook tying these counters to the
`ironbus verify` / `ironbus repair` CLI and the I3 loss bounds.

### Recovery-loss series (startup, per reason)

Distinct from the runtime resilience counters above, these gauges report what was lost
**since the broker was started**, in all of its logs together, broken down by
`ReasonCode`: what the start has found, and what a named stream has lost that was opened
again since. They are gauges, not `_total` counters, so they are excluded from the frozen
counter set by construction, but they are part of the same "no silent loss" contract: a
torn or corrupt tail dropped at recovery is always reported, never silently accepted. The
broker's log says which log it was, with one line for each segment. The logs that only a
cluster has, for its own state and for copies of another node's messages, are not in these
figures.

```
ironbus_recovery_truncated_bytes              total bytes dropped (the grand total, includes torn tails)
ironbus_recovery_data_loss_bytes              bytes of REAL data loss (the total with torn_tail excluded)
ironbus_streams_unavailable                   named streams that are not available, or that take no messages after a failed disk operation
ironbus_recovery_loss_bytes{reason=...}       bytes dropped, by reason
ironbus_recovery_loss_records{reason=...}     records dropped, by reason
ironbus_quarantine_bytes                      persisted on-disk bytes of the forensic quarantine store (surviving restart)
ironbus_shared_wal_undecodable_records        durable shared-WAL records with an absent/invalid stream tag at the last open (#1130)
```

`ironbus_shared_wal_undecodable_records` (#1130) is the shared WAL's cross-stream
twin of `ironbus_recovery_truncated_bytes`: durable records whose stored stream
tag was **absent or invalid** at the last open's demux scan (deep corruption that
passed the frame CRCs, or a foreign writer). Each is delivered to **no** stream
(never mis-delivered) — real, quarantine-uncaptured loss, which classifies that
open's `ironbus_recovery_runs_total` bucket as `data_loss`. It is a last-open
**gauge**, not a `_total`: the record stays on disk, so a cumulative counter
would re-count it on every open. Always `0` in the default per-stream mode.

`ironbus_recovery_data_loss_bytes` (#59) is the headline **bytes lost** figure: the loss report's
total with `TornTail` **excluded**, because a torn or unsynced tail is bytes that were never fully
written, not previously-durable data that was lost. Counting torn tails as data loss would inflate
fleet loss metrics on every clean power-loss restart, so they show up as a reported skip
(`ironbus_recovery_truncated_bytes` and the `torn_tail` per-reason series carry them) but NOT here.
Every other reason DOES count. (Two of them are reserved, and nothing reports them: `scrubber_suspect` (#92) and
`unresolved_dict_id` (#357).) It is
a gauge (no `_total`), so it is outside the frozen counter set by construction.

`ironbus_streams_unavailable` (#1133) is the number of named streams that the broker does
without because their files are damaged: at the start, or when a stream is opened again that was
closed to stay within `--max-open-streams`. It also counts a partitioned stream if only a part of
it exists: a crash interrupted its creation, and the start had no space for the rest; or creating it
failed, and the part could not be removed. And it counts a stream that has refused a message because a disk
operation on its log has failed, such as a sync: it takes no more messages until the broker is restarted
([RECOVERY.md section 8.6](RECOVERY.md)). The log of the transactions counts like a stream if that happens to
it: then nobody can begin or end a transaction until a restart. `/readyz` stays at
200, because all other streams are served, but its text has the number too. The broker's log
names each of these streams once, with the reason, and [RECOVERY.md section 3.6](RECOVERY.md)
says what to do. It is `0` again once the damage is repaired or accepted, or there is space,
and the broker is started again.

`ironbus_quarantine_bytes` (#134, #315) is the **persisted on-disk footprint** of
the forensic **quarantine store**: the total bytes of the corrupt-byte copies
(copy-not-move, capped) that corruption skips have left in the `quarantine/`
subdirectory for offline analysis. A clean torn tail is not quarantined (there is
no forensic value), so this counts only genuine corruption. It is a gauge seeded
at startup from a one-time read-only scan of the durable blobs, so unlike a
this-recovery-only count it **survives a restart**: a clean reopen with no new
corruption skip still surfaces the real disk pressure prior recoveries' forensic
copies create, rather than reading 0. It is best-effort and never affects what
recovery recovered: the scan is read-only and a missing or unreadable quarantine
dir degrades to 0 without failing `Log::open`. Like the other recovery-loss gauges
it is excluded from the frozen `_total` counter set by construction.

The `reason` label is confined to the fixed `ReasonCode` enum (`torn_tail`,
`corrupt_record_header`, `corrupt_record_body`, `corrupt_segment_header`,
`sequence_gap`, `scrubber_suspect`, `unresolved_dict_id`); no offset, message-id, or subject is
ever a label. The
bounded-loss fail-closed recovery (refuse to exceed the loss cap) is the
companion control in the threat model.

## Operational gauges

These describe steady state, not events. They are not part of the frozen
resilience-counter set.

```
ironbus_committed_offset             the committed cursor of the group without a name of the default stream
ironbus_flushed_offset               the durable log head of the default stream
ironbus_consumer_lag                 flushed minus committed, or 0 if nobody uses the group without a name
ironbus_in_flight                    leased but not yet acked, in all streams
ironbus_writer_healthy               1 live, 0 frozen (the integrity-freeze gauge)
ironbus_transactions_open            transactions that nobody has committed or rolled back yet (#640)
ironbus_last_dead_lettered_offset    offset of the most recent dead-letter (-1 if none)
ironbus_records_skipped              records lost at all starts so far, in all logs (#307)
ironbus_bytes_skipped                the bytes of these records (#307)
ironbus_last_skip_offset             highest offset any skip/loss event reached in the default stream or for a consumer (#307)
```

### How far the consumer groups are

```
ironbus_group_committed_offset{group=...,stream=...}   it has confirmed everything before this offset
ironbus_group_consumer_lag{group=...,stream=...}       messages that it has not confirmed yet (the headline lag signal)
ironbus_group_in_flight{group=...,stream=...}          messages that its consumers have got and not confirmed yet
ironbus_group_consumed_total{group=...,stream=...}     messages that its consumers have confirmed since the broker has it in memory
```

Every group of every stream has these four. Groups of the default stream have no label `stream`, and
`{group=""}` is the group without a name. A group is there from the moment on when somebody subscribes to it or reads
with it, and as long as the broker keeps messages for it, also if it has no consumers any more: then nobody works
on its lag. It goes away with its last consumer if it is ephemeral, and otherwise when it expires (`--group-expiry-ms`).

- If a stream has partitions or priority levels, the numbers of a group are sums for all of them that it has read.
- Up to 1024 groups have lines of their own, first those of the default stream, then those of the others in the order of
  their names. The rest shares `{group="__other__",stream="__other__"}`: its lag is the largest one of them, and what is
  in flight and was confirmed are sums (its committed offset is always 0). So an alert for a large lag works for all groups.
- With more streams than `--max-open-streams`, some are closed for a while. The groups of a closed stream are not
  listed until somebody uses the stream again, because the broker does not know where its log ends.

`ironbus_records_skipped` and `ironbus_bytes_skipped` are the **recovery-loss**
totals since the data directory was created. They are gauges (not `_total`), so they
are outside the frozen counter set. Each start adds what it has found, and so does a
named stream that is opened again. An unfinished write at the end of a log counts as one
record, although nobody was told that it was stored.

`ironbus_last_skip_offset` is a high-water mark. A start raises it to the offset at which
the log of the default stream goes on after its last loss: the recovered head if recovery
dropped the end of the active segment, else the offset after the last damaged message in
a finished segment that was given up. While the broker runs, a consumer raises it that is
moved past messages: to `earliest_retained` if they are gone, or to the end of the damage.

The fsync latency histogram is `ironbus_fsync_seconds` (cumulative `le` buckets,
plus `_sum` and `_count`): the produce-time durability-barrier latency. A latency
distribution, not a resilience event, so it is also outside the frozen counter
set.

## Durability-level series (#341, #379)

These surface the active durability level and its power-loss exposure. They are
GAUGES (no `_total` suffix), so they extend the frozen `(name, type)` contract
(`FROZEN_METRIC_TYPES`) but are EXCLUDED from the resilience-counter taxonomy
(`FROZEN_RESILIENCE_COUNTERS`) by construction: a relaxed durability level is an
opt-in trade, not a resilience shed/loss event.

```
ironbus_durability_level_info{level=...}   the ACTIVE level (sync|interval|async|none), value always 1
ironbus_durability_power_loss_unsafe       1 if the active level WAIVES I2 (any relaxed level can lose acked data on a power cut), 0 under the power-loss-safe default sync
ironbus_durability_unsynced_bytes          acknowledged-but-not-yet-fdatasync'd record bytes currently at risk on a power cut; always 0 under sync, the live loss exposure under a relaxed level
```

Under the DEFAULT `sync` level, `ironbus_durability_level_info{level="sync"} 1`,
`ironbus_durability_power_loss_unsafe 0`, and `ironbus_durability_unsynced_bytes 0`:
a zero-config broker advertises itself as the safe durable level with no exposure.
An operator alerts on `ironbus_durability_power_loss_unsafe` crossing to `1` (the
broker can lose acknowledged data) and watches `ironbus_durability_unsynced_bytes`
as the live bytes-at-risk. The level + loss exposure are also in the startup
`materialized-config` line (`durability_level=`, `power_loss_safe=`). See
[DURABILITY.md](DURABILITY.md) for the per-level ack/loss contract.

## The cluster

A broker of a [cluster](CLUSTER.md) also says how the cluster is, as it sees it:

| Series | Meaning |
|---|---|
| `ironbus_cluster_leads` | Whether this broker serves the clients (`1`) or not (`0`). |
| `ironbus_cluster_leader` | The number of the broker that serves them, as far as this one knows, or `0`. |
| `ironbus_cluster_term` | A number that is larger for each new one. If it goes up often, something is wrong with the network or a disk. |
| `ironbus_cluster_connected{node}` | Whether this broker has a connection to another one (`1`) or not (`0`). |
| `ironbus_cluster_missing_changes{node}` | How many changes another broker has not confirmed yet. Only at the one that serves clients. |
| `ironbus_cluster_log_bytes` | The size of the log with which the brokers agree on changes, on this broker. |
| `ironbus_cluster_repairs_total` | How many [damaged places](CLUSTER.md#damaged-files) in the files of this broker have got the good bytes of another one since its start. If this goes up, its disk may fail soon. |
| `ironbus_cluster_damaged_files` | How many files of this broker are damaged although it has asked the others for good bytes. |
| `ironbus_cluster_last_check_timestamp_seconds` | When this broker has last looked for damage in all its files, in Unix seconds, or `0` before that. |

The brokers that do not serve clients have these series, those about their disk, their connections and their uptime,
and nothing else. `ironbus_start_time_seconds` changes when a broker begins or ends to serve clients.

## Links

A broker that [runs links itself](LINKS.md#a-broker-that-runs-its-links) says how it goes with each stream that they copy. `link` is the
name of the link, and `stream` is the stream at the source (empty for the default stream):

| Series | Meaning |
|---|---|
| `ironbus_link_up{link,stream}` | Whether the link is connected to both brokers and copies the stream (`1`) or not (`0`). If there is nothing to copy, it can take 20 seconds until the link notices that the destination is gone. |
| `ironbus_link_lag{link,stream}` | How many messages of the stream the destination does not have yet, as far as the link knows. It goes up while the link cannot reach the destination, and stays the same while it cannot reach the source. There is no value until the link has reached both of them once. |
| `ironbus_link_copied_total{link,stream}` | How many messages the link has copied. |
| `ironbus_link_failures_total{link,stream}` | How often an error has ended the copying. The link tries again each time. |
| `ironbus_link_missing_total{link,stream,reason}` | How many messages cannot be copied: the source has `deleted` them before that, they are `damaged` there, they are `too_large` for a copy, or the destination cannot have their subject (`invalid_subject`). |

All of them begin anew when the broker starts. In a cluster, only the broker that serves the clients has them.

## Backpressure series (#68, #69)

The backpressure shed COUNTERS are in the resilience-counter table above (every
shed is a `_total` the taxonomy guarantees is never silent). These GAUGES surface
the controllers' live state; they carry no `_total` suffix, so they extend the
frozen `(name, type)` contract (`FROZEN_METRIC_TYPES`) but are EXCLUDED from the
resilience-counter taxonomy (`FROZEN_RESILIENCE_COUNTERS`) by construction.

```
ironbus_codel_sojourn_estimate_ms          the current minimum-sojourn estimate (ms) the CoDel control law is acting on
ironbus_retry_ratio                        the observed retry (shed) rate as a fraction of the request rate, in parts-per-million (divide by 1e6); the 10%-budget signal
ironbus_egress_limit                       the current AIMD egress concurrency limit (between 4 and 128); halves on a degrading sink, climbs back as it heals
ironbus_wal_fsync_headroom_bytes           the configured fsync-headroom admission window in bytes (#378); 0 = disabled / unbounded
```

`ironbus_retry_ratio` makes the anti-amplification claim observable: an operator
watches it stay near or below the configured budget under overload.
`ironbus_egress_limit` makes the AIMD backoff visible. With every backpressure knob
at its disabling default the shed counters are `0` and the gauges report the inert
values (a `0` sojourn, a `0` ratio, the default `16` egress limit), so a zero-config
broker still emits the full series (the taxonomy is complete) with no shed activity.
See [BACKPRESSURE.md](BACKPRESSURE.md) for the control laws and the wire-signal
residual (the structured `retry_after_ms` / `shed` hint waits on #11).

## Edge-resource series (#118)

These surface the edge-specific resource pressures #118 names: flash write
amplification, RAM headroom against a configured ceiling, a portable
throughput-collapse signal, and what the broker writes to its disk on one day,
with the budget for that. They are additive to the frozen taxonomy: the two
write-amplification byte counters and the over-budget shed counter are TYPE
`counter`; everything else is a gauge. The new GAUGES carry no `_total` suffix, so
the resilience-counter taxonomy test excludes them by construction; the one new
`_total` (`ironbus_daily_write_budget_sheds_total`) IS in the frozen taxonomy (a
shed is a resilience event that is never silent). Every name below is pinned by the
`(name, type)` golden test `the_metric_name_and_type_contract_is_frozen` (#22), so a
rename or type change fails CI until this doc and the contract are bumped together.

```
ironbus_logical_bytes_written          counter, bytes   the messages that were stored since the start, in all streams: their keys, headers and payloads after the compression
ironbus_physical_bytes_written         counter, bytes   what the broker has written to its disk since the start, in whole blocks of 4096
ironbus_write_amp_ratio                gauge, ratio     physical / logical, rendered with 3 decimals (0.000 until the first message is stored)
ironbus_ram_headroom_bytes             gauge, bytes     ram_ceiling_bytes minus the process RSS, or -1 when no ceiling is set or RSS is unavailable on this platform
ironbus_produce_saturated              gauge, 0|1       1 once the broker has shed at least one produce (admission exhaustion); a portable throughput-collapse signal, NOT a thermal sensor
ironbus_daily_physical_write_budget_bytes  gauge, bytes what the broker may write to its disk on one day, --daily-write-budget-bytes (0 = any number)
ironbus_physical_bytes_written_today   gauge, bytes     what it has written since midnight UTC (without a budget, only since its start)
ironbus_daily_write_budget_over        gauge, 0|1       1 if it has written as much as it may today, so that it refuses new messages until midnight UTC
ironbus_daily_write_budget_sheds_total counter          the messages refused because of the budget; in the frozen resilience taxonomy
```

**Write amplification.** `ironbus_physical_bytes_written` counts all that the broker
writes to its data directory: the messages of all streams, the positions of groups,
dead letters, transactions, what a compaction writes, and in a
[cluster](CLUSTER.md) also its log and the files that it gets from other brokers. It
counts whole blocks of 4 KiB, because no disk writes less. So a message of 100 bytes
that is synced on its own counts as 4,096 bytes, and the next one, which goes into
the same block, as 4,096 bytes again. Many messages that are synced together share
their blocks. `ironbus_logical_bytes_written` is what they are compared with: the
messages of producers as they are stored, so after the compression
(`ironbus_produced_bytes_total` has what the producers have sent). Each message
counts there once, whatever becomes of it.

`ironbus_write_amp_ratio` is the first divided by the second. For single small
messages it is high (about 42 for messages of 100 bytes), and close to 1 if many of
them come together, or if they are large
([EDGE_TUNING.md](EDGE_TUNING.md#a-budget-for-each-day-118) has more numbers). What
the file system writes in addition, for example in its journal, and what the device
moves inside is not in it. All of this begins at 0 with each start. With
`--storage memory`, nothing is written to a disk, so `ironbus_physical_bytes_written`
stays 0.

**RAM headroom.** `ironbus_ram_headroom_bytes = ram_ceiling_bytes - RSS`, the bytes
of resident headroom before the kernel OOM-kills the process. The RAM ceiling is an
opt-in config knob (`ram_ceiling_bytes`, `0` = unset, the default); set it to the
cgroup/container memory limit or the device RAM budget (e.g. the 64 MiB `tiny`
profile). RSS is read best-effort, with NO `unsafe`: `VmRSS` from
`/proc/self/status` on Linux (the edge target), `ps -o rss=` on macOS (developers),
and unavailable elsewhere. When no ceiling is set OR RSS cannot be read, the gauge
reports the **`-1` unavailable sentinel** rather than a misleading maximal headroom
(the same `-1`-means-none convention `ironbus_last_dead_lettered_offset` uses). This
is pure observability: the ceiling is only checked at the start, against what the settings
allow at most ([RAM_BUDGET.md](RAM_BUDGET.md)); the RAM bounds that
actually hold are `consumer_credit_bytes`, `max_in_flight`, `max_groups`, and the
bounded registry. See `crates/ironbus-server/src/rss.rs`.

**The tiny-profile edge-budget CI gate (#118).** These edge series are gated under
the `edge-tiny` profile by `crates/ironbus-cli/tests/edge_tiny_budget.rs`, which boots
the real `ironbus serve --profile edge-tiny`, runs a bounded workload, and scrapes
`/metrics`, asserting: the edge-tiny knobs are in effect (the #87 materialized-config
line), the broker has written less than four times as many bytes to its disk as a
producer has sent in messages of 4 KiB (the documented `>= 4x fails` flash-endurance
gate, see `docs/EDGE_CONSTRAINTS.md`), `ironbus_ram_headroom_bytes`
reports a real headroom below the 64 MiB ceiling of the profile,
and `ironbus_produce_saturated` / `ironbus_daily_write_budget_over` read `0`. It
deliberately does NOT assert a tight RSS number: a precise RSS-under-the-64-MiB-ceiling
measurement is device-only, so a shared CI
runner's RSS can never flake the gate.

**Throughput-collapse signal.** `ironbus_produce_saturated` is the portable
saturation/throughput-collapse signal #118 asks for: `1` once the broker has refused at
least one message because of a limit: the size of a log, or the daily write budget. It is
derived purely from in-process counters, so it is portable across every target. Per
#118 it is **throughput-derived, not a thermal sensor**: a chip-temperature gauge is
left as an optional, device-only add-on where a platform sysfs source exists (binding
the trigger to a Linux-only sensor would break the cross-platform binary), and is not
shipped here.

**The daily write budget.** With `--daily-write-budget-bytes`, the broker refuses new
messages with `at capacity` once `ironbus_physical_bytes_written_today` has reached
the budget. Then `ironbus_daily_write_budget_over` is `1`, and
`ironbus_daily_write_budget_sheds_total`, `ironbus_produce_rejected_total` and
`ironbus_codel_backstop_shed_total` count each message that it refuses. `/readyz` and
`ironbus server check` say it, too; the broker stays ready, because consumers can go
on. No `--disk-full-policy` changes that: deleting old messages would not take back
what was written. So nothing is deleted, and nothing gets less safe. What the broker
writes for messages that it has taken already still goes on, for example the positions
of groups, dead letters and the commits of transactions, so the count can go above the
budget. Only compactions wait. At midnight UTC, the count begins at 0 again. The count
of the day is saved in `written.ckpt` as soon as there is a budget, so a start on the
same day goes on with it. After a crash, up to a thirty-second part of the budget and
the last ten seconds can be missing.

## The bounded metric registry (#97)

The registry (`crates/ironbus-server/src/registry.rs`) makes leaving metrics on
permanently affordable on a few-hundred-MB ARM box: the per-message **append hot
path** never allocates and the registry **read side** a scrape walks (the
`for_each_series` visit, the cumulative-bucket reads, the overflow and uptime
reads) never allocates either, the registry has a **hard memory ceiling**
independent of the record count and disk size, and per-consumer lag is O(1) to
update and O(number of series) to scrape (it is **never** computed by scanning
the log).

Scoping note: the Prometheus **text exposition** the `/metrics` endpoint returns
is serialized into a `String` by `crates/ironbus-server/src/health.rs`, so
rendering that text body **does** allocate (an inherent, already-bounded cost of
the text format). The allocation-free guarantee is the per-message append path
and the registry read side that feeds the body, not the text serialization
itself. Tests pin exactly this: `the_append_and_commit_hot_path_does_not_allocate`
covers the append/commit path and `the_scrape_walk_does_not_allocate` covers the
registry read walk; neither claims the rendered text body is alloc-free.

### Fixed histogram buckets (compile-time, not runtime-configurable)

Two registry histograms share ONE fixed, compile-time bucket set in seconds, and
that set is **not** runtime-configurable (a runtime-tunable bucket set would
unbound the per-series memory):

```
{0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5}  (plus +Inf)
```

- `ironbus_fsync_duration_seconds`: the produce-time fsync (durability-barrier)
  latency, over the fixed buckets above.
- `ironbus_append_duration_seconds`: the whole durable-append (append + fsync)
  latency, over the **same** fixed buckets.

Each is a Prometheus histogram (cumulative `le` buckets, `+Inf`, `_sum`,
`_count`). The legacy `ironbus_fsync_seconds` histogram (its own bounds) is kept
unchanged for backward compatibility; the new `_duration_` series is the #97
fixed-bucket one.

### Per-consumer lag, with a hard cardinality cap

```
ironbus_consumer_lag_records{consumer=...}     per-consumer durable records produced but not yet committed
ironbus_consumer_lag_records{consumer="__overflow__"}   the folded lag of all over-cap consumers (only present once a label is dropped)
ironbus_consumer_overflow_saturated            gauge, 1 once the __overflow__ fold became a monotonic lower bound (see below)
```

`ironbus_consumer_lag_records` is maintained **incrementally**: the durable head
advances on append (O(1), one shared counter, regardless of the number of
series) and a consumer's commit floor advances on commit (O(1)); lag is
`head - committed`, the difference of two incrementally-maintained counts, so a
scrape is O(number of series) and never walks the log or the disk.

There is a **hard cap of 1024 distinct consumer series**. Past the cap a new
consumer is refused its own series, its lag folds into
`{consumer="__overflow__"}` (so the **total lag stays visible**), and
`ironbus_consumer_labels_dropped_total` (in the frozen taxonomy above)
increments. An unbounded consumer cardinality would OOM the very node the
metrics protect, so the cap and the overflow fold are mandatory.

An ephemeral group has no series any more once its last consumer has left, nor has any group that has
expired (`--group-expiry-ms`). Its place goes to a group
whose lag is in `__overflow__`, or to the next new one.

The overflow fold is **idempotent**. The broker commits each consumer on every
ack (and on dead-letter commit, truncation reset, and once per group at open), so
an over-cap consumer arrives at the fold many times over its life. To avoid
double-counting, each distinct over-cap consumer's last committed floor is
tracked in a **bounded fold-ledger** (a second capped array, of the same fixed
1024-entry / 80-byte-per-entry cost as the series array, so it is part of the
hard ceiling, not an unbounded map): a re-commit **updates** that consumer's
contribution in place rather than accumulating. The consequences operators rely
on:

- `ironbus_consumer_labels_dropped_total` counts **distinct** consumer labels
  refused, **once each** on first fold, never per ack: it does not grow when an
  already-folded consumer commits again.
- `ironbus_consumer_lag_records{consumer="__overflow__"}` is the exact sum of the
  tracked over-cap consumers' true lags, so it **does not rise** as a folded
  consumer makes progress (a folded consumer committing a higher offset lowers
  its own term, exactly as a distinct series would).

If the bounded fold-ledger itself saturates (more **distinct** over-cap consumers
over the broker's whole life than the ledger capacity, which equals the
1024-series cap), a brand-new distinct over-cap consumer that cannot be tracked
individually falls back to a documented **coarse** behavior: it still increments
`ironbus_consumer_labels_dropped_total` (it is a distinct refused label), but its
lag is **not** folded into the `__overflow__` total, so that total becomes a
**monotonic lower bound** on the true folded lag rather than exact. This bound is
never wrong-high and never grows as folded consumers make progress. Saturation is
the rare past-1024-distinct-over-cap-consumer case; in the common case the
overflow total is exact.

`ironbus_consumer_overflow_saturated` (#321) surfaces exactly that saturation as a
scrape-visible **gauge** (`0` or `1`), so a Prometheus scraper can alert on it
directly rather than only via a Rust accessor. It is **1** once more than the
overflow-ledger capacity of **distinct** over-cap consumers have been seen over
the broker's lifetime, i.e. once `ironbus_consumer_lag_records{consumer="__overflow__"}`
has become a monotonic **lower bound** rather than the exact folded lag; **0** in
the common case (over-cap cardinality within the ledger capacity). It is a gauge
with **no `_total` suffix**, so it is excluded from the frozen resilience-counter
taxonomy by construction.

### Self-monitoring series

```
ironbus_build_info{version=...}      the build version as a label; the value is always 1
ironbus_start_time_seconds           the broker start time in Unix seconds (captured once at open)
ironbus_uptime_seconds               seconds since the broker started (monotonic-derived, never regresses on a wall-clock step)
```

Both `ironbus_start_time_seconds` and `ironbus_uptime_seconds` derive from the
injected clock seam (never a raw `SystemTime::now`/`Instant::now`), so the
deterministic simulation stays reproducible and uptime never goes backwards on
an NTP step.

### The memory ceiling (signed off against the #19 / #115 edge RAM budget)

The registry's resident cost is a **fixed** sub-100-series core plus FOUR capped,
preallocated series arrays: the consumer-lag series and its bounded overflow
fold-ledger, plus (V2-M6 #571) the per-stream throughput series and ITS
bounded overflow fold-ledger — asserted by a test
(`the_registry_memory_ceiling_is_fixed_and_bounded`):

```
ceiling = MAX_CONSUMER_SERIES (1024) x lag per-series cost (~80 bytes, fixed-width inline label)
        + the lag overflow fold-ledger (1024) x the same per-entry cost (~80 bytes)
        + MAX_CONSUMER_SERIES (1024) x throughput per-series cost (~80 bytes, fixed-width inline label)   (#571)
        + the throughput overflow fold-ledger (1024) x the same per-entry cost (~80 bytes)                (#571)
        + the fixed core state (histograms + scalars, < 1 KiB)
       ~= 80 + 80 + 80 + 80 KiB + < 1 KiB  <  512 KiB
```

Each per-series (and per-ledger-entry) cost is fixed (an inline 64-byte label
buffer plus fixed-width bookkeeping, identical on 32-bit and 64-bit targets), so
the ceiling is INDEPENDENT of the record count, the disk size, and the number of
live consumers/streams/groups (all four arrays are preallocated at the cap). At
~320 KiB it is still a small fixed slice of the 64 MiB `tiny`-profile RAM ceiling
in [RAM_BUDGET.md](RAM_BUDGET.md) (~0.5% of it), so leaving the full metric surface
on permanently remains affordable on a 64 MiB edge node. This is the #19 sign-off
the issue requires.

## Operator observability series (V2-M6: #570–#574, #576)

The V2-M6 operator-metrics batch adds request-path latency, throughput, ack-level,
connection, storage, and RAM-ratio series. Every one is **low-cardinality** (a
bounded + overflow-folded name, a fixed enum, or an unlabeled scalar — never a
per-message / subject / offset / connection-id label) and the recording is a cheap
allocation-free op on the hot path, so leaving them on stays affordable on the edge.

### Request-path latency histograms (#570)

Over the **same** fixed registry bucket set as `ironbus_fsync_duration_seconds`:

- `ironbus_produce_ack_duration_seconds` — the produce→ack request-path latency
  (engine time across the group-commit durability barrier that makes a batch
  durable and ackable). Observed once per real-fsync batch.
- `ironbus_deliver_duration_seconds`: the deliver request-path latency (a poll
  that handed out a delivery, on every kind of stream). A poll that delivered
  nothing records nothing.
- `ironbus_consume_duration_seconds`: the consume (ack) request-path latency (an
  ack that committed, on every kind of stream). A fenced/no-op ack records nothing.

### Per-stream throughput + per-ack-level counters (#571)

```
ironbus_stream_produced_total{stream=...}             records produced per stream (bounded 1024 + __overflow__)
ironbus_throughput_labels_dropped_total               distinct stream labels refused at the cap (a cardinality-pressure signal)
ironbus_produce_ack_level_total{level="c0|c1|c2"}     records produced at each ack level (no-ack / server-ack / server+client-ack)
```

The `stream` label is a bounded + overflow-folded NAME (the same hard
1024-series cap and `__overflow__` fold as `ironbus_consumer_lag_records`), tracked
in a bounded ledger so `*_labels_dropped_total` counts each distinct dropped label
**once**. The `level` label is a fixed three-value enum. The recording is
allocation-free for an existing
label (an O(1) side-index lookup); the registry's memory ceiling now covers the
throughput series array and its overflow ledger too (signed off below).

### Per-NAMED-stream consumer counters (#600, the #681 named-stream metrics follow-up)

```
ironbus_stream_delivered_total{stream=...}            message deliveries handed out per NAMED stream (a redelivery counts again)
ironbus_stream_acked_total{stream=...}                commits via ack per NAMED stream
ironbus_stream_dead_lettered_total{stream=...}        poison messages dead-lettered per NAMED stream
ironbus_stream_filtered_total{stream=...}             per-subject filtered-consumer skips per NAMED stream
ironbus_stream_consumer_labels_dropped_total          distinct streams refused a series at the max_metric_streams cap (folded into __other__)
```

The per-stream parity of the counters the **default** stream emits globally
(`ironbus_delivered_total` / `ironbus_acks_total` / `ironbus_dead_lettered_total` /
`ironbus_filtered_total`), keyed by the NAMED stream. The **DEFAULT stream is never
labelled here** — its global counters stay byte-for-byte unchanged, and every stream
still contributes to those globals exactly as before. The partitions or priority levels of
a stream count together.

**Bounded cardinality (the #600 crux).** Adding a per-stream label must not let an
unbounded number of stream names explode the series count and OOM the node. Two nested
bounds enforce it:

- A **configurable** cap, `EngineConfig::max_metric_streams` (default 1024): the first
  `max_metric_streams` distinct streams each get their own labelled series; every stream
  past it folds into ONE `{stream="__other__"}` bucket, so the total labelled series is
  `cap + 1` regardless of how many distinct streams exist. A new over-cap stream bumps
  `ironbus_stream_consumer_labels_dropped_total` once (never per record).
- A **hard backstop**, `MAX_METRIC_STREAM_SERIES` (1024): the cap is clamped to it and
  the series arrays are preallocated at it, so the registry memory is a fixed ceiling
  even if an operator misconfigures a huge value (the cap can only LOWER the fold
  threshold, never grow the allocation). Unlike the `0 = unlimited` resource caps, `0`
  here resolves to the backstop — an unbounded metric cardinality is the exact OOM this
  bounds.

The `stream` label is a bounded, `__other__`-folded NAME (never a per-message / per-offset
value), so it is firewall-safe (the #576 allowlist). Recording is allocation-free for an
existing stream (an O(1) side-index lookup); the registry's memory ceiling covers this
registry's series array and its overflow ledger too (signed off below).

### Connection signals — "connz" (#572)

```
ironbus_connections_total{state="accepted|closed|refused|authenticated"}                connection lifecycle counts by state
ironbus_connections_open                                                                connections currently live (accepted - closed)
ironbus_connections_rejected_total{reason="rate_limited|half_open_cap|locked_out|auth_failed"}  pre-auth DoS rejections by reason (#633)
```

A single labeled lifecycle counter family plus an unlabeled gauge, and the pre-auth
DoS rejection family (#633). Both label keys are **fixed enums** (`state` is
four-valued; `reason` is four-valued) — **never** a per-connection-id / per-peer /
per-IP label (which the cardinality firewall forbids). The signals are a set of
shared lock-free atomics recorded **off the engine lock** by the wire accept loop
(accept/refuse/reject), the connection slot's drop guard (close), and the session's
authed-flip; the scrape reads a snapshot off-lock. A connection accept/close/auth is
normal lifecycle, a refuse is a cap signal, and a `rejected_total{reason}` is a
DoS-shed signal — **none** is a resilience SHED of a record, so the labeled `_total`s
are pinned only in the `(name, type)` contract, not the resilience-counter taxonomy.

The `reason` values: `rate_limited` (the per-source-IP connect token bucket was
empty), `half_open_cap` (the global accepted-but-not-yet-authenticated cap was full),
`locked_out` (the source IP was in its failed-auth cooldown), and `auth_failed` (an
authentication attempt failed). All four defenses are O(1)-bounded and clock-injected
(the per-IP limiter state is a bounded map with least-recently-seen eviction, so its
memory is O(cap), not O(distinct IPs); the half-open count is one atomic), and they
are checked at accept time **before** any handler thread or broker work. They are
zero on a broker with no DoS defense configured; see
[AUTHENTICATION.md](AUTHENTICATION.md) and the serve `--preauth-*` flags.

### Disk-free + durable-storage telemetry (#573)

```
ironbus_disk_free_bytes        free bytes on the filesystem the durable log lives on (-1 = in-memory / unavailable)
ironbus_disk_min_free_bytes    bytes that stay free there, --min-free-bytes (-1 if ironbus_disk_free_bytes is)
ironbus_disk_full              1 if there is no space for more messages, 0 if there is
ironbus_durable_record_bytes   stored record bytes currently durable on disk (the footprint disk-free is measured against)
ironbus_segment_count          open + sealed durable-log segment files on disk
```

The first two are read **out-of-band** in the scrape (the broker asks the filesystem of the
data directory), off the engine lock, like RSS. They are `-1` for an in-memory broker, and
where the filesystem does not say how much space it has.

The disk is full for a message that does not fit between the two. `ironbus_disk_full` is `1`
if the last message was refused because the disk is full, which can have other reasons, such
as a quota or a filesystem without free inodes. A refusal counts for 5 minutes, or until a
message is accepted. With `--disk-full-policy drop-new`, it is also `1` once the two are less
than 1 MiB apart. With `drop-oldest`, that is normal, since old messages then make room for new
ones. The text of `/readyz` says the same.

### RAM ratios (#574)

```
ironbus_ram_headroom_ratio    headroom as a fraction of the RAM ceiling ((ceiling-rss)/ceiling), in [0,1] (-1 = unavailable)
ironbus_rss_over_cap_ratio    RSS as a fraction of the RAM ceiling (rss/ceiling), in [0,1], clamped at 1 (-1 = unavailable)
```

Both are float-free per-mille gauges (the byte `ironbus_ram_headroom_bytes` gauge
expressed dimensionless), so an operator can alert on "under 10% headroom" without
hard-coding the box's byte ceiling. They use the same `-1` unavailable sentinel.

### The cardinality firewall (#576)

A CI lint (`the_cardinality_firewall_passes_on_the_real_metrics_surface`) scrapes
`/metrics` and **fails the build** if any series carries a label key outside the
frozen bounded-dimension allowlist (`consumer`, `group`, `stream`, `link`, `level`, `side`,
`state`, `artifact`, `outcome`, `reason`, `step`, `le`, `version`) or if any family emits a
runaway number of distinct series. A companion test
(`the_cardinality_firewall_bites_a_synthetic_unbounded_metric`) proves it bites:
a synthetic `msg_id` / `connection_id` / `offset` label and a runaway family are all
rejected. This is the structural guard that keeps the metric surface from ever
acquiring an unbounded (per-message / subject / offset / connection-id) label that
would OOM the very node the metrics protect.

## Dispositions that are deliberately NOT counted (and why)

The taxonomy is the set of **loss / shed / skip / freeze** events. Some
consumer-lifecycle dispositions are intentionally outside it because they are not
resilience-loss events:

- **Nack-requeue, fenced ack/nack, progress / progress-cap.** A nack requeues the
  message for redelivery (no loss); a fenced ack/nack is a stale-token no-op (the
  message is unaffected); a lease extension reports progress. Redelivery itself is
  counted by `ironbus_redelivered_total` when the requeued message is next
  delivered, so the at-least-once retry path is observable.
- **`term` (intentional drop).** Mechanically a commit through the `ack` path; an
  application's deliberate "discard this message" decision, not a resilience
  drop. It commits through `ironbus_acks_total` today. A future metrics split can
  give it its own counter (a deliberate, test-gated addition here); tracked under
  #96 if it is wanted.
- **Idle named-group eviction (#277).** Loss-free by construction: a group is
  evicted only when fully caught up at the head and lease-free, and only after its
  cursor is durably checkpointed at the head (a write failure keeps the group). A
  re-subscribe resumes from that checkpoint and redelivers nothing. It is a memory
  reclaim, not a skip or drop, so it has no resilience counter.

If any of these later needs a counter, it is added to the frozen taxonomy here
and in `FROZEN_RESILIENCE_COUNTERS`, never as a silent change.

## Health probes: `/healthz` liveness and `/readyz` readiness (#95)

The health server exposes two probes alongside `/metrics`:

- `GET /healthz` is **liveness** with a monotonic-clock HYSTERESIS WATCHDOG. The
  broker's accept loop ticks a monotonic "last progress" beacon on every iteration
  (a connection accepted, refused at the cap, OR the idle would-block poll), so the
  beacon advances even on a totally idle broker: a running loop is liveness whether
  or not it has work. `/healthz` compares `now_monotonic - last_progress` against the
  configurable window (`--health-liveness-window-ms`, default 10 s, `0` = disabled)
  and answers 503 ONLY after a whole window with no tick, which only a stuck (or
  crashed) accept loop produces. A slow-but-progressing fsync keeps it 200, a healthy
  idle node stays 200, and a writer frozen by a fatal fsync still returns `/healthz`
  200 (liveness is not readiness). All timing is on the monotonic clock seam
  (`Clock::now_monotonic_nanos`), never the wall clock, so an NTP step never drives
  liveness. The watchdog is read DIRECTLY off the clock, not through the append actor,
  so liveness measures the accept loop and never blocks on (nor is faulted by) a
  wedged writer.
- `GET /readyz` is **readiness** (the writer-frozen / shutdown gate): 503 while the
  durable-log writer is frozen by a fatal fsync or the broker is shutting down, 200
  once it accepts writes. The text is `ready`, or it goes on with `but` and says what is not as it
  should be, for example that streams are not available, that the disk is full, or that the daily write budget is used
  up. Replay-in-progress readiness gating is a follow-up
  (recovery completes before the listener opens today, so a started broker has
  already replayed).

### Secure-bind default for the health surface

The whole health surface (`/metrics`, `/healthz`, `/readyz`, opt-in `/admin`) is
UNAUTHENTICATED and UNENCRYPTED today (TLS #107 and an auth identity #106 are
specified but not yet wired). Per the #107 bind invariant, `serve` therefore
REFUSES to start when `--health-addr` resolves to a non-loopback address, failing
closed before any listener opens, with an error that names the address and the
missing protections. The classification is on the RESOLVED address, so a hostname or
the wildcards `0.0.0.0` / `::` that map to a routable IP are caught; loopback binds
freely. `--health-allow-public` is the explicit operator acknowledgement that binds
a non-loopback surface anyway, with a loud startup warning on every start. There is
no such override for the wire `--addr` bind.

## The `/admin` read-only introspection endpoint (#99)

`GET /admin` is an opt-in (`serve --enable-admin`), read-only JSON view of
operational state on the same health server as `/metrics`, with the same trust
model: loopback by default, and any non-loopback bind carries the
widen-requires-auth precondition `/metrics` does (#107). It is strictly
read-only: no route mutates state, and every value is a projection of an existing
read-only engine accessor (mutating admin actions are deferred to #18/#14). The
schema version is pinned in the `Accept` header: a consumer that needs the exact
shape sends `Accept: application/vnd.ironbus.admin.v1+json`; an explicit non-v1
IronBus-admin media type gets `406 Not Acceptable`, while an absent or wildcard
Accept takes the current `v1`.

The v1 body is `{schema_version, broker, segments, consumers[], groups[],
resilience, dlq, config}` with four named sub-resources:

- `segments`: the durable-log span (`count`, `earliest_retained_offset`,
  `head_offset`, `durable_record_count`, `durable_record_bytes`).
- `consumers`: one row for each group of each stream (`name`, `committed_offset`,
  `consumer_lag`, `in_flight`: the same groups and numbers as in
  [`/metrics`](#how-far-the-consumer-groups-are)). The rows for named streams also have the `stream`. `groups` is a
  byte-identical back-compat alias.
- `config`: an echo of the effective bounds (no secret material).
- `resilience`: `frozen` (the integrity-freeze flag, the inverse of healthy),
  `last_skip_offset`, `records_skipped`, `bytes_skipped`,
  `recovery_truncated_bytes`, `counter_checkpoint_repairs`.

The `ironbus admin --health-addr <host:port>` CLI renders segments, consumers,
lag, and the last-skip-offset from this body alone, never parsing a metric name,
so the diagnostics survive a metric rename and a dashboard break.

## Logs

The broker logs to standard error, one JSON object per line, next to a few plain-text
notices about its configuration. `serve --log-level` sets the least severe events to log:
`error`, `warn`, `info` (the default), `debug`, `trace`, or `off`. It can be changed while
the broker runs: set `log_level` under `[observability]` in the [config file](CONFIG.md) and send
SIGHUP.

The broker never waits for whoever reads standard error. If nobody does, it keeps up to 256 KiB of
lines and leaves out the rest; the event `log lines were left out because standard error was not
read` then says how many. The one exception is `--audit-log stderr`: a connection waits until its
audit event is written, so that none is lost. After a panic a plain-text report follows the JSON line.

These events go with the metrics above and say where and why. The names are the values of
`message`.

| Event | Level | Fields | Meaning |
| --- | --- | --- | --- |
| `writes to this log have stopped until the broker is restarted` | error | `log`, `reason` | A failed disk operation froze the writer ([RECOVERY.md](RECOVERY.md) section 8.6). `/readyz` and `ironbus_writer_healthy` only cover the default stream; `log` says which one it is. |
| `cannot start the next segment; writes are refused until it succeeds` | error | `log`, `segment`, `error` | Usually a full disk. Every write tries again. |
| `started the next segment; writes resume` | info | `log`, `segment` | The event above is over. |
| `recovery dropped damaged records` | error | `log`, `segment`, `reason`, `records`, `bytes` | Found while opening the log. One line per segment. If the end of the newest segment was dropped, `records` is only the least number that this can be. |
| `recovery dropped an unfinished write` | info | `log`, `segment`, `reason`, `bytes` | Normal after a crash or a power loss. Nobody was told that the message is safe. |
| `deleted the oldest messages to make room, whether or not they were read` | warn | `stream`, `held_back` | `--disk-full-policy drop-oldest`, at the size limit or on a full disk. `stream` is empty for the default stream, and `shared-wal` for the log that all named streams share. |
| `messages were deleted before a consumer group read them` | warn | `stream`, `group`, `skipped`, `held_back` | The group was told, and continues with the oldest message kept. Not logged for a group that has never acknowledged anything, because it looks like a new one. |
| `the disk is full, so the newest messages may not be durable before the next one is` | warn | `log`, `segment`, `error` | Found while opening the log. They are there, but a power loss could still take them away ([RECOVERY.md](RECOVERY.md) section 1.1). |
| `found damaged records` | error | `log`, `segment`, `reason`, `first_offset`, `last_offset`, `records`, `bytes` | Found while reading or while opening the log. The messages are lost, unless another broker of a [cluster](CLUSTER.md#damaged-files) has them. Written once per damaged place each time the broker runs, and once per segment at the start. |
| `damaged bytes in a file of this node were replaced by the good ones of another node` | warn | `file`, `what`, `node` | Only in a [cluster](CLUSTER.md#damaged-files). Nothing is lost, but the disk of this broker may fail soon. |
| `a file of this node is damaged, and no other node has good bytes for it now` | error | `file`, `what`, `problem` | Only in a cluster. `problem` says of each other broker why it could not help. This one tries it again. |
| `a segment has damaged records that were given up earlier` | info | `log`, `segment`, `records` | Found while opening the log. Nothing to do ([RECOVERY.md](RECOVERY.md) section 3.6). |
| `the footer of a segment was damaged and has been restored; no message is lost` | warn | `log`, `segment` | Found while opening the log. |
| `cannot write the footer of a damaged segment; the next start finds the damage again` | warn | `log`, `segment`, `error` | The damaged messages were given up, but the segment could not remember that. |
| `the log has lost messages that a consumer group had confirmed; the group goes on with the next message` | warn | `log`, `group`, `confirmed`, `end` | Found at the start, after a power loss with a relaxed durability level, or if the end of the log was damaged. New messages get the offsets of the lost ones, and the group gets those ([DURABILITY.md](DURABILITY.md) section 3). |
| `what is saved about a consumer group is still about messages that the log has lost; …` | error | `log`, `group`, `error` | The correction for the event above could not be written. It is written when the group is saved the next time. |
| `a consumer group was moved past damaged messages` | warn | `stream`, `group`, `first_offset`, `skipped`, `held_back` | The group was told, and continues behind the damage. |
| `a stream is not available, because …` | error | `stream`, `reason` | Its files are damaged, or a part of it is missing and cannot be created. All other streams are served ([RECOVERY.md](RECOVERY.md) section 3.6). |
| `cannot remove the partitions of a stream that could not be created completely` | warn | `log`, `error` | The stream is not available until the next start, which creates the rest of it. |
| `cannot remove what there is of a stream that could not be created; the next start finds an empty stream` | warn | `log`, `stream`, `error` | It does no harm, but its name counts as taken then. |
| `cannot store a dead letter; its group goes on, and gets back to this message later` | warn | `stream`, `group`, `offset`, `error`, `held_back` | For example, there is no space at all on the disk, or a sync of the dead letters has failed. In that case, `error` says that it needs a restart. Counted in `ironbus_housekeeping_failures_total{step="dead_letters"}`. |
| `reading messages failed` | warn | `stream`, `group`, `reason`, `held_back` | A fetch failed, for example because of a disk error. Nothing was skipped; the next fetch tries again. |
| `refusing new messages` | warn | `stream`, `reason`, `held_back` | The size limit or the daily write budget is reached, the disk is full, or it refuses a write. Or there are too many open transactions (`--max-prepared`, `--max-prepared-bytes`), and only those are refused. |
| `refusing new messages of a tenant that has reached its limit` | warn | `tenant`, `stream`, `max_storage_bytes`, `held_back` | There was nothing left to delete ([AUTHENTICATION.md](AUTHENTICATION.md#limits)). These messages are not in `ironbus_produce_rejected_total`. |
| `the position of a consumer group cannot be saved; …` | warn | `stream`, `group`, `error`, `held_back` | No request fails because of this. The broker tries again later. If it crashes before that works, the group gets messages again that it has confirmed. |
| `consumer groups whose position could not be saved at the stop get messages again that they have confirmed` | error | `groups` | The number of these groups. The broker ends with exit code 70 then. |
| `the numbers of the producers could not be saved; …` | warn | `log`, `error` | This is about producers that number their messages. No message is refused because of this, and the broker tries again after 10 seconds or later. The numbers are also in the log, on the messages themselves. So a crash only matters if messages are deleted before a save works: then the broker does not know the producers of these any more. |
| `what is saved of the producers cannot be used, so …` | warn | `log`, `from`, `is_damaged` | Found at the start. The files are damaged, or an older version of the broker has deleted messages since they were written. Only producers that have sent a numbered message from offset `from` on are known. If another one repeats a message, it is stored a second time. |
| `producer-seq.ckpt is damaged, so …` | warn | `log` | Found at the first start after an update. If a producer repeats a numbered message from before the update, it is stored a second time. |
| `removed a consumer group that nobody has used for the time in --group-expiry-ms` | info | `stream`, `partition`, `group`, `confirmed`, `end` | Its messages from offset `confirmed` up to `end` can be deleted now ([USAGE.md](USAGE.md#groups-that-nobody-uses-any-more)). `partition` can also be a priority level. |
| `compacted the log` | info | `log`, `segments`, `messages_kept`, `messages_dropped`, `needs_space` | A pass of the compaction is over ([COMPACTION.md](COMPACTION.md)). It has written `segments` again. `needs_space` says that it left some out because the disk does not have enough space for them. Not logged if it has changed nothing. |
| `transactions are rolled back because nobody has ended them in time` | warn | `transactions`, `stream`, `timeout_ms`, `held_back` | After `--txn-timeout-ms`. Nobody gets their messages. `stream` is that of one of them ([RECOVERY.md](RECOVERY.md) section 9.4). |
| `transactions stay open for now, because the broker cannot find out or write down what became of them` | warn | `transactions`, `error`, `held_back` | Found at the start, or when their time is over. For example, the disk is full, or a stream is not available. The broker tries it again later. |
| `cannot accept a connection` | warn | `error`, `held_back` | If too many files are open, the connection waits until there is a free one, but macOS closes it ([CONFIG.md](CONFIG.md#open-files)). The same can happen `on the health port`. |
| `refused a connection, because there are too many` | warn | `max_connections`, `held_back` | There are as many as `--max-connections` allows. Clients that do nothing make room for new ones ([CONTRACTS.md](CONTRACTS.md#how-long-a-client-can-be-silent)). |
| `a link copies a stream` | info | `link`, `stream`, `offset` | A [link of this broker](LINKS.md#a-broker-that-runs-its-links) has begun with the message at `offset`. Also after an event `a link cannot copy a stream at the moment`, when it goes on. |
| `the copy of a stream is complete` | info | `link`, `stream`, `copied` | The destination has all messages that the source has at this moment. `copied` says how many of them the link has copied since the broker was started. From then on, it copies each new one at once. |
| `a link cannot copy a stream at the moment` | warn | `link`, `stream`, `problem`, `held_back` | For example, one of the two brokers is gone, or refuses the login. The link tries again, after 30 seconds at the latest. One line for each new reason. |
| `a link cannot copy messages` | warn | `link`, `stream`, `first_offset`, `last_offset`, `reason`, `held_back` | The source has deleted them before that, or they are damaged there, or too large for a copy. The link goes on with the next one. |
| `the destination of a link has nothing of a copy that was there, so it gets all messages again` | warn | `link`, `stream` | For example, the destination has lost its disk. |
| `the destination of a link does not know how far a copy has got, so a few messages can be there twice` | warn | `link`, `stream`, `offset` | For example, the source was restored from a backup ([LINKS.md](LINKS.md#when-something-breaks)). The link goes on with the message at `offset`. |
| `no connection to another node of the cluster` | warn | `node`, `problem` | One line for each new reason. `connected to another node of the cluster` says that it is over ([CLUSTER.md](CLUSTER.md)). |
| `this node leads the cluster now, and starts the broker` | info | `term` | The clients are served here from now on. `another node leads the cluster now` (with `leader`) is what the others log. |
| `this node gets all files of another one, because …` | info | `node` | Its own ones are [damaged](CLUSTER.md#damaged-files) in a way that a few good bytes do not repair, or it was [away for too long](CLUSTER.md#when-a-broker-is-gone). `this node has got all files of another one` is the end. The other one logs the same from its side, with `bytes` and `seconds`. |
| `this node has not got all files of another one, and needs a new copy` | warn | `node`, `problem` | It tries again until it succeeds, and has no files until then. One line for each new reason, for example a full disk. |
| `the broker cannot start on this node, so another one has to lead` | error | `reason` | For example, it cannot read a file. `/readyz` says it, too, and this broker tries it again if no other one goes on. |
| `files of this node are damaged, so the broker does not start with them if another node can lead` | error | `reason` | `/readyz` says it, too. Nothing is lost, and this broker gets [good files](CLUSTER.md#damaged-files) by itself. |
| `files of this node are damaged, so its broker ends, and another node goes on if one can lead` | error | `term`, `reason` | The same, but the broker has found it while it served the clients. |
| `this node has no good files, so it asks another one to lead` | warn | `node` | Which one it asks. This can come several times, if that one does not do it. |
| `no node has good files and all changes yet, so nobody serves the clients until one of them has` | warn | | They repair their files, or one of them is still getting what it has missed. |
| `no node that is there has files, so nobody serves the clients until another one comes back` | error | | The one that has sent its files to another node is gone, and none of the others has any at the moment. |
| `the files of this node are repaired, so the broker starts again` | info | | No other broker could go on meanwhile. Nothing is lost. |
| `files of this node are damaged, but no other node can lead, so the broker goes on with what there is` | error | | Nobody could repair them. It gives up what is damaged. The next lines say what that is, as at the start of a single broker. |
| `the disk does not answer, so another node of the cluster has to lead` | error | | The disk of the broker that has served the clients hangs for more than 4 seconds. |
| `this node cannot go on in the cluster` | error | `reason` | The broker ends with exit code 70 then. |

`log` is the directory of the log concerned; `stream` is empty for the default stream. An event
that could repeat with every message is written at most once in 10 seconds, over all streams, groups
and reasons (for links: for each stream of them). `held_back` counts the events left out since the last line, not messages.

A panic writes one JSON line at every log level, `off` included (#1080).

## Tracing and the OTLP export feature gate (#99, #352)

The broker can tell an OpenTelemetry collector about messages: it sends a span for each message that it stores, and
for each one that a consumer group gets. This takes a build with the feature `otlp`, which the released binaries do
not have (`cargo build --release -p ironbus-cli --features otlp`), and `serve --enable-otlp-export`. Without the
feature, that flag only prints a warning, and the program has no OpenTelemetry crates in it.

| | When a message is stored | When a group gets it |
|---|---|---|
| Kind | `PRODUCER` | `CONSUMER` |
| Name | `publish <stream>` | `deliver <stream>` |
| `messaging.system` | `ironbus` | `ironbus` |
| `messaging.operation` | `publish` | `deliver` |
| `messaging.destination.name` | the stream | the stream |
| `messaging.consumer.group.name` | | the group |

The default stream and the group without a name have no name here either.

- **The trace of the producer.** If the headers of a message have a line `traceparent: <value>`
  ([W3C Trace Context](https://www.w3.org/TR/trace-context/)), its first span belongs to that trace, and the second one
  has a link to it. Consumers get the headers, too, so they can go on with the trace. A value that is not valid counts
  as none.
- **How many.** If a message has such a line, its producer has decided whether the trace is recorded (the flag
  `sampled`), and the broker does the same. For all other messages, `--otlp-sample-ratio` says for how many of them there
  are spans, from 0 to 1. The default is 1.
- **No spans yet** for what streaming consumers read, for confirmations, and for the publish of a message by a
  transaction ([#1155](https://github.com/ELares/IronBus/issues/1155)). In the default stream, there is also a span
  for a fire-and-forget message that the broker then drops.
- **It never holds up a message.** The spans wait in a queue with room for 1,024, and a thread of its own sends them every
  half second. If the queue is full, because the collector is slow or gone, the broker drops new ones.
- **The connection is not encrypted** (gRPC without TLS), so that the build stays pure Rust. For a collector on
  another host, use a proxy that encrypts.

### Collector setup

Run any OTLP/gRPC collector on the endpoint, e.g.:

```shell
docker run -p 4317:4317 otel/opentelemetry-collector:latest
ironbus serve --data-dir /var/lib/ironbus \
  --enable-otlp-export --otlp-endpoint http://127.0.0.1:4317
```

`http://127.0.0.1:4317` is also the default.

## See also

- [USAGE.md](USAGE.md): the operator guide; the "Health and metrics" section
  links here for the full catalog.
- [THREAT_MODEL.md](THREAT_MODEL.md): the trust model the metrics endpoint
  shares, and the bounded-loss fail-closed recovery control.
- [INVARIANTS.md](INVARIANTS.md): the resilience invariants (I1 to I8) the
  counters make observable.
