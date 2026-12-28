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

For the **recovery-loss family** the snapshot lower bound is strengthened to a
strict cross-restart **monotonic non-decreasing** guarantee by
**checkpoint-plus-replay reconciliation** (#307). These are the values that are
genuinely **replay-reconstructable** from a durable artifact (the `LossReport`
the last recovery rebuilds): the reconciled gauges `ironbus_records_skipped`
and `ironbus_bytes_skipped` (the loss report's total records and bytes skipped),
and the recovery-head component of `ironbus_last_skip_offset`. On open the broker
takes, for each, `max(snapshot, replay)` where the *replay* value is what the
durable log / loss report implies. Because it is a pure `max`, reconciliation can
only **raise** a value, never lower it (so #306's lower bound is preserved). It is
best-effort on the read side and **never blocks recovery**: an absent or malformed
loss report degrades to an empty report (replay all-zeros) and the snapshot value
stands, exactly like #306's corrupt-never-blocks-recovery on the write side.

The reconciled values are **checkpoint-plus-replay reconciled** (true cross-restart
monotonic, even across a `kill -9`): `ironbus_records_skipped`,
`ironbus_bytes_skipped`, and the recovery-head contribution to
`ironbus_last_skip_offset`. Everything else retains the **snapshot-only lower
bound** from #306: the operational counters (produced, delivered, acks,
dead-lettered, reaped, …) cannot be replay-derived from the log, and so cannot the
**consumer-truncation** counters `ironbus_truncations_total` /
`ironbus_truncated_records_total` (a force-reap-driven, transient, consumer-cursor
quantity that is not in the durable loss report), the **damage** counters
`ironbus_damage_skips_total` / `ironbus_damage_skipped_records_total`, nor what
truncations and damage contribute to `ironbus_last_skip_offset`. For all of those a `kill -9` can still
lose the increments since the last cadence snapshot; that is the only viable design
for a non-replay-derivable quantity. (`ironbus_truncated_records_total` is
deliberately **not** reconciled against the recovery loss report: they are
different quantities, and maxing them would conflate consumer truncation with
recovery loss.)

Each reconciliation that actually raises a recovery-loss value above its snapshot
increments `ironbus_counter_checkpoint_repair_total` once, so an operator can see
the lower-bound recovery firing after a hard crash (a clean shutdown whose
snapshot already dominates the replay increments nothing).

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
| `ironbus_truncated_records_total` | The sum of the skipped record span over every `Poll::Truncated`. | The **record count** lost to truncations (the span of `ironbus_truncations_total`). A **consumer-truncation** quantity, not in the durable loss report, so it keeps #306's snapshot-only lower bound and is **not** replay-reconciled (#307). |
| `ironbus_damage_skips_total` | The next messages for a consumer group are **damaged on disk** (their records fail their checksums), so the group is moved past them and its consumer is told. A streaming consumer that reads the same place again is told, and counted, again. | **Skip**: these messages are lost. The broker's log says where (see [Logs](#logs)). |
| `ironbus_damage_skipped_records_total` | The sum of the skipped record span over every such skip. | The **record count** behind `ironbus_damage_skips_total`. Several groups that pass the same damage each count it. |
| `ironbus_counter_checkpoint_repair_total` | A reconciliation on open raised a **recovery-loss** value (`ironbus_records_skipped`, `ironbus_bytes_skipped`, or the recovery-head component of `ironbus_last_skip_offset`) above its durable snapshot, because the **checkpoint-plus-replay** lower bound (`max(snapshot, durable log / loss report)`) implied a higher value than the cadence snapshot alone (#307). Zero when the snapshot already dominated the replay (the clean-shutdown case). | **Lower-bound recovery**: the signal that a hard crash (`kill -9`) lost post-snapshot recovery-loss increments and reconciliation restored them from the durable log, so the counter never silently resumes lower than before the crash. |
| `ironbus_consumer_labels_dropped_total` | A new consumer is refused a distinct `ironbus_consumer_lag_records{consumer}` series because the **1024-series cardinality cap** was reached; its lag is folded into `{consumer="__overflow__"}` instead (#97). | **Cardinality shed**: the registry refuses an unbounded number of distinct consumer labels (which would OOM the very node metrics protect), but the dropped label and its lag are never silent. An operator's cardinality-pressure signal. |
| `ironbus_dedup_hits_total` | An opt-in dedup `produce` carried a `msg_id` already seen within the producer's bounded window, so the broker returned the **original** offset (`PubAckDuplicate`, `duplicate = true`, `rc = 0`) and appended **no** second copy (#33). | **Dedup hit (benign)**: the effectively-once window absorbed a producer's retry rather than double-storing it. A non-zero rate means idempotent retries are being deduplicated, never an error. |
| `ironbus_dedup_out_of_window_total` | A `msg_id` aged out of a producer's window by the **time** bound (its dedup protection lapsed), so a later republish of that id would create a new offset rather than dedup (#33). | **Out-of-window**: the "is the dedup window too small for the retry interval" signal an operator watches to size `--dedup-max-ids` / `--dedup-window-ms`. |
| `ironbus_producer_out_of_order_total` | An **idempotent-producer** `produce` carried a monotonic `sequence` that skipped past the next-expected (`seq > last-accepted + 1`, a gap), so the broker **rejected** it (the Kafka `OutOfOrderSequence` rule) and appended nothing (V2-M8, #638). | **Out-of-order rejection**: a silent reorder is refused so a later retry of a skipped seq can never double-append, keeping the effectively-once guarantee intact. A non-zero rate means a producer's sequence stream has a genuine gap (a lost in-flight publish, a client bug, or messages that a power loss took away under a relaxed durability level). A sequenced retry *hit* shares `ironbus_dedup_hits_total` (the same observable as a `msg_id` dedup hit); the **durable** per-producer high-water that survives a restart, a crash and a long offline gap carries no separate gauge. |
| `ironbus_transactions_timed_out_total` | Nobody has ended a **transaction** within `--txn-timeout-ms` (15 minutes), so the broker has rolled it back (#640, [RECOVERY.md section 9.4](RECOVERY.md)). | **Rolled back**: nobody gets its message. If the producer of the transaction still wants to commit it, it gets an error. |
| `ironbus_codel_shed_total` | A NEW `produce` is shed by the **CoDel** time-in-queue (sojourn) control: the standing produce-admission latency stayed above `--codel-target-ms` for a full `--codel-interval-ms` window (#68). | **Load shed** (latency backpressure): the broker refuses the *new* write to protect tail latency. Decided BEFORE the append, so it NEVER drops an already-accepted record (I2 holds). The producer is told via a typed "shed under load" reply. Zero unless CoDel is enabled. |
| `ironbus_codel_backstop_shed_total` | A NEW `produce` is shed by the **sojourn-independent depth/byte backstop** (#68): the admission ring depth bound, OR the durable-log byte cap (`max_total_bytes`), which sheds at enqueue even when a fully stalled drain produces no sojourn samples CoDel could see. | **Backstop shed**: bounds memory under a total drain stall that CoDel cannot detect. The byte-cap shed (`ironbus_produce_rejected_total`) also counts here as the BYTE dimension of the backstop, so this is the unified sojourn-independent shed signal. |
| `ironbus_codel_interval_resets_total` | CoDel detected a **suspend gap** (the monotonic clock jumped past a multiple of `--codel-interval-ms` with no intervening activity) and RESET its window, discarding the across-gap sojourns (#68). | **Suspend-safe**: a sleeping edge device that resumed did NOT misfire a burst of false sheds. A non-zero rate is benign (it means the suspend reset worked), not a loss. |
| `ironbus_retry_shed_total{side="broker"}` | A REDELIVERY is THROTTLED broker-side by the per-client **retry budget** (the Google SRE accept-based adaptive throttle): the client's recent accept rate fell, so the redelivery is DEFERRED (its lease deadline pushed out by the attempt's backoff), spacing the storm out (#69, #402). The `side` label is `broker` (the broker-side re-check; a future client library mirrors it as `client`). | **Anti-amplification, NO data loss**: a redelivery storm is rate-limited, but the throttle DEFERS (never drops): every at-least-once message still eventually redelivers until `MaxDeliver` routes it to the DLQ. Zero unless the retry budget is enabled. |
| `ironbus_fire_and_forget_shed_total` | A fire-and-forget (QoS-0) message is DROPPED by the **token bucket** of this tier because either bucket (message or byte) was empty (#69, #11). The producer set the `PUB_FLAG_FIRE_AND_FORGET` PUB flag and did not wait for a `PubAck`. | **Uncontrolled-tier cap**: the QoS-0 path is bounded to its configured rate so it cannot bypass the consumer-credit brake or starve credited traffic; the QoS-0 producer accepts the drop by contract. It sheds fire-and-forget messages and NOTHING ELSE (the at-least-once path is untouched). Zero unless the bucket is enabled. |
| `ironbus_egress_shed_total` | The **AIMD** egress limiter throttled a Flow batch below what the consumer wanted because it was falling behind (a would-block at the egress grant with a near-full in-flight set, or a nack), so the effective per-consumer egress credit was multiplicatively decreased (#69, #402). | **Egress backpressure**: a consumer falling behind has its effective egress credit halved (within the negotiated #292 cap) rather than the broker piling on, then it recovers additively as the consumer acks promptly. Zero unless the AIMD is enabled (`--egress-limit` non-zero). |
| `ironbus_wal_fsync_headroom_shed_total` | A NEW `produce` is shed by the **fsync-headroom** admission credit (#378): the un-fsynced (buffered-but-not-durable) backlog was at the configured `--wal-fsync-headroom-bytes` and a group-commit drain could not free it (only reachable under a relaxed durability level that defers the fsync). | **Un-fsynced backlog bound** (a memory / loss-window guard): the broker refuses the *new* write to keep the un-fsynced frontier within the headroom. Decided BEFORE the append, so it NEVER drops an already-accepted record (I2 holds). Under the default `sync` level the headroom THROTTLES (drain-then-admit) instead of shedding, so this stays `0` there; a rising value is a relaxed-level broker capping its loss window. |
| `ironbus_ack_ahead_shed_total` | A client ack was accepted on the wire but NOT recorded in the group cursor because recording it would have fragmented the run-length **acked-ahead set** past the configured range cap (`max_acked_ahead_runs`, #543 -- Pulsar's `individuallyDeletedMessages` design with its unbounded-R hazard fixed). The offset stays unacked in the cursor and simply **redelivers** later. | **Bounded cursor memory, dup-not-loss**: the committed watermark is NEVER forced past an unacked gap (that would be silent loss); the shed ack is a bounded at-least-once DUPLICATE instead. A rising value means a pathologically fragmented out-of-order ack pattern (e.g. acking every 2nd offset under a pinned gap); zero for a healthy consumer. |
| `ironbus_torn_tail_repairs_total` | A torn/unsynced tail is truncated to the longest valid prefix at recovery (#575). One increment per `TornTail` loss event a recovery run dropped, across **every log the open recovers** (#1130): the root log, each named per-stream log, the shared WAL, and every partition sub-log. | **Power-loss repair, NOT data loss**: the common brownout case, the tail bytes were never fully written. The unlabeled half of the recovery-EVENT family; the marquee NATS-can't recovery signal (NATS's truncate-and-drop recovery is silent). |

### Recovery-event counters (the marquee NATS-can't series)

The recovery-EVENT counters (#575) count corruption recovery as it happens, so an
operator can **alert on recovery actually firing**. They are the flagship
"IronBus can, NATS can't" differentiator: NATS has **no corruption-recovery metric
at all** — its truncate-and-drop recovery is silent and unbounded (#7549/#7556), so
its only signal is a missing message an operator discovers downstream. Each
counter is bumped **once per `Engine::open` recovery run**, derived from the
durable loss reports of **every recovery path that open ran** (#1130: the root
log, each named per-stream recovery, the shared WAL's recovery, and every
partition sub-log recovery — one aggregate family, not a per-stream label, to
keep the cardinality fixed), so they are monotonic `_total` counters that survive
a `kill -9` (the durable loss reports re-derive them on the next open without
double-counting: each report reflects only this recovery, so a clean re-open adds
a `clean` run and zero repairs). The run's `outcome` bucket is the **worst** loss
observed across all the paths.

| Counter | Event that increments it | Resilience meaning |
|---------|--------------------------|--------------------|
| `ironbus_recovery_runs_total{outcome="clean"}` | A recovery run completed with **no loss event** (the clean-shutdown / no-corruption case). | Baseline: how often the broker opened cleanly. The denominator for a "fraction of opens that needed a repair" alert. |
| `ironbus_recovery_runs_total{outcome="torn_tail_truncated"}` | A recovery run's only loss was a **torn/unsynced tail** truncated to the longest valid prefix (no data loss). | **Power-loss repair**: the common brownout case. A non-zero rate is expected on an edge fleet, never alarming. |
| `ironbus_recovery_runs_total{outcome="quarantined"}` | A recovery run dropped at least one **data-loss corruption span**, copied to the `quarantine/` forensic store first. | **Corruption recovered, bounded + reported**: the I3-capped, quarantine-preserving recovery NATS cannot do. The alert signal that real bytes were lost (and forensically preserved). |
| `ironbus_recovery_runs_total{outcome="data_loss"}` | A recovery observed real data loss with **no quarantine capture** — today, the shared WAL's demux scan found **undecodable-tag records** (#1130): durable records whose stream tag was absent/invalid, delivered to NO stream, with nothing quarantined (the record stays on disk; see `ironbus_shared_wal_undecodable_records`). Also fires for a future capture failure (e.g. the quarantine store over its cap). | **Uncaptured loss, the worst bucket**: the alert signal that loss happened AND forensics were not preserved. The loss is still bounded + reported (the gauge carries the count). |
| `ironbus_corruption_repairs_total{artifact="segment"}` | A **corruption span in a log** — the root log, a named per-stream log, the shared WAL, or a partition sub-log (#1130) — was quarantined-and-dropped at recovery (or by the offline `ironbus repair`). | **Segment corruption repaired**: the headline corruption signal. NATS has **no** corruption-repair metric. |
| `ironbus_corruption_repairs_total{artifact="cursor"}` | A **consumer cursor** corruption was repaired (reserved: a torn cursor reverts via its dual-slot checkpoint, so recovery does not emit one today; driven by the offline `ironbus repair` cursor path). | Reserved + offline-`repair`-driven, frozen up front. |
| `ironbus_corruption_repairs_total{artifact="dlq"}` | A **DLQ** corruption was repaired (reserved, same shape as `cursor`). | Reserved + offline-`repair`-driven, frozen up front. |
| `ironbus_checkpoint_damaged_total{artifact}` | A dual-slot checkpoint opened with **both** slots carrying a nonzero sequence yet **both** failing their CRC, which is impossible from any crash (each write touches one slot, so a crash tears at most one), so provable **external** damage (bit rot / a lost extent), NOT the never-written `None` the pre-#1142 open collapsed it into (#1142). For `cursor`, a payload that is intact but that this version cannot read counts too. `producer_seq` is about `producers-0.ckpt` and `producers-1.ckpt`, which have one save each instead of two slots: it counts if both are damaged, or were written by a later version. One increment per damaged open, by on-disk `artifact` (`cursor`, `attempts`, `counters`, `producer_seq`, `metadata_snapshot`, `shared_wal_reap`, `bindings`, `geo_cursor`, `cold_manifest`). The broker warns and recovers as **empty**. The load-bearing checkpoints (`bindings`, `shared_wal_reap`, `cold_manifest`) keep their own downstream fail-closed guards (a loud NoStream; the physical-earliest cross-check; the manifest fail-closes an undecodable payload), so empty-recovery is never a silent correctness loss. | **External-damage detection, observable + non-fatal**: turns a formerly SILENT empty-recovery into a LOUD, alertable data-availability event without making it a broker-won't-start regression. NATS has no analogue. |
| `ironbus_cold_offload_errors_total{reason}` | A best-effort tiered-storage (#643) offload FAILED on the retention tick, by `reason` (`cold_store` = a `put`/`get` transport error or no backend configured; `other` = the manifest at its slot cap, a local IO error, etc.). Offload runs AFTER a produce's commit, so a cold-store outage must never fail the produce: the broker `warn!`s, increments this counter, and CONTINUES — the segment stays local and the next tick retries. | **Degraded-tiering detection, non-fatal**: a non-zero value means cold data is not being tiered out (a backend outage or a full manifest), without ever taking writes down. NATS has no tiered-storage analogue. |
| `ironbus_housekeeping_failures_total{step}` | One of the steps that follow a commit or a confirmation FAILED, by `step`: `retention` (deleting old segments), `compaction`, `idle_groups` (dropping idle consumer groups from memory, for which their positions are written to disk, or removing expired ones from the disk), `positions` (writing the position of a consumer group), or `transactions` (deleting what nobody needs any more from `txn/`, #640). The messages are already durable by then, so the broker logs a warning and goes on. It tries again after 10 seconds, in the log that is affected, and a position with the next confirmation. If compaction fails again, it waits twice as long each time, up to about ten minutes. Counted since the broker started. | **Clean-up that lags behind**: a single failure is harmless. If it goes on, old messages keep their disk space, or groups get messages again after a crash, and `error` in the log says what is wrong. |

`ironbus_recovery_runs_total`, `ironbus_corruption_repairs_total`,
`ironbus_checkpoint_damaged_total`, `ironbus_cold_offload_errors_total`, and
`ironbus_housekeeping_failures_total` are **labeled**
`_total` counters, so (exactly like `ironbus_cluster_ack_total{level}` and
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

Distinct from the runtime resilience counters above, these gauges report the
**last recovery's** loss (set at startup from the crash-recovery loss report),
broken down by `ReasonCode`. They are gauges, not `_total` counters, so they are
excluded from the frozen counter set by construction, but they are part of the
same "no silent loss" contract: a torn or corrupt tail dropped at recovery is
always reported, never silently accepted.

```
ironbus_recovery_truncated_bytes              total bytes dropped at the last recovery (the grand total, includes torn tails)
ironbus_recovery_data_loss_bytes              bytes of REAL data loss at the last recovery (the total with torn_tail excluded)
ironbus_streams_unavailable                   named streams that are not available, or that take no messages after a failed disk operation
ironbus_recovery_loss_bytes{reason=...}       bytes dropped at the last recovery, by reason
ironbus_recovery_loss_records{reason=...}     records dropped at the last recovery, by reason
ironbus_quarantine_bytes                      persisted on-disk bytes of the forensic quarantine store (surviving restart)
ironbus_shared_wal_undecodable_records        durable shared-WAL records with an absent/invalid stream tag at the last open (#1130)
```

**Byte-granularity scope (honest):** the `ironbus_recovery_truncated_bytes` /
`ironbus_recovery_loss_*` gauges report the **root log's** recovery loss (the
report the offline `ironbus verify` equality is pinned against). A named
stream's, the shared WAL's, or a partition sub-log's recovery loss reaches the
metrics surface through the **recovery-EVENT counters** above (#1130: every
recovery path's loss events count toward the runs/torn-tail/corruption family),
with per-path byte totals in the recovery log lines and the durable loss reports.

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
Every other reason, including the appended `scrubber_suspect` (#92) and `unresolved_dict_id`
(#357, an intact but undecodable record whose compression dictionary is absent), DOES count. It is
a gauge (no `_total`), so it is outside the frozen counter set by construction.

`ironbus_streams_unavailable` (#1133) is the number of named streams that the broker does
without because their files are damaged: at the start, or when a stream is opened again that was
closed to stay within `--max-open-streams`. It also counts a partitioned stream if only a part of
it exists: a crash interrupted its creation, and the start had no space for the rest; or creating it
failed, and the part could not be removed. And it counts a stream that has refused a message because a disk
operation on its log has failed, such as a sync: it takes no more messages until the broker is restarted
([RECOVERY.md section 8.6](RECOVERY.md)). `/readyz` stays at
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
ironbus_committed_offset             the committed consumer cursor (default group)
ironbus_flushed_offset               the durable log head
ironbus_consumer_lag                 flushed minus committed (the headline lag signal)
ironbus_in_flight                    leased but not yet acked
ironbus_writer_healthy               1 live, 0 frozen (the integrity-freeze gauge)
ironbus_transactions_open            transactions that nobody has committed or rolled back yet (#640)
ironbus_last_dead_lettered_offset    offset of the most recent dead-letter (-1 if none)
ironbus_records_skipped              records lost to recovery loss (the durable loss report total), reconciled to max(snapshot, durable loss report) so it never resumes lower than before a crash (#307)
ironbus_bytes_skipped                bytes lost to recovery loss, reconciled to max(snapshot, durable loss report) so it never resumes lower than before a crash (#307)
ironbus_last_skip_offset             highest log offset any skip/loss event reached, reconciled to max(checkpoint, replay) (#307)
ironbus_group_committed_offset{group=...}   per-work-group committed offset
ironbus_group_consumer_lag{group=...}       per-work-group lag
ironbus_group_in_flight{group=...}          per-work-group in-flight depth
```

`ironbus_records_skipped` and `ironbus_bytes_skipped` are the **recovery-loss**
record-count and byte-span gauges (the durable loss report totals). They are
gauges (not `_total`), so they are outside the frozen counter set, but they are
fully **checkpoint-plus-replay reconciled**: on open each is raised to
`max(snapshot, replay-from-the-durable-loss-report)`, so neither resumes lower
than before a crash, and a raise increments
`ironbus_counter_checkpoint_repair_total`.

`ironbus_last_skip_offset` is the highest log offset any skip/loss event reached
(a high-water mark). Its **replay** value is the offset at which the log goes on
behind the last loss: the recovered head if recovery dropped the end of the active
segment, else the offset behind the last damaged message in a finished segment that
was given up. On open it is raised to `max(checkpoint, replay)`, so its
recovery-derived contribution is reconciled across a restart; its runtime
contributions (raised to `earliest_retained` on a below-earliest truncation, and to
the end of the damage when a group is moved past damaged messages) are not
replay-derivable and keep only the #306 snapshot lower bound.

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

## Cluster ack-level series (#605, #610)

The CLUSTER twin of the durability-level series: they surface the cluster's
durability posture — the cross-product of *where a record is durable* × *how many
replicas confirm it*. The cluster ack-level spectrum extends the single-node
`0/1/2` ack spectrum:

- `c0` — fire-and-forget (no ack).
- `c1` — leader local-fsync (today's single-node I2 ack, leader-only durability).
- `c2-pagecache` — a quorum has it in PAGE CACHE (NATS-R3-parity, **weaker**),
  offered only as an explicit, **loud opt-in** (it waives the quorum-fsync
  guarantee, surfaces `acked data may be lost if a quorum power-fails before
  fsync`, and falls back to `c2-fsync` if the opt-in is absent).
- `c2-fsync` — a quorum has `fdatasync`'d it. The **`R>=3` default** and the
  strongest level: an R-ack means fsync'd-on-a-quorum **by construction** (the
  honest beat over NATS R3, which acks on a quorum page-cache).

```
ironbus_cluster_ack_total{level=...}          records acked at each cluster ack level; level is c0|c1|c2_pagecache|c2_fsync (LABELED _total counter)
ironbus_cluster_ack_power_loss_unsafe         1 if the active SELECTED cluster ack level waives the quorum-fsync guarantee (c0|c1|c2-pagecache), 0 under the c2-fsync default or no cluster
```

`ironbus_cluster_ack_total` is a **labeled** `_total` counter, so — exactly like
`ironbus_retry_shed_total{side}` — its sample line is EXCLUDED from the
unlabeled-`_total` resilience-taxonomy test by construction and is pinned only in
`FROZEN_METRIC_TYPES`. A produce ack is an observability event, not a resilience
shed/loss, so it is outside `FROZEN_RESILIENCE_COUNTERS`.
`ironbus_cluster_ack_power_loss_unsafe` is a GAUGE (no `_total`), so it extends
`FROZEN_METRIC_TYPES` only, like its single-node sibling.

On a single-node / no-cluster broker every counter is `0` and the gauge is `0`:
the series exist (the frozen taxonomy requires them) and report the honest zero,
because no cluster ack level is selected (the default single-node ack is the
power-loss-safe local fsync). An operator alerts on
`ironbus_cluster_ack_power_loss_unsafe` crossing to `1` (a weaker-than-fsync
cluster durability mode is in use). The quorum-fsync MECHANISM behind `c2-fsync`
is the C2-I2 ISR / quorum-ack gate (#691); see the `cluster::ack_level` module doc
and `ironbus-clustering-design.md` §3.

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
throughput-collapse signal, and an opt-in daily physical write budget (the
flash-wear governor). They are additive to the frozen taxonomy: the two
write-amplification byte counters and the over-budget shed counter are TYPE
`counter`; everything else is a gauge. The new GAUGES carry no `_total` suffix, so
the resilience-counter taxonomy test excludes them by construction; the one new
`_total` (`ironbus_daily_write_budget_sheds_total`) IS in the frozen taxonomy (a
shed is a resilience event that is never silent). Every name below is pinned by the
`(name, type)` golden test `the_metric_name_and_type_contract_is_frozen` (#22), so a
rename or type change fails CI until this doc and the contract are bumped together.

```
ironbus_logical_bytes_written          counter, bytes   STORED payload bytes appended this run (key + headers + payload as stored, post-compression under a non-`none` codec; no framing); the write-amplification denominator
ironbus_physical_bytes_written         counter, bytes   bytes actually written to segments this run (record frames + segment headers/footers); the real flash-wear write volume and the write-amplification numerator
ironbus_write_amp_ratio                gauge, ratio     physical / logical, rendered with 3 decimals (0.000 until the first byte is produced)
ironbus_ram_headroom_bytes             gauge, bytes     ram_ceiling_bytes minus the process RSS, or -1 when no ceiling is set or RSS is unavailable on this platform
ironbus_produce_saturated              gauge, 0|1       1 once the broker has shed at least one produce (admission exhaustion); a portable throughput-collapse signal, NOT a thermal sensor
ironbus_daily_physical_write_budget_bytes  gauge, bytes the opt-in daily physical write budget (0 = the flash-wear governor is off)
ironbus_physical_bytes_written_today   gauge, bytes     physical bytes written so far on the current UTC day (the daily-budget meter, reset at the UTC day boundary)
ironbus_daily_write_budget_over        gauge, 0|1       1 when the daily budget is set and today's physical writes have reached it (the broker is shedding produces to protect flash)
ironbus_daily_write_budget_sheds_total counter          produces shed because the daily physical write budget was reached (the governor firing); in the frozen resilience taxonomy
```

**Write amplification.** `ironbus_physical_bytes_written / ironbus_logical_bytes_written`
is the per-run flash write amplification: how many bytes of flash an SSD/eMMC wear
model is charged for each byte of stored payload, counting record framing (header +
trailer + length fields) plus segment headers and footers. Since the #430 write-path
compression wiring the denominator meters STORED (post-compression) payload bytes,
not the producer-facing logical bytes (`ironbus_produced_bytes_total` keeps that
producer-logical meaning): under the default `lz4` codec a compressible payload
shrinks the denominator, so the RATIO can inflate for small compressible payloads
even as the real flash wear per user byte falls. Both counters are
process-lifetime monotonic (a retention reap frees disk but does not un-write the
bytes a wear counter already charged), and reset to zero on each broker open (a run
starts a fresh amplification window). The derived `ironbus_write_amp_ratio` gauge is
rendered exactly, without floating point (integer milli-units), and is greater than
1 in practice (the framing always adds bytes).

**RAM headroom.** `ironbus_ram_headroom_bytes = ram_ceiling_bytes - RSS`, the bytes
of resident headroom before the kernel OOM-kills the process. The RAM ceiling is an
opt-in config knob (`ram_ceiling_bytes`, `0` = unset, the default); set it to the
cgroup/container memory limit or the device RAM budget (e.g. the 64 MiB `tiny`
profile). RSS is read best-effort, with NO `unsafe`: `VmRSS` from
`/proc/self/status` on Linux (the edge target), `ps -o rss=` on macOS (developers),
and unavailable elsewhere. When no ceiling is set OR RSS cannot be read, the gauge
reports the **`-1` unavailable sentinel** rather than a misleading maximal headroom
(the same `-1`-means-none convention `ironbus_last_dead_lettered_offset` uses). This
is pure observability: the engine never enforces the ceiling; the RAM bounds that
actually hold are `consumer_credit_bytes`, `max_in_flight`, `max_groups`, and the
bounded registry. See `crates/ironbus-server/src/rss.rs`.

**The tiny-profile edge-budget CI gate (#118).** These edge series are gated under
the `edge-tiny` profile by `crates/ironbus-cli/tests/edge_tiny_budget.rs`, which boots
the real `ironbus serve --profile edge-tiny`, runs a bounded workload, and scrapes
`/metrics`, asserting: the edge-tiny knobs are in effect (the #87 materialized-config
line), `ironbus_write_amp_ratio` is finite, non-zero, and strictly under the
documented `>= 4x fails` flash-endurance gate (see `docs/EDGE_CONSTRAINTS.md`), the
byte counters advanced with `physical >= logical`, `ironbus_ram_headroom_bytes`
reports the honest `-1` sentinel (the serve path wires no runtime RAM ceiling yet),
and `ironbus_produce_saturated` / `ironbus_daily_write_budget_over` read `0`. It
deliberately does NOT assert a tight RSS number: a precise RSS-under-the-64-MiB-ceiling
measurement is device-only (the `--ram-ceiling-bytes` follow-up), so a shared CI
runner's RSS can never flake the gate.

**Throughput-collapse signal.** `ironbus_produce_saturated` is the portable
saturation/throughput-collapse signal #118 asks for: `1` once the broker has shed at
least one produce (admission exhaustion via the daily-write-budget governor). It is
derived purely from in-process counters, so it is portable across every target. Per
#118 it is **throughput-derived, not a thermal sensor**: a chip-temperature gauge is
left as an optional, device-only add-on where a platform sysfs source exists (binding
the trigger to a Linux-only sensor would break the cross-platform binary), and is not
shipped here.

**Daily physical write budget (opt-in flash-wear governor).** Off by default
(`daily_physical_write_budget_bytes = 0`). When set, once today's physical write
volume (`ironbus_physical_bytes_written_today`, reset at the UTC day boundary on the
clock seam) reaches the budget, the next produce is **shed as a clean pre-write
drop-new reject**: the append returns the non-fatal, distinct
`StorageError::DailyWriteBudgetExceeded`, the engine counts it in
`ironbus_produce_rejected_total`, `ironbus_daily_write_budget_sheds_total` ticks,
`ironbus_daily_write_budget_over` reads `1`, and `ironbus_produce_saturated` flips to
`1`. The budget shed is a **separate error from the disk-full byte-cap shed**
(`StorageError::AtCapacity`) on purpose: no reap ever lowers today's physical-write
meter, so the budget shed is **FINAL under every `disk_full_policy`** and **never
triggers the `DropOldest` force-reap loop** (only the genuine byte cap or a full disk
does). It **never weakens durability** (the record is dropped, not written
unsynced), and the writer is not frozen (a budget shed is non-fatal). The first write
of each day is always admitted, so the broker always makes daily progress. The
dead-letter sink carries no budget (a poison record is durable evidence and must
never be shed).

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
preallocated series arrays — the consumer-lag series and its bounded overflow
fold-ledger, plus (V2-M6 #571) the per-stream/per-group throughput series and ITS
bounded overflow fold-ledger — asserted by a test
(`the_registry_memory_ceiling_is_fixed_and_bounded`):

```
ceiling = MAX_CONSUMER_SERIES (1024) x lag per-series cost (~80 bytes, fixed-width inline label)
        + the lag overflow fold-ledger (1024) x the same per-entry cost (~80 bytes)
        + MAX_CONSUMER_SERIES (1024) x throughput per-series cost (~88 bytes, fixed-width inline label)   (#571)
        + the throughput overflow fold-ledger (1024) x the same per-entry cost (~88 bytes)                (#571)
        + the fixed core state (histograms + scalars, < 1 KiB)
       ~= 80 + 80 + 88 + 88 KiB + < 1 KiB  <  512 KiB
```

Each per-series (and per-ledger-entry) cost is fixed (an inline 64-byte label
buffer plus fixed-width bookkeeping, identical on 32-bit and 64-bit targets), so
the ceiling is INDEPENDENT of the record count, the disk size, and the number of
live consumers/streams/groups (all four arrays are preallocated at the cap). At
~340 KiB it is still a small fixed slice of the 64 MiB `tiny`-profile RAM ceiling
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

### Per-stream / per-group throughput + per-ack-level counters (#571)

```
ironbus_stream_produced_total{stream=...}             records produced per stream (bounded 1024 + __overflow__)
ironbus_group_consumed_total{group=...}               records consumed (acked) per group (bounded 1024 + __overflow__)
ironbus_throughput_labels_dropped_total               distinct stream/group labels refused at the cap (a cardinality-pressure signal)
ironbus_produce_ack_level_total{level="c0|c1|c2"}     records produced at each ack level (no-ack / server-ack / server+client-ack)
```

Groups with the same name in different streams, partitions or priority levels share a
series. The series of an ephemeral group, or of one that expires, ends with the last group that has its name.

The `stream` / `group` labels are bounded + overflow-folded NAMES (the same hard
1024-series cap and `__overflow__` fold as `ironbus_consumer_lag_records`), tracked
in a bounded ledger so `*_labels_dropped_total` counts each distinct dropped label
**once**. The `level` label is a fixed three-value enum (the single-node twin of
`ironbus_cluster_ack_total`). The recording is allocation-free for an existing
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
frozen bounded-dimension allowlist (`consumer`, `group`, `stream`, `level`, `side`,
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
  once it accepts writes. The text is `ready`, or `ready, but <n> stream(s) are not
  available; the broker's log says why`. Replay-in-progress readiness gating is a follow-up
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
- `consumers`: one row per work-group (`name`, `committed_offset`, the
  incremental `consumer_lag` = head minus committed, `in_flight`). `groups` is a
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
the broker runs: set `log_level` under `[observability]` in the `--config` file and send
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
| `found damaged records` | error | `log`, `segment`, `reason`, `first_offset`, `last_offset`, `records`, `bytes` | Found while reading or while opening the log. The messages are lost. Written once per damaged place each time the broker runs, and once per segment at the start. |
| `a segment has damaged records that were given up earlier` | info | `log`, `segment`, `records` | Found while opening the log. Nothing to do ([RECOVERY.md](RECOVERY.md) section 3.6). |
| `the footer of a segment was damaged and has been restored; no message is lost` | warn | `log`, `segment` | Found while opening the log. |
| `cannot write the footer of a damaged segment; the next start finds the damage again` | warn | `log`, `segment`, `error` | The damaged messages were given up, but the segment could not remember that. |
| `the log has lost messages that a consumer group had confirmed; the group goes on with the next message` | warn | `log`, `group`, `confirmed`, `end` | Found at the start, after a power loss with a relaxed durability level, or if the end of the log was damaged. New messages get the offsets of the lost ones, and the group gets those ([DURABILITY.md](DURABILITY.md) section 3). |
| `what is saved about a consumer group is still about messages that the log has lost; …` | error | `log`, `group`, `error` | The correction for the event above could not be written. It is written when the group is saved the next time. |
| `a consumer group was moved past damaged messages` | warn | `stream`, `group`, `first_offset`, `skipped`, `held_back` | The group was told, and continues behind the damage. |
| `a stream is not available, because …` | error | `stream`, `reason` | Its files are damaged, or a part of it is missing and cannot be created. All other streams are served ([RECOVERY.md](RECOVERY.md) section 3.6). |
| `cannot remove the partitions of a stream that could not be created completely` | warn | `log`, `error` | The stream is not available until the next start, which creates the rest of it. |
| `cannot remove what there is of a stream that could not be created; the next start finds an empty stream` | warn | `log`, `stream`, `error` | It does no harm, but its name counts as taken then. |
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
| `cannot accept a connection` | warn | `error`, `held_back` | If too many files are open, the connection waits until there is a free one, but macOS closes it ([CONFIG.md](CONFIG.md#open-files)). |
| `refused a connection, because there are too many` | warn | `max_connections`, `held_back` | There are as many as `--max-connections` allows. Clients that do nothing make room for new ones ([CONTRACTS.md](CONTRACTS.md#how-long-a-client-can-be-silent)). |
| `refusing a link from another cluster: too many are open` | warn | `limit`, `held_back` | The port for links between clusters has as many connections as `--max-connections` allows ([TRANSPORT.md](TRANSPORT.md#26-the-port-for-links-between-clusters)). |
| `a replica cannot store what its leader has sent; trying again` | warn | `partition`, `error`, `held_back` | A cluster node cannot keep up with the leader of the partition, for example because its disk is full. It tries again every second. Until it succeeds, messages that need its confirmation (quorum) wait. |

`log` is the directory of the log concerned; `stream` is empty for the default stream. An event
that could repeat with every message is written at most once in 10 seconds, over all streams, groups
and reasons. `held_back` counts the events left out since the last line, not messages.

A panic writes one JSON line at every log level, `off` included (#1080).

## Tracing and the OTLP export feature gate (#99, #352)

The broker instruments with the `tracing` crate. Spans are sampled at the head, with a ratio that
defaults to `0.0`, so the leanest edge build exports none. Sampling never affects the log.

OTLP span export is behind the **non-default** `otlp` Cargo feature on
`ironbus-server` and is off at runtime by default; the default-shipped binary and
the size-optimized `edge-min` build link **zero** opentelemetry crates (verify
with `cargo tree --edges normal | grep opentelemetry`, which returns nothing on
the default build and the tree only with `--features otlp`). Export goes through
a bounded, lossy queue that **drops and counts** spans rather than blocking the
thread-per-core core, so a slow or unreachable collector can never stall a
produce.

### The concrete exporter (#352)

The concrete opentelemetry-otlp span exporter is wired and tested behind the
`otlp` feature. The queue, the drop counter, the sampling decision, and the
feature-gated compile-out are real on every build; the exporter itself is
compiled in **only** with `otlp`.

- **Transport: plaintext gRPC (tonic, no TLS).** This is the deliberate
  C-FFI-minimizing choice. OTLP to a co-located collector is plaintext
  `http://127.0.0.1:4317`, so no TLS stack is linked: the otlp build pulls
  **no** `rustls` / `ring` / `aws-lc` / `native-tls` / `openssl`, keeping even
  the feature build pure Rust (so the deny.toml `[bans]` C-FFI denylist, which
  `cargo deny check` evaluates over all features, stays green). The default graph
  is untouched either way.
- **Wiring.** When the broker is **built with** `otlp` and started with
  `serve --enable-otlp-export`, a dedicated drain thread (owning a small
  current-thread Tokio runtime, **off** the thread-per-core path) ticks the
  bounded span queue, maps each drained span onto an OTLP span honoring the
  head-based sampling decision, and ships the batch to the configured collector.
  A slow or down collector never blocks a produce: the queue keeps
  dropping-and-counting, and a failed ship is logged and discarded.
- **The flag.** `serve --enable-otlp-export` turns export on (off by default);
  `serve --otlp-endpoint <url>` (or `IRONBUS_OTLP_ENDPOINT`) sets the collector
  endpoint, defaulting to `http://127.0.0.1:4317`. On the **default build** (no
  `otlp` feature), `--enable-otlp-export` logs a clear
  `WARN: ... built WITHOUT the otlp feature` line and export stays off, so the
  flag is harmless on the shipped binary. The in-process recorder behavior is
  unchanged whenever export is off.
- **Building it in.** `cargo build --features otlp` (server) or
  `cargo build -p ironbus-cli --features otlp` (the broker binary). The MSRV
  (1.78) holds: the plaintext tonic path avoids the high-MSRV url/idna/icu crate
  family.

### Collector setup

Run any OTLP/gRPC collector on the endpoint, e.g.:

```shell
docker run -p 4317:4317 otel/opentelemetry-collector:latest
ironbus serve --data-dir /var/lib/ironbus \
  --enable-otlp-export --otlp-endpoint http://127.0.0.1:4317
```

(the broker must be built `--features otlp`). Plaintext gRPC; terminate TLS at a
sidecar/proxy if the collector is remote, since the exporter ships no TLS by
design.

## See also

- [USAGE.md](USAGE.md): the operator guide; the "Health and metrics" section
  links here for the full catalog.
- [THREAT_MODEL.md](THREAT_MODEL.md): the trust model the metrics endpoint
  shares, and the bounded-loss fail-closed recovery control.
- [INVARIANTS.md](INVARIANTS.md): the resilience invariants (I1 to I8) the
  counters make observable.
