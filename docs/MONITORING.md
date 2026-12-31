# Monitoring IronBus (Grafana + Prometheus)

This is the operator guide for watching a running broker. The normative metric
catalog lives in [METRICS.md](METRICS.md) (every name is frozen by a CI test); this
doc is the dashboard, the alerts, and the "what do I actually look at" map built on
top of it.

The artifacts live in [`packaging/grafana/`](../packaging/grafana/):

| File | What it is |
| --- | --- |
| `ironbus-dashboard.json` | The importable Grafana dashboard. |
| `dashboard_gen.py` | Generates the JSON from a curated panel spec (regenerate, do not hand-edit). |
| `check.py` | Checks the dashboard and the alerts, see [below](#regenerating-the-dashboard). |
| `ironbus-alerts.yml` | Prometheus alerting rules (critical / warning / info). |
| `prometheus-scrape-example.yml` | Example scrape + `rule_files` config. |

## What IronBus exposes

The broker serves four loopback HTTP endpoints on `--health-addr` (off by default;
set it, e.g. `serve --health-addr 127.0.0.1:9090`). The surface is unauthenticated,
so `serve` refuses a non-loopback `--health-addr` without `--health-allow-public`
(see [THREAT_MODEL.md](THREAT_MODEL.md)).

- **`GET /metrics`** -- Prometheus text exposition (the dashboard + alerts source).
- **`GET /healthz`** -- liveness (accept-loop watchdog). 200 while the loop ticks,
  503 only after a full `--health-liveness-window-ms` with no progress.
- **`GET /readyz`** -- readiness. 503 while the writer is frozen or shutting down,
  200 once it accepts writes. `ironbus server check` exits with `3` for a 503, and also
  if the broker is ready but has to do without a stream, for example because its files are damaged,
  or if the disk has no space for more messages. In a [cluster](CLUSTER.md#watching-it), it also says which
  broker serves the clients, and whether a connection to another one is missing. A broker that comes back is
  ready when it has everything that it had missed.
- **`GET /admin`** -- opt-in (`serve --enable-admin`) read-only JSON snapshot, the
  same data `ironbus admin` renders. Survives a metric rename (it parses no metric
  names), so it is the fallback when a dashboard breaks.

Distributed traces are a separate, opt-in path (OTLP/gRPC behind the non-default
`otlp` Cargo feature + `--enable-otlp-export`); see the Tracing section of
[METRICS.md](METRICS.md). Metrics below need none of it.

## Quick start

1. **Run the broker with the health endpoint:**
   ```sh
   ironbus serve --data-dir /var/lib/ironbus --addr 127.0.0.1:7777 --health-addr 127.0.0.1:9090
   ```
2. **Point Prometheus at it** (job name kept prefixed `ironbus` so the down-alert
   matches) -- see `prometheus-scrape-example.yml`, which also wires `rule_files:
   [ironbus-alerts.yml]`.
3. **Import the dashboard:** Grafana -> Dashboards -> Import -> upload
   `ironbus-dashboard.json`, then pick your Prometheus data source. The `Job` and
   `Instance` variables default to "All", so it works for one broker or a fleet.

## The dashboard, row by row

Each row answers one operator question:

1. **Golden signals** -- _is it alive and safe right now?_ `writer_healthy`,
   `power-loss safety`, `produce saturated`, version, the largest consumer lag,
   produce/ack rate, uptime. Glance here first; the three health tiles go red on an
   incident.
2. **Throughput** -- produce / deliver / ack / redeliver rates and bytes/s. Redeliver
   rising while ack is flat = consumers not acking in time.
3. **Durability-barrier latency** -- p50/p99/p99.9 of the syncs and of the whole commits + a heatmap,
   with the **6 ms p99 SLO** line ([SLO.md](SLO.md)). This is the headline perf signal;
   the fsync is the real cost of a durable ack.
4. **Consumer lag & delivery** -- lag, in-flight and confirmed messages of each group of
   each stream, redelivery & dead-letter rates, DLQ depth, and the busiest streams.
5. **Backpressure & shedding** -- every `*_shed_total` rate by reason plus the live
   CoDel / retry / egress controller gauges. All zero unless a knob is enabled; a
   rising series names exactly which control is shedding and why.
6. **Data loss & integrity** -- _these should stay flat ZERO._ Force-reap and
   consumer-truncation rates, last-recovery loss bytes (by reason), skips, the
   hard-crash checkpoint-repair counter, damaged files and unavailable streams. Any movement
   here is an incident, not noise.
7. **Durability posture & edge resources** -- active durability level, unsynced
   bytes at risk, flash write-amplification, physical vs
   logical bytes/s, the daily write-budget meter, and RAM headroom.
8. **Retention & offsets** -- segment reclaim (loss-free vs lossy force-reap), the
   durable-head vs committed-cursor offsets, and the free space on the disk.
9. **Connections** -- how many clients are connected, and which connections were refused, and why.
10. **Cluster** -- which broker serves the clients, whether the brokers can reach each other, how far
    each is behind, and what they have repaired. Empty for a broker that is not in a [cluster](CLUSTER.md).
11. **Links** -- whether each link copies, how far the copy is behind, and what cannot be copied. Empty for a
    broker that does not [run links itself](LINKS.md#a-broker-that-runs-its-links).

## Alerts

`ironbus-alerts.yml` groups by severity. The ones that mean **act now**:

| Alert | Fires when | Why it matters |
| --- | --- | --- |
| `IronbusDown` | scrape fails 1m | broker or health endpoint unreachable |
| `IronbusWriterFrozen` | `ironbus_writer_healthy == 0` | a fatal fsync froze the writer; produces refused |
| `IronbusForceReapDataLoss` | `segments_force_reaped_total` rises | drop-oldest deleted maybe-unconsumed data (a stream is at its cap, or the disk is full) |
| `IronbusConsumerTruncation` | `truncations_total` rises | a live consumer lost a span of records |
| `IronbusDamagedMessages` | `damage_skips_total` rises | messages are damaged on disk; a consumer was moved past them |
| `IronbusDamagedFiles` | `damaged_files > 0` | the broker has [looked for damage](RECOVERY.md#the-broker-looks-for-damage-itself-1451) and found some; there may still be a good file in a backup, and the next start goes on without this stream, or is refused |
| `IronbusRecoveryDataLoss` | `recovery_data_loss_bytes > 0` | the broker has found, at its start or when it opened a stream again, that previously-durable data is lost |
| `IronbusStreamsUnavailable` | `streams_unavailable > 0` | the files of a stream are damaged, not all of its partitions could be created, or a sync of its log failed; the broker runs without it. The log of the transactions counts like a stream |
| `IronbusDiskFull` | `disk_full == 1` | there is no space for more messages; consumers go on |

Each **act-now** alert has a response runbook. `IronbusWriterFrozen` → the frozen-writer
runbook, [RECOVERY.md section 8.6](RECOVERY.md#86-the-runbook-the-writer-froze) (a fatal fsync
fail-stopped the writer to hold "acked ⇒ durable"; recovery is fix-storage-then-restart, since
a freeze is terminal and cannot self-thaw). `IronbusForceReapDataLoss` /
`IronbusConsumerTruncation` / `IronbusDamagedMessages` / `IronbusRecoveryDataLoss` → the data-loss and
segment runbooks, [RECOVERY.md sections 8.1 and 8.4](RECOVERY.md). `IronbusDamagedFiles` →
[RECOVERY.md section 3.5](RECOVERY.md#the-broker-looks-for-damage-itself-1451). `IronbusStreamsUnavailable` →
[RECOVERY.md section 3.6](RECOVERY.md). `IronbusDiskFull` → make room on the disk; the broker goes on
without a restart ([WAL.md](WAL.md#when-the-disk-itself-is-full)). The broker's log says where each of
them happened, and why ([METRICS.md](METRICS.md#logs)).

Warnings cover degrading-but-not-down posture: `IronbusPowerLossUnsafe` (relaxed
durability is active), `IronbusFsyncP99High` (> 6 ms SLO), `IronbusConsumerLagHigh`,
`IronbusRedeliveryStorm`, `IronbusDeadLettering`, `IronbusBackpressureShedding`,
`IronbusProduceSaturated`, `IronbusWriteAmplificationHigh` (much more is written than the messages have), `IronbusRamHeadroomLow`,
`IronbusDailyWriteBudgetOver`, `IronbusHousekeepingFailing` (for example, old segments cannot be
deleted, so the disk fills up, or dead letters cannot be stored), `IronbusDiskFillingUp` (within a day, if it goes on like this). Info covers notable events that are not outages:
`IronbusRestarted`, `IronbusHardCrashRecovered`, `IronbusStreamLabelsDropped` (there are more streams than
the metrics show one by one).

The brokers of a [cluster](CLUSTER.md) have six more. `IronbusClusterWithoutLeader` is an act-now
alert: for a minute, no broker has served clients. The reason is in `/readyz` and in the log of each
broker. Usually, more than half of them are gone or cannot reach each other. The others are warnings:

- `IronbusClusterConnectionLost`: a broker is gone for 5 minutes, so the cluster may not survive
  the next one.
- `IronbusClusterBehind`: a broker does not store changes as quickly as they come.
- `IronbusClusterUnstable`: again and again, another broker serves the clients.
- `IronbusClusterDamagedFiles`: a broker has [damaged files](CLUSTER.md#damaged-files), and no other one
  could help so far. Or it serves the clients, and lacks a whole file: then start it again.
- `IronbusClusterRepaired`: the disk of a broker has damaged something. Another broker had the good
  bytes, so nothing is lost, but the disk may do it again.

`IronbusRestarted` also fires when a broker begins or ends to serve clients.

A broker that [runs links itself](LINKS.md#a-broker-that-runs-its-links) has three more, and all of them are warnings:

- `IronbusLinkDown`: for 10 minutes, a link could not copy a stream. The log says why.
- `IronbusLinkBehind`: the copy is far behind, so the link or its destination is too slow, or gone.
- `IronbusLinkMissesMessages`: some messages will never be in the copy. The log says which ones, and why.

Thresholds marked `TUNE` in the rules file (consumer lag, RAM floor, unsynced bytes, a broker or a link that is behind)
are deployment-specific starting points -- set them to your backlog and RAM budget.
The fsync **6 ms** threshold is the SLO ([SLO.md](SLO.md)). The write-amplification alert fires if the
broker writes 20 times as much to its disk as its messages have, and more than 1 MiB a second, for an
hour. With less, a high ratio is normal: each small message that is synced on its own costs a whole block
of 4 KiB ([EDGE_TUNING.md](EDGE_TUNING.md#a-budget-for-each-day-118)).

> **Note:** `IronbusDown` keys off `up{job=~"ironbus.*"}`, so the Prometheus scrape
> job must be named with an `ironbus` prefix (the example scrape config does this). If
> you rename the job, update the rule -- otherwise it silently stops detecting a down
> broker (a false negative).

## The "no silent loss" contract on the dashboard

IronBus's design rule is that every shed / drop / skip / truncation / freeze
increments a stable, documented counter ([METRICS.md](METRICS.md)). Row 6 is that
contract made visual: in steady state every series there is **flat zero**, so the
dashboard's job is to make any non-zero impossible to miss. If you only watch a few
things, watch `ironbus_writer_healthy`, `ironbus_segments_force_reaped_total`,
`ironbus_truncations_total`, `ironbus_damage_skips_total`, and `ironbus_recovery_data_loss_bytes`.

## Regenerating the dashboard

The JSON is generated, not hand-edited. After changing a panel spec (or when the
metric catalog moves):

```sh
python3 packaging/grafana/dashboard_gen.py              # rewrites ironbus-dashboard.json
python3 packaging/grafana/check.py <path of promtool>   # looks for mistakes
```

`check.py` fails if the dashboard, the alerts or a document names a metric that the
broker does not have, if [METRICS.md](METRICS.md) does not explain a metric, or if the
JSON is not what `dashboard_gen.py` writes. With the path of `promtool`, a tool of
[Prometheus](https://github.com/prometheus/prometheus/releases), it also fails if
Prometheus does not understand a query or a rule. CI runs all of this whenever one of
these files changes (`.github/workflows/dashboard.yml`).

## See also

- [METRICS.md](METRICS.md) -- the normative, CI-frozen metric catalog and the
  resilience-observability contract.
- [SLO.md](SLO.md) -- the performance targets the latency/throughput alerts key off.
- [USAGE.md](USAGE.md) -- the operator guide; its "Health and metrics" section links
  here.
