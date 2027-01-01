#!/usr/bin/env python3
"""Generate the IronBus Grafana dashboard JSON from a compact panel spec.

IronBus renders Prometheus text exposition on `GET /metrics` (see docs/METRICS.md,
the CI-frozen catalog). This script turns a curated, data-driven panel spec into an
importable Grafana dashboard, so the dashboard stays grounded in the real emitted
`ironbus_*` metric names and is regenerated (not hand-edited) when the catalog moves.

Every PromQL expression below references ONLY a name in the frozen catalog. The
companion `check.py`, which CI runs too, looks whether the JSON is what this script
writes, whether each `ironbus_*` name in it is a metric of the broker, and whether
Prometheus understands each query, so a mistake or a renamed metric does not
silently break a panel (see docs/MONITORING.md).

Usage:
  python3 dashboard_gen.py            # writes ironbus-dashboard.json next to this file
  python3 dashboard_gen.py --stdout   # prints the JSON instead
"""
import argparse, json, os, re, sys

# The standard per-broker selector. Panels filter by the templated job+instance so the
# dashboard works for a single broker or a fleet (the variables default to "All").
J = 'job=~"$job",instance=~"$instance"'
RI = "$__rate_interval"  # Grafana's scrape-aware rate window
PROM = {"type": "prometheus", "uid": "${datasource}"}

# Grafana threshold-step colors.
RED, GREEN, ORANGE, BLUE, TEXT = "red", "green", "orange", "blue", "text"


def q(expr):
    """A rate() over a counter, with the scrape-aware interval."""
    return f"rate({expr}{{{J}}}[{RI}])"


def named(values, *labels):
    """The default stream and its group without a name have empty labels, so they get a name here."""
    for label in labels:
        values = f'label_replace({values}, "{label}", "(default)", "{label}", "")'
    return values


def by_group(values):
    """Values for consumer groups."""
    return named(values, "stream", "group")


def by_stream(values):
    """Values for streams."""
    return named(values, "stream")


def hq(quantile, bucket):
    """A histogram_quantile over a *_bucket series, summed by le (the correct shape)."""
    return f"histogram_quantile({quantile}, sum by (le) (rate({bucket}{{{J}}}[{RI}])))"


def with_broker(legend, expr):
    """The name of a line, with its broker if the query has lines for each of them."""
    over_all = re.match(r"(topk\(\d+, )?(sum|max|group|histogram_quantile)\b", expr)
    return legend if over_all or "{{instance}}" in legend else f"{legend} @ {{{{instance}}}}"


# ---- the curated rows. Each panel is a dict; `kind` picks the renderer. ----
# kinds: stat | bool (red/green health stat) | ts (timeseries) | heatmap
ROWS = [
    ("Golden signals -- is the broker alive and safe?", [
        {"kind": "bool", "title": "Writer healthy", "w": 6,
         "expr": f"ironbus_writer_healthy{{{J}}}", "good": 1,
         "map": {"1": ("HEALTHY", GREEN), "0": ("FROZEN", RED)},
         "desc": "ironbus_writer_healthy: 1 live, 0 frozen by a fatal fsync (the integrity-freeze gauge). 0 is a hard incident: the durable-log writer has stopped."},
        {"kind": "bool", "title": "Power-loss safety", "w": 6,
         "expr": f"ironbus_durability_power_loss_unsafe{{{J}}}", "good": 0,
         "map": {"0": ("SAFE", GREEN), "1": ("UNSAFE", RED)},
         "desc": "ironbus_durability_power_loss_unsafe: 1 when the active durability level waives I2 (acked data can be lost on a power cut). 0 under the default `sync`."},
        {"kind": "bool", "title": "Produce saturated", "w": 6,
         "expr": f"ironbus_produce_saturated{{{J}}}", "good": 0,
         "map": {"0": ("OK", GREEN), "1": ("SATURATED", RED)},
         "desc": "ironbus_produce_saturated: 1 once the broker has shed at least one produce (admission exhaustion). The portable throughput-collapse signal."},
        {"kind": "stat", "title": "Version", "w": 6, "unit": "none", "textMode": "name",
         "expr": f"group by (version) (ironbus_build_info{{{J}}})", "legend": "{{version}}",
         "desc": "ironbus_build_info{version=...}: the running build version (value is always 1; the version is the label). Several brokers can have several versions."},
        {"kind": "stat", "title": "Largest consumer lag", "w": 6, "unit": "short",
         "expr": f"max(ironbus_group_consumer_lag{{{J}}}) or vector(0)", "legend": "lag",
         "thresholds": [(None, GREEN), (10000, ORANGE), (100000, RED)],
         "desc": "max(ironbus_group_consumer_lag): how many messages the group that is furthest behind has not confirmed yet, in any stream. The headline backlog signal."},
        {"kind": "stat", "title": "Produce rate", "w": 6, "unit": "ops",
         "expr": q("ironbus_produced_total"), "legend": "{{instance}}",
         "desc": "rate(ironbus_produced_total): messages appended per second (the throughput baseline)."},
        {"kind": "stat", "title": "Ack rate", "w": 6, "unit": "ops",
         "expr": q("ironbus_acks_total"), "legend": "{{instance}}",
         "desc": "rate(ironbus_acks_total): commits per second."},
        {"kind": "stat", "title": "Uptime", "w": 6, "unit": "s",
         "expr": f"ironbus_uptime_seconds{{{J}}}", "legend": "{{instance}}",
         "desc": "ironbus_uptime_seconds: seconds since the broker started (monotonic-derived; a sudden drop means a restart)."},
    ]),
    ("Throughput", [
        {"kind": "ts", "title": "Message rates (produce / deliver / ack / redeliver)", "w": 12, "unit": "ops",
         "targets": [(q("ironbus_produced_total"), "produced"),
                     (q("ironbus_delivered_total"), "delivered"),
                     (q("ironbus_acks_total"), "acked"),
                     (q("ironbus_redelivered_total"), "redelivered")],
         "desc": "The core flow rates. Redelivered rising while acked is flat means consumers are not acking inside the lease (at-least-once retries, not loss)."},
        {"kind": "ts", "title": "Byte throughput (produced)", "w": 12, "unit": "Bps",
         "targets": [(q("ironbus_produced_bytes_total"), "produced bytes/s")],
         "desc": "rate(ironbus_produced_bytes_total): logical (key+headers+payload) bytes appended per second."},
        {"kind": "ts", "title": "Dedup (idempotency window)", "w": 12, "unit": "ops",
         "targets": [(q("ironbus_dedup_hits_total"), "dedup hits/s (benign)"),
                     (q("ironbus_dedup_out_of_window_total"), "out-of-window/s")],
         "desc": "rate(ironbus_dedup_hits_total) is idempotent retries absorbed (benign). rate(ironbus_dedup_out_of_window_total) rising means the dedup window is too small for the retry interval -- size --dedup-max-ids / --dedup-window-ms. Zero unless opt-in dedup is used."},
    ]),
    ("Durability-barrier latency (the headline performance signal)", [
        {"kind": "ts", "title": "fsync latency (produce durability barrier)", "w": 12, "unit": "s",
         "targets": [(hq("0.50", "ironbus_fsync_duration_seconds_bucket"), "p50"),
                     (hq("0.99", "ironbus_fsync_duration_seconds_bucket"), "p99"),
                     (hq("0.999", "ironbus_fsync_duration_seconds_bucket"), "p99.9")],
         "slo_line": 0.006,
         "desc": "histogram_quantile over ironbus_fsync_duration_seconds_bucket: the produce-time fdatasync latency. The dashed line is the 6 ms p99 SLO (docs/SLO.md)."},
        {"kind": "ts", "title": "Commit latency (until producers get their answers)", "w": 12, "unit": "s",
         "targets": [(hq("0.50", "ironbus_produce_ack_duration_seconds_bucket"), "p50"),
                     (hq("0.99", "ironbus_produce_ack_duration_seconds_bucket"), "p99"),
                     (hq("0.999", "ironbus_produce_ack_duration_seconds_bucket"), "p99.9")],
         "slo_line": 0.006,
         "desc": "histogram_quantile over ironbus_produce_ack_duration_seconds_bucket: from the beginning of a commit until its producers can get their answers. Much more than the sync = many streams with new messages at the same time, or a busy broker."},
        {"kind": "heatmap", "title": "fsync latency distribution (heatmap)", "w": 24, "unit": "s",
         "expr": f"sum by (le) (rate(ironbus_fsync_duration_seconds_bucket{{{J}}}[{RI}]))",
         "desc": "The full fdatasync latency distribution over the fixed registry buckets. A widening high band is rising tail-latency / device pressure."},
    ]),
    ("Consumer lag & delivery", [
        {"kind": "ts", "title": "Consumer lag (per stream and group)", "w": 12, "unit": "short",
         "targets": [(by_group(f"ironbus_group_consumer_lag{{{J}}}"), "{{stream}} / {{group}}")],
         "desc": "ironbus_group_consumer_lag: messages of the stream that the group has not confirmed yet. Rising = its consumers are falling behind, or it has none any more."},
        {"kind": "ts", "title": "In-flight (leased, not yet acked)", "w": 12, "unit": "short",
         "targets": [(by_group(f"ironbus_group_in_flight{{{J}}}"), "{{stream}} / {{group}}")],
         "desc": "ironbus_group_in_flight: messages leased to the consumers of the group but not yet acked. Pinned at max_in_flight means the consumer is the bottleneck."},
        {"kind": "ts", "title": "Confirmed messages (per stream and group)", "w": 12, "unit": "ops",
         "targets": [(f'sum by (stream, group) ({by_group(q("ironbus_group_consumed_total"))})', "{{stream}} / {{group}}")],
         "desc": "rate(ironbus_group_consumed_total): how many messages a second the consumers of the group confirm. 0 while there is a lag = nobody works on it."},
        {"kind": "ts", "title": "Redelivery & dead-letter rate", "w": 12, "unit": "ops",
         "targets": [(q("ironbus_redelivered_total"), "redelivered/s"),
                     (q("ironbus_dead_lettered_total"), "dead-lettered/s")],
         "desc": "rate(ironbus_redelivered_total) is at-least-once retry pressure; rate(ironbus_dead_lettered_total) is poison messages exceeding MaxDeliver routed to the DLQ."},
        {"kind": "ts", "title": "DLQ records (cumulative, survives restart)", "w": 12, "unit": "short",
         "targets": [(f"ironbus_dlq_records_total{{{J}}}", "dlq records")],
         "desc": "ironbus_dlq_records_total: records durably written to the dead-letter sink. The durable complement of dead_lettered."},
        {"kind": "ts", "title": "Streams without a line of their own (1h)", "w": 12, "unit": "short",
         "targets": [(f'increase(ironbus_throughput_labels_dropped_total{{{J}}}[1h])', "published"),
                     (f'increase(ironbus_stream_consumer_labels_dropped_total{{{J}}}[1h])', "consumed")],
         "desc": "ironbus_throughput_labels_dropped_total and ironbus_stream_consumer_labels_dropped_total: only 1024 streams are counted on their own. The others share stream=\"__overflow__\" and stream=\"__other__\"."},
        {"kind": "ts", "title": "Published messages (the 20 busiest streams)", "w": 12, "unit": "ops",
         "targets": [(f'topk(20, sum by (stream) ({by_stream(q("ironbus_stream_produced_total"))}))', "{{stream}}")],
         "desc": "rate(ironbus_stream_produced_total): which streams the messages are for."},
        {"kind": "ts", "title": "Delivered messages (the 20 busiest named streams)", "w": 12, "unit": "ops",
         "targets": [(f'topk(20, sum by (stream) ({q("ironbus_stream_delivered_total")}))', "{{stream}}")],
         "desc": "rate(ironbus_stream_delivered_total): which named streams the consumers read. A message that is delivered again counts again."},
    ]),
    ("Backpressure & shedding (the resilience taxonomy -- every shed is counted)", [
        {"kind": "ts", "title": "Shed rates (by reason)", "w": 12, "unit": "ops", "stack": True,
         "targets": [(q("ironbus_produce_rejected_total"), "disk-full drop-new"),
                     (q("ironbus_codel_shed_total"), "codel (latency)"),
                     (q("ironbus_codel_backstop_shed_total"), "codel backstop"),
                     (q("ironbus_fire_and_forget_shed_total"), "fire-and-forget (QoS-0)"),
                     (q("ironbus_egress_shed_total"), "egress AIMD"),
                     (q("ironbus_wal_fsync_headroom_shed_total"), "wal fsync headroom"),
                     (q("ironbus_daily_write_budget_sheds_total"), "daily write budget"),
                     (f'rate(ironbus_retry_shed_total{{{J}}}[{RI}])', "retry budget ({{side}})")],
         "desc": "Every backpressure shed counter, as a rate. All zero unless the matching knob is enabled. A rising series names exactly which control is shedding."},
        {"kind": "ts", "title": "Backpressure controllers (live state)", "w": 12, "unit": "short",
         "targets": [(f"ironbus_codel_sojourn_estimate_ms{{{J}}}", "codel sojourn (ms)"),
                     (f"ironbus_egress_limit{{{J}}}", "egress limit (4-128)"),
                     (f"ironbus_retry_ratio{{{J}}} / 1e6", "retry ratio (fraction)")],
         "desc": "ironbus_codel_sojourn_estimate_ms (latency the CoDel law acts on), ironbus_egress_limit (AIMD concurrency, halves on a degrading sink), ironbus_retry_ratio/1e6 (shed fraction vs the budget)."},
    ]),
    ("Data loss & integrity (these should stay FLAT ZERO -- any movement is an incident)", [
        {"kind": "ts", "title": "Messages consumers never got", "w": 12, "unit": "ops",
         "targets": [(q("ironbus_segments_force_reaped_total"), "force-reaped segments/s"),
                     (q("ironbus_truncations_total"), "consumer truncations/s"),
                     (q("ironbus_truncated_records_total"), "truncated records/s"),
                     (q("ironbus_damage_skipped_records_total"), "damaged records/s")],
         "desc": "ironbus_segments_force_reaped_total (drop-oldest deleting maybe-unconsumed data), ironbus_truncations_total (a live consumer losing a span) and ironbus_damage_skipped_records_total (messages damaged on disk). Non-zero = real data loss."},
        {"kind": "ts", "title": "Loss found since the start (bytes)", "w": 12, "unit": "bytes",
         "targets": [(f"ironbus_recovery_data_loss_bytes{{{J}}}", "data-loss bytes"),
                     (f"ironbus_recovery_truncated_bytes{{{J}}}", "truncated bytes (incl torn tail)"),
                     (f"ironbus_bytes_skipped{{{J}}}", "bytes skipped (recovery-loss total)"),
                     (f"ironbus_quarantine_bytes{{{J}}}", "quarantine bytes")],
         "desc": "ironbus_recovery_data_loss_bytes is the headline bytes-lost in all logs since the broker was started (torn tails excluded). ironbus_bytes_skipped is the total since the data directory was created (torn tails included); ironbus_quarantine_bytes is the forensic corrupt-copy footprint on disk."},
        {"kind": "ts", "title": "Loss found since the start by reason", "w": 12, "unit": "short",
         "targets": [(f"ironbus_recovery_loss_records{{{J}}}", "records: {{reason}}"),
                     (f"ironbus_recovery_loss_bytes{{{J}}}", "bytes: {{reason}}")],
         "desc": "ironbus_recovery_loss_records{reason} and ironbus_recovery_loss_bytes{reason}: records and bytes lost in all logs since the broker was started, by ReasonCode (torn_tail, corrupt_record_*, sequence_gap, scrubber_suspect, unresolved_dict_id) -- the cause AND magnitude of an incident."},
        {"kind": "ts", "title": "Skips & checkpoint-repair", "w": 12, "unit": "short",
         "targets": [(f"ironbus_records_skipped{{{J}}}", "records skipped (recovery-loss total)"),
                     (f'increase(ironbus_counter_checkpoint_repair_total{{{J}}}[1h])', "ckpt repairs (1h)")],
         "desc": "ironbus_records_skipped is the total of lost records since the data directory was created, unfinished writes included. ironbus_counter_checkpoint_repair_total counts the starts that have found a loss, for example after a power loss."},
        {"kind": "ts", "title": "Loss-locator offsets (where in the log)", "w": 12, "unit": "short",
         "targets": [(f"ironbus_last_skip_offset{{{J}}}", "last skip offset (high-water)"),
                     (f"ironbus_last_dead_lettered_offset{{{J}}}", "last dead-letter offset (-1=none)")],
         "desc": "ironbus_last_skip_offset (highest offset that a loss in the default stream or a consumer that was moved past lost messages has reached) and ironbus_last_dead_lettered_offset (-1 = none): when a loss/dead-letter alert fires, these say WHERE in the log to look."},
        {"kind": "ts", "title": "Damaged files & unavailable streams", "w": 12, "unit": "short",
         "targets": [(f"ironbus_damaged_files{{{J}}}", "damaged files"),
                     (f"ironbus_streams_unavailable{{{J}}}", "unavailable streams")],
         "desc": "ironbus_damaged_files: what the broker has found when it looked through its disk, which it does once a day. ironbus_streams_unavailable: named streams that it goes on without, because their files are damaged or a disk operation has failed. The log of the broker says which ones."},
    ]),
    ("Durability posture & edge resources (flash / RAM)", [
        {"kind": "stat", "title": "Active durability level", "w": 8, "unit": "none", "textMode": "name",
         "expr": f"group by (level) (ironbus_durability_level_info{{{J}}})", "legend": "{{level}}",
         "desc": "ironbus_durability_level_info{level=sync|interval|async|none}: the active level (value 1). `sync` is the power-loss-safe default."},
        {"kind": "ts", "title": "Un-fsynced bytes at risk", "w": 16, "unit": "bytes",
         "targets": [(f"ironbus_durability_unsynced_bytes{{{J}}}", "unsynced bytes")],
         "desc": "ironbus_durability_unsynced_bytes: acked-but-not-yet-fdatasync'd bytes at risk on a power cut. Always 0 under `sync`; the live loss window under a relaxed level."},
        {"kind": "ts", "title": "Flash write amplification", "w": 12, "unit": "none", "decimals": 3,
         "targets": [(f"ironbus_write_amp_ratio{{{J}}}", "physical/logical")],
         "desc": "ironbus_write_amp_ratio = ironbus_physical_bytes_written / ironbus_logical_bytes_written. The disk writes whole blocks of 4 KiB, so single small messages that are synced on their own have a high ratio (about 42 at 100 bytes). It is close to 1 if many come together. It matters if much is written: see the bytes per second."},
        {"kind": "ts", "title": "Flash bytes written (physical vs logical)", "w": 12, "unit": "Bps",
         "targets": [(q("ironbus_physical_bytes_written"), "physical B/s (flash wear)"),
                     (q("ironbus_logical_bytes_written"), "logical B/s (stored)")],
         "desc": "What the broker writes to its disk in a second, in whole blocks of 4 KiB (ironbus_physical_bytes_written), and the messages that are stored in that time (ironbus_logical_bytes_written, after the compression)."},
        {"kind": "ts", "title": "Daily physical write budget", "w": 12, "unit": "bytes",
         "targets": [(f"ironbus_physical_bytes_written_today{{{J}}}", "written today"),
                     (f"ironbus_daily_physical_write_budget_bytes{{{J}}}", "budget (0 = off)")],
         "desc": "What the broker has written to its disk since midnight UTC, and what it may write (--daily-write-budget-bytes). At the budget, it refuses new messages until the next midnight UTC. Consumers go on."},
        {"kind": "ts", "title": "RAM headroom (against the ceiling)", "w": 12, "unit": "bytes",
         "targets": [(f"ironbus_ram_headroom_bytes{{{J}}} != -1", "ram headroom")],
         "desc": "ironbus_ram_headroom_bytes = ram_ceiling_bytes - RSS. The -1 unavailable sentinel (no ceiling set, or RSS unreadable) is filtered out; falling toward 0 means the OOM cliff is near."},
    ]),
    ("Retention & offsets", [
        {"kind": "ts", "title": "Segment reclaim rate", "w": 12, "unit": "ops",
         "targets": [(q("ironbus_segments_reaped_total"), "reaped (loss-free)/s"),
                     (q("ironbus_segments_force_reaped_total"), "force-reaped (lossy!)/s")],
         "desc": "ironbus_segments_reaped_total is healthy consumer-safe reclaim; ironbus_segments_force_reaped_total is the drop-oldest lossy reclaim (should be zero)."},
        {"kind": "ts", "title": "Log offsets (head vs committed)", "w": 12, "unit": "short",
         "targets": [(f"ironbus_flushed_offset{{{J}}}", "flushed (durable head)"),
                     (f"ironbus_committed_offset{{{J}}}", "committed (default cursor)")],
         "desc": "ironbus_flushed_offset (durable log head) and ironbus_committed_offset (default-group cursor). The gap is the lag; both should climb together."},
        {"kind": "ts", "title": "Free space on the disk", "w": 12, "unit": "bytes",
         "targets": [(f"ironbus_disk_free_bytes{{{J}}} != -1", "free"),
                     (f"ironbus_disk_min_free_bytes{{{J}}} != -1", "minimum")],
         "desc": "ironbus_disk_free_bytes on the disk of the data directory, and ironbus_disk_min_free_bytes, which stay free. Where they meet, new messages are refused, or the oldest ones deleted with --disk-full-policy drop-oldest. Not shown if they are not known (-1), as for a broker in memory."},
    ]),
    ("Connections", [
        {"kind": "ts", "title": "Open connections", "w": 12, "unit": "short",
         "targets": [(f"ironbus_connections_open{{{J}}}", "open")],
         "desc": "ironbus_connections_open: how many clients are connected."},
        {"kind": "ts", "title": "Refused connections (by reason)", "w": 12, "unit": "ops",
         "targets": [(f'rate(ironbus_connections_total{{state="refused",{J}}}[{RI}])', "too many connections"),
                     (q("ironbus_connections_rejected_total"), "{{reason}}"),
                     (q("ironbus_health_shed_total"), "health port ({{reason}})")],
         "desc": "ironbus_connections_total{state=\"refused\"}: more than --max-connections. ironbus_connections_rejected_total{reason}: the limits for clients that have not logged in (--preauth-*), and logins that failed. ironbus_health_shed_total: requests to the health port that got no answer."},
    ]),
    ("Cluster (only for brokers that form one)", [
        {"kind": "ts", "title": "Which broker serves the clients", "w": 12, "unit": "short",
         "targets": [(f"ironbus_cluster_leads{{{J}}}", "{{instance}}")],
         "desc": "ironbus_cluster_leads: 1 for the broker that serves the clients, 0 for the others. If all are 0, the cluster has no leader, and nobody can publish or read."},
        {"kind": "ts", "title": "Connections between the brokers", "w": 12, "unit": "short",
         "targets": [(f"ironbus_cluster_connected{{{J}}}", "{{instance}} to {{node}}")],
         "desc": "ironbus_cluster_connected{node}: whether a broker has a connection to another one (1) or not (0)."},
        {"kind": "ts", "title": "Changes that a broker does not have yet", "w": 12, "unit": "short",
         "targets": [(f"ironbus_cluster_missing_changes{{{J}}}", "broker {{node}}, says {{instance}}")],
         "desc": "ironbus_cluster_missing_changes{node}: how far another broker is behind the one that serves the clients. If this stays high, its disk or its network is too slow, or it is gone."},
        {"kind": "ts", "title": "Repaired damage & damaged files", "w": 12, "unit": "short",
         "targets": [(f"increase(ironbus_cluster_repairs_total{{{J}}}[1h])", "repaired (1h): {{instance}}"),
                     (f"ironbus_cluster_damaged_files{{{J}}}", "damaged: {{instance}}")],
         "desc": "ironbus_cluster_repairs_total: damaged places in the files of a broker that have got the good bytes of another one. Its disk may fail soon. ironbus_cluster_damaged_files: files that no other broker could help with so far."},
    ]),
    ("Links (only for a broker with --links-file)", [
        {"kind": "ts", "title": "Whether each link copies", "w": 12, "unit": "short",
         "targets": [(by_stream(f"ironbus_link_up{{{J}}}"), "{{link}}: {{stream}}")],
         "desc": "ironbus_link_up{link,stream}: 1 if the link is connected to both brokers and copies the stream, otherwise 0. The log of the broker says why it does not."},
        {"kind": "ts", "title": "Messages that the copy does not have yet", "w": 12, "unit": "short",
         "targets": [(by_stream(f"ironbus_link_lag{{{J}}}"), "{{link}}: {{stream}}")],
         "desc": "ironbus_link_lag{link,stream}: if the source is lost now, these messages are gone."},
        {"kind": "ts", "title": "Copied messages", "w": 12, "unit": "ops",
         "targets": [(by_stream(q("ironbus_link_copied_total")), "{{link}}: {{stream}}")],
         "desc": "rate(ironbus_link_copied_total): how many messages a second each link copies."},
        {"kind": "ts", "title": "Errors & messages that cannot be copied (1h)", "w": 12, "unit": "short",
         "targets": [(by_stream(f"increase(ironbus_link_failures_total{{{J}}}[1h])"), "errors: {{link}}: {{stream}}"),
                     (by_stream(f"increase(ironbus_link_missing_total{{{J}}}[1h])"), "{{reason}}: {{link}}: {{stream}}")],
         "desc": "ironbus_link_failures_total: how often an error has ended the copying (the link tries again). ironbus_link_missing_total{reason}: messages that will never be in the copy, because the source has deleted them, or they are damaged or too large."},
    ]),
]


# ---------------------------------------------------------------------------
def thresholds(steps):
    return {"mode": "absolute", "steps": [{"value": v, "color": c} for v, c in steps]}


def mappings(m):
    return [{"type": "value", "options": {k: {"text": t, "color": c} for k, (t, c) in m.items()}}]


def base_fieldconfig(unit, decimals=None, thr=None, custom=None):
    d = {"unit": unit}
    if decimals is not None:
        d["decimals"] = decimals
    if thr is not None:
        d["thresholds"] = thr
    if custom is not None:
        d["custom"] = custom
    return {"defaults": d, "overrides": []}


def panel_stat(spec, pid, gp):
    is_bool = spec["kind"] == "bool"
    fc = base_fieldconfig(
        spec.get("unit", "none"),
        decimals=spec.get("decimals"),
        thr=thresholds(spec["thresholds"]) if "thresholds" in spec
        else (thresholds([(None, GREEN if spec.get("good") == 1 else GREEN)]) if not is_bool else None),
    )
    if is_bool:
        good = spec["good"]
        steps = [(None, GREEN), (1, RED)] if good == 0 else [(None, RED), (1, GREEN)]
        fc["defaults"]["thresholds"] = thresholds(steps)
        fc["defaults"]["mappings"] = mappings(spec["map"])
    return {
        "id": pid, "type": "stat", "title": spec["title"], "gridPos": gp,
        "datasource": PROM, "description": spec.get("desc", ""),
        "fieldConfig": fc,
        "options": {
            "colorMode": "background" if is_bool else "value",
            "graphMode": "none" if is_bool else "area",
            "justifyMode": "auto", "textMode": spec.get("textMode", "auto"),
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
        },
        "targets": [{"refId": "A", "datasource": PROM, "expr": spec["expr"],
                     "legendFormat": spec.get("legend", "{{instance}}"), "instant": True}],
    }


def panel_ts(spec, pid, gp):
    custom = {
        "drawStyle": "line", "lineInterpolation": "linear", "lineWidth": 2,
        "fillOpacity": 12 if not spec.get("stack") else 25, "showPoints": "never",
        "spanNulls": True,
    }
    if spec.get("stack"):
        custom["stacking"] = {"mode": "normal", "group": "A"}
    thr = None
    if "slo_line" in spec:
        thr = thresholds([(None, GREEN), (spec["slo_line"], RED)])
        custom["thresholdsStyle"] = {"mode": "line"}
    fc = base_fieldconfig(spec.get("unit", "short"), decimals=spec.get("decimals"), thr=thr, custom=custom)
    targets = [{"refId": chr(65 + i), "datasource": PROM, "expr": e, "legendFormat": with_broker(lg, e)}
               for i, (e, lg) in enumerate(spec["targets"])]
    return {
        "id": pid, "type": "timeseries", "title": spec["title"], "gridPos": gp,
        "datasource": PROM, "description": spec.get("desc", ""), "fieldConfig": fc,
        "options": {"legend": {"displayMode": "list", "placement": "bottom", "calcs": ["lastNotNull", "max"]},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
        "targets": targets,
    }


def panel_heatmap(spec, pid, gp):
    return {
        "id": pid, "type": "heatmap", "title": spec["title"], "gridPos": gp,
        "datasource": PROM, "description": spec.get("desc", ""),
        "options": {"calculate": False, "cellGap": 1, "color": {"scheme": "Spectral", "mode": "scheme"},
                    "yAxis": {"unit": spec.get("unit", "s"), "axisPlacement": "left"},
                    "tooltip": {"show": True, "yHistogram": True}},
        "fieldConfig": {"defaults": {"custom": {"hideFrom": {"tooltip": False, "viz": False, "legend": False}}}, "overrides": []},
        "targets": [{"refId": "A", "datasource": PROM, "expr": spec["expr"],
                     "format": "heatmap", "legendFormat": "{{le}}"}],
    }


def build():
    panels, pid, y = [], 1, 0
    for row_title, specs in ROWS:
        panels.append({"id": pid, "type": "row", "title": row_title, "collapsed": False,
                       "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}})
        pid += 1
        y += 1
        x = 0
        row_h = 0
        for spec in specs:
            w = spec.get("w", 12)
            h = spec.get("h", 5 if spec["kind"] in ("stat", "bool") else 8)
            if x + w > 24:
                x = 0
                y += row_h
                row_h = 0
            gp = {"h": h, "w": w, "x": x, "y": y}
            if spec["kind"] in ("stat", "bool"):
                panels.append(panel_stat(spec, pid, gp))
            elif spec["kind"] == "heatmap":
                panels.append(panel_heatmap(spec, pid, gp))
            else:
                panels.append(panel_ts(spec, pid, gp))
            pid += 1
            x += w
            row_h = max(row_h, h)
        y += row_h
    return {
        "title": "IronBus broker",
        "uid": "ironbus-broker",
        "tags": ["ironbus", "edge", "message-queue"],
        "editable": True,
        "schemaVersion": 39,
        "version": 1,
        "refresh": "30s",
        "time": {"from": "now-6h", "to": "now"},
        "timezone": "",
        "templating": {"list": [
            {"name": "datasource", "type": "datasource", "query": "prometheus",
             "label": "Data source", "hide": 0, "current": {}, "refresh": 1},
            {"name": "job", "type": "query", "datasource": PROM, "label": "Job",
             "query": "label_values(ironbus_uptime_seconds, job)", "refresh": 2,
             "multi": True, "includeAll": True, "allValue": ".*",
             "current": {"text": "All", "value": "$__all"}},
            {"name": "instance", "type": "query", "datasource": PROM, "label": "Instance",
             "query": 'label_values(ironbus_uptime_seconds{job=~"$job"}, instance)', "refresh": 2,
             "multi": True, "includeAll": True, "allValue": ".*",
             "current": {"text": "All", "value": "$__all"}},
        ]},
        "annotations": {"list": [{
            "name": "Restarts", "datasource": PROM, "enable": True, "iconColor": "orange",
            "expr": f"changes(ironbus_start_time_seconds{{{J}}}[2m]) > 0",
            "titleFormat": "broker restart", "step": "60s"}]},
        "panels": panels,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stdout", action="store_true")
    a = ap.parse_args()
    dash = build()
    out = json.dumps(dash, indent=2, sort_keys=False) + "\n"
    if a.stdout:
        sys.stdout.write(out)
        return
    dest = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ironbus-dashboard.json")
    with open(dest, "w") as f:
        f.write(out)
    sys.stderr.write(f"wrote {dest} ({len(dash['panels'])} panels)\n")


if __name__ == "__main__":
    main()
